//! Memberlist-based sync strategy using push-pull hooks.
//!
//! This strategy piggybacks on memberlist's existing TCP connections
//! for anti-entropy sync, avoiding the need for a separate background task.
//!
//! # How it works
//!
//! 1. During memberlist push-pull, `local_state()` returns XOR root hash
//! 2. Peer's `merge_remote_state()` compares hashes
//! 3. If mismatch, queues a sync request via the provided channel
//! 4. Sync messages (Pull/Push) flow via Plumtree's unicast channel
//!
//! # Wire Format
//!
//! ```text
//! local_state format (48 bytes):
//! ┌────────────────┬──────────────┬──────────────┐
//! │  root_hash     │  timestamp   │  window_ms   │
//! │  (32 bytes)    │  (8 bytes)   │  (8 bytes)   │
//! └────────────────┴──────────────┴──────────────┘
//! ```

use bytes::{Buf, BufMut, Bytes, BytesMut};
use smallvec::SmallVec;
use std::sync::Arc;
use std::time::Duration;

use super::strategy::{SyncResult, SyncStrategy};
use super::SyncHandler;
use crate::message::SyncMessage;
use crate::storage::{current_time_ms, MessageStore};
use crate::MessageId;
use crate::Transport;

/// Sync strategy that uses memberlist's push-pull mechanism.
///
/// This strategy piggybacks on memberlist's existing TCP connections
/// for anti-entropy sync, avoiding the need for a separate background task.
///
/// # Type Parameters
///
/// * `I` - Node identifier type
/// * `S` - Storage backend type
///
/// # Example
///
/// ```ignore
/// use memberlist_plumtree::sync::MemberlistSyncStrategy;
///
/// let (sync_tx, sync_rx) = async_channel::bounded(64);
///
/// let strategy = MemberlistSyncStrategy::new(
///     local_id,
///     sync_handler,
///     Duration::from_secs(90),  // sync_window
///     sync_tx,
/// );
///
/// // In PlumtreeNodeDelegate, use:
/// // - strategy.local_state() in local_state()
/// // - strategy.merge_remote_state() in merge_remote_state()
/// ```
pub struct MemberlistSyncStrategy<I, S: MessageStore> {
    sync_handler: Arc<SyncHandler<S>>,
    sync_window: Duration,
    /// Channel to send sync requests when hash mismatch detected.
    sync_request_tx: async_channel::Sender<I>,
    /// Set by [`SyncStrategy::shutdown`] to release `run_background_sync`.
    shutdown: Arc<std::sync::atomic::AtomicBool>,
    /// Wakes `run_background_sync` when `shutdown` is set.
    shutdown_notify: Arc<event_listener::Event>,
}

impl<I, S> MemberlistSyncStrategy<I, S>
where
    I: Clone + Send + Sync + 'static,
    S: MessageStore,
{
    /// Create a new memberlist sync strategy.
    ///
    /// # Arguments
    ///
    /// * `sync_handler` - The sync handler for state management
    /// * `sync_window` - Time window for sync (how far back to check)
    /// * `sync_request_tx` - Channel to send sync requests when mismatch detected
    pub fn new(
        sync_handler: Arc<SyncHandler<S>>,
        sync_window: Duration,
        sync_request_tx: async_channel::Sender<I>,
    ) -> Self {
        Self {
            sync_handler,
            sync_window,
            sync_request_tx,
            shutdown: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown_notify: Arc::new(event_listener::Event::new()),
        }
    }

    /// Get the sync handler reference.
    pub fn sync_handler(&self) -> &Arc<SyncHandler<S>> {
        &self.sync_handler
    }
}

impl<I, S> SyncStrategy<I, S> for MemberlistSyncStrategy<I, S>
where
    I: Clone + Eq + std::hash::Hash + std::fmt::Debug + Send + Sync + 'static,
    S: MessageStore + 'static,
{
    fn needs_background_task(&self) -> bool {
        false // Uses memberlist's push-pull
    }

    async fn local_state(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(48);
        let now = current_time_ms();
        let window_ms = self.sync_window.as_millis() as u64;

        // Root hash (32 bytes), over the window the follow-up exchange covers.
        // An all-history hash would differ forever once older history diverges,
        // because no exchange can repair it.
        let root_hash = self
            .sync_handler
            .root_hash_in_window(now.saturating_sub(window_ms), now);
        buf.put_slice(&root_hash);

        // Current timestamp (8 bytes)
        buf.put_u64(now);

        // Sync window in ms (8 bytes)
        buf.put_u64(window_ms);

        buf.freeze()
    }

    async fn merge_remote_state<F>(&self, buf: &[u8], peer_resolver: F)
    where
        F: FnOnce() -> Option<I> + Send,
    {
        if buf.len() < 48 {
            tracing::trace!(len = buf.len(), "sync state too short, ignoring");
            return;
        }

        // Parse remote state
        let remote_hash: [u8; 32] = buf[0..32].try_into().unwrap();
        let remote_time = (&buf[32..40]).get_u64();
        let window_ms = (&buf[40..48]).get_u64();

        // Hash the same window the peer hashed.
        let local_hash = self
            .sync_handler
            .root_hash_in_window(remote_time.saturating_sub(window_ms), remote_time);

        // Without the `sync` feature both hashes are always zero, so equality
        // means nothing; ask for the exchange, which compares IDs instead.
        if remote_hash != local_hash || !self.sync_handler.is_functional() {
            tracing::debug!(
                local = ?&local_hash[..8],
                remote = ?&remote_hash[..8],
                "sync hash mismatch, queuing sync request"
            );

            // Get peer ID and queue sync request
            if let Some(peer) = peer_resolver() {
                if let Err(e) = self.sync_request_tx.try_send(peer) {
                    tracing::warn!("failed to queue sync request: {}", e);
                }
            } else {
                tracing::trace!("no peer available for sync request");
            }
        } else {
            tracing::trace!("sync hashes match, no action needed");
        }
    }

    async fn run_background_sync<T>(&self, _transport: T)
    where
        T: Transport<I>,
    {
        // No background task needed - sync happens via push-pull hooks. Park
        // until shutdown rather than forever: a caller that spawns this
        // regardless of `needs_background_task()` must still get its task back
        // at shutdown instead of leaking it for the process lifetime.
        while !self.shutdown.load(std::sync::atomic::Ordering::Acquire) {
            let listener = self.shutdown_notify.listen();
            // Re-check after registering, so a signal racing the check above
            // cannot be missed.
            if self.shutdown.load(std::sync::atomic::Ordering::Acquire) {
                break;
            }
            listener.await;
        }
    }

    async fn handle_sync_message(
        &self,
        from: I,
        message: SyncMessage,
    ) -> SyncResult<Vec<SyncMessage>> {
        handle_sync_message_common(
            &self.sync_handler,
            from,
            message,
            self.sync_window,
            super::handler::MAX_SYNC_IDS_PER_RESPONSE,
        )
        .await
    }

    fn is_enabled(&self) -> bool {
        true
    }

    fn root_hash(&self) -> [u8; 32] {
        self.sync_handler.root_hash()
    }

    fn record_message(&self, id: MessageId, payload: &[u8]) {
        self.sync_handler.record_message(id, payload);
    }

    fn remove_message(&self, id: &MessageId) {
        self.sync_handler.remove_message(id);
    }

    fn shutdown(&self) {
        // Wake `run_background_sync` so it stops parking. This strategy has no
        // loop of its own (sync rides memberlist's push-pull), but the task
        // wrapper still awaits it and must be released.
        self.shutdown
            .store(true, std::sync::atomic::Ordering::Release);
        self.shutdown_notify.notify(usize::MAX);
    }
}

/// Common sync message handling logic shared by all strategies.
///
/// `sync_window` bounds the time range a sync round covers; it is used to scope
/// the root-hash comparison to the same set of messages the exchange can
/// actually transfer. `page_size` bounds the message IDs in one response.
pub(crate) async fn handle_sync_message_common<I, S>(
    sync_handler: &SyncHandler<S>,
    from: I,
    message: SyncMessage,
    sync_window: Duration,
    page_size: usize,
) -> SyncResult<Vec<SyncMessage>>
where
    I: Clone + std::fmt::Debug + Send + Sync,
    S: MessageStore,
{
    match message {
        SyncMessage::Request {
            root_hash,
            time_start,
            time_end,
        } => {
            tracing::debug!(?from, "handling sync request");

            let responses = sync_handler
                .answer_sync_request(root_hash, (time_start, time_end), page_size)
                .await;

            Ok(responses
                .into_iter()
                .map(|response| SyncMessage::Response {
                    matches: response.matches,
                    message_ids: SmallVec::from_vec(response.message_ids),
                    has_more: response.has_more,
                })
                .collect())
        }

        SyncMessage::Response {
            matches,
            message_ids,
            has_more,
        } => {
            if matches {
                tracing::debug!(?from, "sync complete - hashes match");
                return Ok(Vec::new());
            }

            tracing::debug!(
                ?from,
                ids = message_ids.len(),
                has_more,
                "sync response - checking for missing"
            );

            // Remember where this page ended before the IDs are consumed.
            // Messages are stored under their ID's timestamp, and the responder
            // sends every ID of the last millisecond, so the next page starts
            // right after it.
            let page_end = message_ids.iter().map(|id| id.timestamp()).max();
            let mut replies = Vec::new();

            if let Some(pull) = sync_handler
                .handle_sync_response(message_ids.to_vec())
                .await
            {
                // A Pull may name more IDs than one Push can carry; the
                // responder chunks its reply, so we can ask for the whole page.
                replies.push(SyncMessage::Pull {
                    message_ids: SmallVec::from_vec(pull.message_ids),
                });
            }

            // Continue paginating. Without this, only the first page of the
            // window is ever compared and anything past it never converges.
            // We advance by *narrowing the time window* to start just after the
            // newest ID we just saw, rather than by an offset: the range is
            // already part of the wire format, and it stays monotone even if
            // the responder's store changes between rounds.
            if has_more {
                if let Some(page_end) = page_end {
                    let now = current_time_ms();
                    let window_ms = sync_window.as_millis() as u64;
                    let window_start = now.saturating_sub(window_ms);
                    // Resume after this page, but never walk backwards out of
                    // the window or past the present.
                    let next_start = page_end.saturating_add(1).max(window_start);

                    if next_start <= now {
                        replies.push(SyncMessage::Request {
                            root_hash: sync_handler.root_hash_in_window(next_start, now),
                            time_start: next_start,
                            time_end: now,
                        });
                    }
                } else {
                    tracing::debug!(
                        ?from,
                        "peer reported more IDs but sent none; stopping pagination"
                    );
                }
            }

            Ok(replies)
        }

        SyncMessage::Pull { message_ids } => {
            tracing::debug!(?from, ids = message_ids.len(), "handling sync pull");

            // Split into wire-sized Push batches: a receiver rejects any Push
            // carrying more than MAX_SYNC_PUSH_MESSAGES entries as malformed,
            // so one oversized Push would transfer nothing and the exchange
            // would repeat forever.
            let pushes = sync_handler
                .handle_sync_pull_chunked(message_ids.to_vec())
                .await;

            Ok(pushes
                .into_iter()
                .map(|push| SyncMessage::Push {
                    messages: push
                        .messages
                        .into_iter()
                        .map(|m| (m.id, m.round, m.payload))
                        .collect(),
                })
                .collect())
        }

        SyncMessage::Push { .. } => {
            // Push messages are handled at the Plumtree level
            // (delivered via handle_message as Gossip)
            Ok(Vec::new())
        }
    }
}

#[cfg(all(test, feature = "sync"))]
mod tests {
    use super::*;
    use crate::storage::MemoryStore;

    async fn make_strategy() -> (
        MemberlistSyncStrategy<u64, MemoryStore>,
        async_channel::Receiver<u64>,
    ) {
        let store = Arc::new(MemoryStore::new(1000));
        let sync_handler = Arc::new(SyncHandler::new(store));
        let (tx, rx) = async_channel::bounded(64);

        let strategy = MemberlistSyncStrategy::new(sync_handler, Duration::from_secs(90), tx);

        (strategy, rx)
    }

    #[tokio::test]
    async fn test_memberlist_strategy_enabled() {
        let (strategy, _rx) = make_strategy().await;

        assert!(strategy.is_enabled());
        assert!(!strategy.needs_background_task());
    }

    #[tokio::test]
    async fn test_memberlist_strategy_local_state_format() {
        let (strategy, _rx) = make_strategy().await;

        let state = strategy.local_state().await;
        assert_eq!(state.len(), 48);

        // First 32 bytes should be root hash (all zeros for empty state)
        assert_eq!(&state[0..32], &[0u8; 32]);
    }

    #[tokio::test]
    async fn test_memberlist_strategy_merge_triggers_sync() {
        let (strategy, rx) = make_strategy().await;

        // Record a message so our hash is non-zero
        let id = MessageId::new();
        strategy.record_message(id, b"test");

        // Create remote state with different hash (zeros)
        let mut remote_state = BytesMut::with_capacity(48);
        remote_state.put_slice(&[0u8; 32]); // Different hash
        remote_state.put_u64(current_time_ms());
        remote_state.put_u64(90_000); // 90s window

        // Merge should trigger sync request
        strategy
            .merge_remote_state(&remote_state, || Some(42u64))
            .await;

        // Should have received sync request for peer 42
        let peer = rx.try_recv().unwrap();
        assert_eq!(peer, 42);
    }

    #[tokio::test]
    async fn test_memberlist_strategy_merge_no_sync_when_match() {
        let (strategy, rx) = make_strategy().await;

        // Get our current hash
        let local_hash = strategy.root_hash();

        // Create remote state with same hash
        let mut remote_state = BytesMut::with_capacity(48);
        remote_state.put_slice(&local_hash);
        remote_state.put_u64(current_time_ms());
        remote_state.put_u64(90_000);

        // Merge should NOT trigger sync request
        strategy
            .merge_remote_state(&remote_state, || Some(42u64))
            .await;

        // Should NOT have received any sync request
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_memberlist_strategy_handle_sync_request() {
        let (strategy, _rx) = make_strategy().await;

        // Record a message
        let id = MessageId::new();
        strategy.record_message(id, b"test");

        // Handle sync request with different hash
        let request = SyncMessage::Request {
            root_hash: [0u8; 32], // Different from our hash
            time_start: 0,
            time_end: u64::MAX,
        };

        let result = strategy.handle_sync_message(1u64, request).await;
        assert!(result.is_ok());

        let replies = result.unwrap();
        if let [SyncMessage::Response { matches, .. }] = replies.as_slice() {
            assert!(!matches); // Should not match
        } else {
            panic!("expected a single SyncResponse, got {:?}", replies);
        }
    }

    /// Divergence older than the sync window cannot be repaired by an exchange,
    /// so it must not trigger one.
    #[tokio::test]
    async fn test_memberlist_strategy_ignores_history_outside_the_window() {
        let (local, rx) = make_strategy().await;
        let (remote, _remote_rx) = make_strategy().await;

        // Only the local node holds a message from before the 90s window.
        let old = MessageId::from_parts(current_time_ms() - 600_000, 0, 0);
        local.record_message(old, b"old");
        let shared = MessageId::new();
        local.record_message(shared, b"shared");
        remote.record_message(shared, b"shared");

        let state = remote.local_state().await;
        local.merge_remote_state(&state, || Some(42u64)).await;
        assert!(rx.try_recv().is_err());

        // A difference inside the window still does.
        remote.record_message(MessageId::new(), b"new");
        let state = remote.local_state().await;
        local.merge_remote_state(&state, || Some(42u64)).await;
        assert_eq!(rx.try_recv(), Ok(42));
    }

    /// The requester resumes after the newest timestamp it was sent, so an
    /// answer has to contain every message of that millisecond.
    #[tokio::test]
    async fn test_answer_never_ends_within_a_millisecond() {
        use crate::storage::StoredMessage;

        let store = Arc::new(MemoryStore::new(1000));
        let handler = Arc::new(SyncHandler::new(store.clone()));
        let insert = |ts: u64, count: u64| {
            let store = store.clone();
            async move {
                for i in 0..count {
                    let id = MessageId::from_parts(ts, i, 0);
                    let msg = StoredMessage::with_timestamp(id, 0, Bytes::new(), ts);
                    store.insert(&msg).await.unwrap();
                }
            }
        };
        // Sizes of the responses, whether each has more, and the newest ID.
        let ask = |start: u64, page_size: usize| {
            let handler = handler.clone();
            async move {
                let request = SyncMessage::Request {
                    root_hash: [1u8; 32],
                    time_start: start,
                    time_end: 1000,
                };
                let replies = handle_sync_message_common(
                    &handler,
                    1u64,
                    request,
                    Duration::from_secs(90),
                    page_size,
                )
                .await
                .unwrap();
                replies
                    .into_iter()
                    .map(|reply| match reply {
                        SyncMessage::Response {
                            message_ids,
                            has_more,
                            ..
                        } => (message_ids.len(), has_more),
                        other => panic!("expected a response, got {:?}", other),
                    })
                    .collect::<Vec<_>>()
            }
        };

        insert(10, 5).await;
        insert(20, 250).await;
        insert(30, 3).await;

        // 5 + 250 IDs up to the end of millisecond 20, then millisecond 30.
        assert_eq!(ask(0, 100).await, [(100, false), (100, false), (55, true)]);
        assert_eq!(ask(21, 100).await, [(3, false)]);

        // Small pages: the wire limit is not the only one that has to hold.
        assert_eq!(ask(0, 2).await, [(2, false), (2, false), (1, true)]);
        assert_eq!(ask(30, 2).await, [(2, false), (1, false)]);

        // Nothing in range is still one answer.
        assert_eq!(ask(40, 100).await, [(0, false)]);
    }
}

#[cfg(all(test, not(feature = "sync")))]
mod tests_without_sync {
    use super::*;
    use crate::storage::MemoryStore;

    /// Every root hash is zero in this build, so matching hashes must not be
    /// taken for matching contents.
    #[tokio::test]
    async fn test_equal_stub_hashes_still_request_an_exchange() {
        let handler = Arc::new(SyncHandler::new(Arc::new(MemoryStore::new(10))));
        let (tx, rx) = async_channel::bounded(1);
        let strategy = MemberlistSyncStrategy::new(handler, Duration::from_secs(90), tx);

        let state = strategy.local_state().await;
        strategy.merge_remote_state(&state, || Some(42u64)).await;
        assert_eq!(rx.try_recv(), Ok(42));
    }
}
