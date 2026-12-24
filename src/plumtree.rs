//! Core Plumtree protocol implementation.
//!
//! This module provides the main `Plumtree` struct that combines
//! eager/lazy push mechanisms for efficient O(n) broadcast.

use async_channel::{Receiver, Sender};
use async_lock::RwLock;
use bytes::Bytes;
use futures_timer::Delay;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::{
    collections::HashMap,
    fmt::Debug,
    hash::Hash,
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
        Arc,
    },
};
use tracing::{debug, debug_span, info, instrument, trace, warn, Instrument};

use crate::{
    adaptive_batcher::{AdaptiveBatcher, BatcherConfig},
    cleanup_tuner::{CleanupConfig, CleanupTuner},
    compression::{compress_payload, decompress_payload},
    config::PlumtreeConfig,
    error::{Error, Result},
    health::{HealthReport, HealthReportBuilder},
    message::{MessageCache, MessageId, PlumtreeMessage},
    peer_scoring::{PeerScoring, ScoringConfig},
    peer_state::{RebalanceResult, SharedPeerState},
    priority::PriorityQueue,
    rate_limiter::RateLimiter,
    scheduler::{GraftTimer, IHaveScheduler, PendingIHave},
    PeerStateBuilder,
};

/// Number of shards for the seen map.
/// 16 shards provides good concurrency while keeping memory overhead low.
const SEEN_MAP_SHARDS: usize = 16;

/// Default max capacity per shard for the seen map.
/// With 16 shards, this gives a total capacity of ~160,000 entries.
const DEFAULT_MAX_CAPACITY_PER_SHARD: usize = 10_000;

/// Sharded map for tracking seen messages.
///
/// Uses multiple shards to reduce lock contention:
/// - Each operation only locks one shard (based on message ID hash)
/// - Cleanup iterates through shards one at a time, yielding between shards
/// - Emergency eviction occurs when a shard exceeds its capacity
///
/// This prevents the cleanup task from blocking all message processing
/// and ensures bounded memory usage even under high message velocity.
struct ShardedSeenMap<I> {
    shards: Vec<RwLock<HashMap<MessageId, SeenEntry<I>>>>,
    /// Maximum entries per shard before emergency eviction.
    max_capacity_per_shard: usize,
}

impl<I> ShardedSeenMap<I> {
    /// Create a new sharded seen map with the default number of shards and capacity.
    fn new() -> Self {
        Self::with_capacity(DEFAULT_MAX_CAPACITY_PER_SHARD)
    }

    /// Create a new sharded seen map with custom max capacity per shard.
    fn with_capacity(max_capacity_per_shard: usize) -> Self {
        let shards = (0..SEEN_MAP_SHARDS)
            .map(|_| RwLock::new(HashMap::new()))
            .collect();
        Self {
            shards,
            max_capacity_per_shard,
        }
    }

    /// Get the shard index for a message ID.
    fn shard_index(&self, id: &MessageId) -> usize {
        // Use timestamp and random bytes for distribution
        let hash = id.timestamp() as usize ^ (id.random() as usize);
        hash % self.shards.len()
    }

    /// Get read access to the shard containing the given message ID.
    async fn read_shard(
        &self,
        id: &MessageId,
    ) -> async_lock::RwLockReadGuard<'_, HashMap<MessageId, SeenEntry<I>>> {
        let idx = self.shard_index(id);
        self.shards[idx].read().await
    }

    /// Get write access to the shard containing the given message ID.
    async fn write_shard(
        &self,
        id: &MessageId,
    ) -> async_lock::RwLockWriteGuard<'_, HashMap<MessageId, SeenEntry<I>>> {
        let idx = self.shard_index(id);
        self.shards[idx].write().await
    }
}

impl<I: Clone> ShardedSeenMap<I> {
    /// Check if a message has been seen and get its entry.
    #[allow(dead_code)]
    async fn get(&self, id: &MessageId) -> Option<SeenEntry<I>> {
        let shard = self.read_shard(id).await;
        shard.get(id).cloned()
    }

    /// Check if a message has been seen.
    async fn contains(&self, id: &MessageId) -> bool {
        let shard = self.read_shard(id).await;
        shard.contains_key(id)
    }

    /// Insert a seen entry for a message.
    /// Returns true if this is a new entry, false if it already existed.
    async fn insert(&self, id: MessageId, entry: SeenEntry<I>) -> bool {
        use std::collections::hash_map::Entry;
        let mut shard = self.write_shard(&id).await;

        // Enforce capacity here too. Locally originated broadcasts arrive
        // through this path rather than the receive path, so without the same
        // eviction a high-volume publisher grows its shards without bound.
        if !shard.contains_key(&id) && shard.len() >= self.max_capacity_per_shard {
            Self::emergency_evict(&mut shard, self.max_capacity_per_shard / 10);
        }

        if let Entry::Vacant(e) = shard.entry(id) {
            e.insert(entry);
            true
        } else {
            false
        }
    }

    /// Update an existing entry or insert a new one.
    #[allow(dead_code)]
    async fn get_or_insert_with<F>(&self, id: MessageId, f: F) -> (SeenEntry<I>, bool)
    where
        F: FnOnce() -> SeenEntry<I>,
    {
        let mut shard = self.write_shard(&id).await;
        if let Some(entry) = shard.get(&id) {
            (entry.clone(), false)
        } else {
            let entry = f();
            shard.insert(id, entry.clone());
            (entry, true)
        }
    }

    /// Increment receive count for an existing entry.
    /// Returns the new count, or None if the entry doesn't exist.
    #[allow(dead_code)]
    async fn increment_receive_count(&self, id: &MessageId) -> Option<u32> {
        let mut shard = self.write_shard(id).await;
        if let Some(entry) = shard.get_mut(id) {
            entry.receive_count += 1;
            Some(entry.receive_count)
        } else {
            None
        }
    }

    /// Check if message is seen; if so, increment count. Otherwise insert new entry.
    /// Returns (is_duplicate, receive_count, evicted_count).
    ///
    /// If the shard exceeds capacity, emergency eviction removes the oldest entries.
    async fn check_and_mark_seen(
        &self,
        id: MessageId,
        entry_fn: impl FnOnce() -> SeenEntry<I>,
    ) -> (bool, u32, usize) {
        let idx = self.shard_index(&id);
        let mut shard = self.shards[idx].write().await;

        if let Some(entry) = shard.get_mut(&id) {
            entry.receive_count += 1;
            (true, entry.receive_count, 0)
        } else {
            // Check if we need emergency eviction before inserting
            let evicted = if shard.len() >= self.max_capacity_per_shard {
                Self::emergency_evict(&mut shard, self.max_capacity_per_shard / 10)
            } else {
                0
            };

            let entry = entry_fn();
            let count = entry.receive_count;
            shard.insert(id, entry);
            (false, count, evicted)
        }
    }

    /// Perform emergency eviction of oldest entries from a shard.
    /// Removes at least `target_evict` entries (more if needed to make room).
    /// Returns the number of entries evicted.
    fn emergency_evict(shard: &mut HashMap<MessageId, SeenEntry<I>>, target_evict: usize) -> usize {
        if shard.is_empty() || target_evict == 0 {
            return 0;
        }

        let to_remove = target_evict.min(shard.len());

        // Evict oldest first, but prefer entries that have stopped receiving
        // duplicates.
        //
        // Dropping the dedup entry for a message still circulating is the worst
        // possible outcome here: the next copy to arrive looks new, so it is
        // re-delivered to the application and re-forwarded to eager peers —
        // amplifying traffic at precisely the moment the node is already
        // overloaded enough to need emergency eviction. A high `receive_count`
        // means copies are still arriving, so those entries are held back and
        // quiet ones go first.
        //
        // Still O(n): the sort key is a coarse bucket, not a full ordering.
        let mut entries: Vec<(MessageId, bool, std::time::Instant)> = shard
            .iter()
            .map(|(id, entry)| (*id, entry.receive_count > 1, entry.seen_at))
            .collect();

        // Partition so the `to_remove` best eviction candidates are at the
        // front: not-still-circulating before still-circulating, oldest first
        // within each group.
        entries.select_nth_unstable_by_key(to_remove - 1, |(_, circulating, seen_at)| {
            (*circulating, *seen_at)
        });

        for (id, _, _) in entries.iter().take(to_remove) {
            shard.remove(id);
        }

        to_remove
    }

    /// Clean up expired entries from one shard.
    /// Returns the number of entries removed.
    async fn cleanup_shard(
        &self,
        shard_idx: usize,
        now: std::time::Instant,
        ttl: std::time::Duration,
    ) -> usize {
        let mut shard = self.shards[shard_idx].write().await;
        let before = shard.len();
        shard.retain(|_, entry| now.duration_since(entry.seen_at) < ttl);
        before.saturating_sub(shard.len())
    }

    /// Get the total number of entries across all shards.
    #[allow(dead_code)]
    async fn len(&self) -> usize {
        let mut total = 0;
        for shard in &self.shards {
            total += shard.read().await.len();
        }
        total
    }

    /// Try to get the approximate total number of entries (non-blocking).
    /// Returns None if any shard lock cannot be acquired immediately.
    fn try_len(&self) -> Option<usize> {
        let mut total = 0;
        for shard in &self.shards {
            total += shard.try_read()?.len();
        }
        Some(total)
    }

    /// Get the number of shards.
    fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Get the maximum capacity per shard.
    fn max_capacity_per_shard(&self) -> usize {
        self.max_capacity_per_shard
    }

    /// Get the total maximum capacity across all shards.
    fn total_capacity(&self) -> usize {
        self.shards.len() * self.max_capacity_per_shard
    }
}

/// Delegate trait for receiving Plumtree events.
///
/// Implement this trait to handle delivered messages and other events.
///
/// # Type Parameters
///
/// - `I`: The peer identifier type (same as used with `Plumtree<I, D>`)
///
/// # Important Notes
///
/// - **Non-blocking**: All methods should return quickly. If your implementation
///   needs to perform heavy computation or blocking I/O (e.g., writing to a database),
///   spawn the work in a separate task to avoid blocking the Plumtree message loop.
/// - **Thread-safe**: Methods may be called concurrently from multiple threads.
///
/// # Example (Non-blocking delivery)
///
/// ```ignore
/// impl PlumtreeDelegate<NodeId> for MyApp {
///     fn on_deliver(&self, message_id: MessageId, payload: Bytes) {
///         let tx = self.delivery_tx.clone();
///         tokio::spawn(async move {
///             // Heavy processing in background
///             tx.send((message_id, payload)).await.ok();
///         });
///     }
///
///     fn on_graft_failed(&self, message_id: &MessageId, peer: &NodeId) {
///         tracing::warn!("Graft failed for {:?} from peer {:?}", message_id, peer);
///     }
/// }
/// ```
pub trait PlumtreeDelegate<I = ()>: Send + Sync + 'static {
    /// Called when a message is delivered (first time received).
    ///
    /// **Warning**: This is called synchronously in the message processing path.
    /// Long-running operations here will block message forwarding and tree repair.
    /// For heavy processing, spawn a background task instead.
    fn on_deliver(&self, message_id: MessageId, payload: Bytes);

    /// Called when a peer is promoted to eager.
    fn on_eager_promotion(&self, _peer: &I) {}

    /// Called when a peer is demoted to lazy.
    fn on_lazy_demotion(&self, _peer: &I) {}

    /// Called when a Graft is sent (tree repair).
    fn on_graft_sent(&self, _peer: &I, _message_id: &MessageId) {}

    /// Called when a Prune is sent (tree optimization).
    fn on_prune_sent(&self, _peer: &I) {}

    /// Called when Graft retries for a message are exhausted (zombie peer detection).
    ///
    /// This indicates that the message could not be retrieved from any peer after
    /// maximum retry attempts. The peer that originally sent the IHave may be dead
    /// or unreachable.
    ///
    /// Implementations may want to:
    /// - Log a warning about the potentially dead peer
    /// - Track failed peers for health monitoring
    /// - Trigger peer removal if failures persist
    fn on_graft_failed(&self, _message_id: &MessageId, _peer: &I) {}
}

// Manual implementations for Arc<T> and Box<T> since auto_impl doesn't handle generic traits well
impl<I, T: PlumtreeDelegate<I> + ?Sized> PlumtreeDelegate<I> for Arc<T> {
    fn on_deliver(&self, message_id: MessageId, payload: Bytes) {
        (**self).on_deliver(message_id, payload)
    }
    fn on_eager_promotion(&self, peer: &I) {
        (**self).on_eager_promotion(peer)
    }
    fn on_lazy_demotion(&self, peer: &I) {
        (**self).on_lazy_demotion(peer)
    }
    fn on_graft_sent(&self, peer: &I, message_id: &MessageId) {
        (**self).on_graft_sent(peer, message_id)
    }
    fn on_prune_sent(&self, peer: &I) {
        (**self).on_prune_sent(peer)
    }
    fn on_graft_failed(&self, message_id: &MessageId, peer: &I) {
        (**self).on_graft_failed(message_id, peer)
    }
}

impl<I, T: PlumtreeDelegate<I> + ?Sized> PlumtreeDelegate<I> for Box<T> {
    fn on_deliver(&self, message_id: MessageId, payload: Bytes) {
        (**self).on_deliver(message_id, payload)
    }
    fn on_eager_promotion(&self, peer: &I) {
        (**self).on_eager_promotion(peer)
    }
    fn on_lazy_demotion(&self, peer: &I) {
        (**self).on_lazy_demotion(peer)
    }
    fn on_graft_sent(&self, peer: &I, message_id: &MessageId) {
        (**self).on_graft_sent(peer, message_id)
    }
    fn on_prune_sent(&self, peer: &I) {
        (**self).on_prune_sent(peer)
    }
    fn on_graft_failed(&self, message_id: &MessageId, peer: &I) {
        (**self).on_graft_failed(message_id, peer)
    }
}

/// No-op delegate for when no handler is needed.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopDelegate;

impl<I> PlumtreeDelegate<I> for NoopDelegate {
    fn on_deliver(&self, _message_id: MessageId, _payload: Bytes) {}
}

/// Core Plumtree broadcast implementation.
///
/// Combines SWIM-based membership (via memberlist) with Plumtree's
/// epidemic broadcast trees for efficient O(n) message dissemination.
///
/// # Type Parameters
///
/// - `I`: Node identifier type (must be clonable, hashable, and serializable)
/// - `D`: Delegate type for receiving events
pub struct Plumtree<I, D = NoopDelegate> {
    /// Inner state.
    inner: Arc<PlumtreeInner<I, D>>,
}

struct PlumtreeInner<I, D> {
    /// Peer state (eager and lazy sets).
    peers: SharedPeerState<I>,

    /// Message cache for Graft requests.
    cache: Arc<MessageCache>,

    /// IHave scheduler.
    scheduler: Arc<IHaveScheduler>,

    /// Graft timer for tracking pending messages.
    graft_timer: Arc<GraftTimer<I>>,

    /// Rate limiter for Graft requests (per-peer).
    graft_rate_limiter: RateLimiter<I>,

    /// Peer scoring for RTT- and failure-based peer ranking (eager-peer
    /// promotion and topology rebalancing).
    peer_scoring: Arc<PeerScoring<I>>,

    /// Dynamic cleanup tuning based on system load.
    cleanup_tuner: Arc<CleanupTuner>,

    /// Adaptive IHave batching based on network conditions.
    adaptive_batcher: Arc<AdaptiveBatcher>,

    /// Event delegate.
    delegate: D,

    /// Configuration.
    config: PlumtreeConfig,

    /// Local node ID.
    local_id: I,

    /// Current broadcast round.
    round: AtomicU32,

    /// Shutdown flag.
    shutdown: AtomicBool,
    /// Notifies background loops when `shutdown` is set, so they wake at once
    /// instead of sleeping out their full interval first.
    shutdown_notify: event_listener::Event,

    /// Priority queue for outgoing messages.
    outgoing_queue: Arc<Mutex<PriorityQueue<OutgoingMessage<I>>>>,

    /// Notification channel to wake up the receiver when messages are available.
    outgoing_notify: Sender<()>,

    /// Channel for incoming messages.
    incoming_tx: Sender<IncomingMessage<I>>,

    /// Track messages seen for deduplication and parent tracking.
    ///
    /// Uses sharded locking to reduce contention:
    /// - Each message operation only locks one shard (based on message ID hash)
    /// - Cleanup iterates through shards one at a time, yielding between shards
    /// - This prevents the cleanup task from blocking all message processing
    seen: ShardedSeenMap<I>,

    /// Counter for successful grafts (IHave -> Graft -> received message).
    successful_grafts: AtomicU64,

    /// Counter for failed grafts (max retries exceeded).
    failed_grafts: AtomicU64,
}

impl<I: Clone, D> PlumtreeInner<I, D> {
    /// Enqueue an outgoing message with priority, see [`enqueue_outgoing`].
    fn enqueue_message(&self, msg: OutgoingMessage<I>) -> bool {
        enqueue_outgoing(&self.outgoing_queue, &self.outgoing_notify, msg)
    }
}

/// Enqueue an outgoing message with priority.
///
/// Never waits for queue space: returns `true` if the message was enqueued,
/// `false` if the queue for its priority was full. The lock is only ever held
/// for a single push or pop, so contention is not a reason to drop.
fn enqueue_outgoing<I>(
    queue: &Mutex<PriorityQueue<OutgoingMessage<I>>>,
    notify: &Sender<()>,
    msg: OutgoingMessage<I>,
) -> bool {
    let priority = msg.priority;
    let queued = queue.lock().push(msg, priority).is_ok();

    if queued {
        // Record metrics
        #[cfg(feature = "metrics")]
        crate::metrics::record_priority_enqueue(priority);

        // Notify the receiver (non-blocking, ignore if already notified)
        let _ = notify.try_send(());
    } else {
        // Queue full, message dropped
        #[cfg(feature = "metrics")]
        crate::metrics::record_priority_drop(priority);

        trace!(?priority, "outgoing priority queue full, message dropped");
    }
    queued
}

/// The message that makes `peer` treat its edge to us as eager.
///
/// Graft is the wire message for that. There is no message to recover here, so
/// the ID is the all-zero sentinel: the receiver promotes us, finds nothing in
/// its cache for that ID, and logs a miss without sending a payload.
fn eager_edge_notice<I>(peer: I) -> OutgoingMessage<I> {
    OutgoingMessage::unicast(
        peer,
        PlumtreeMessage::Graft {
            message_id: GRAFT_TOPOLOGY_ONLY,
            round: 0,
        },
    )
}

/// Entry for tracking seen messages and their delivery parent.
#[derive(Debug, Clone)]
struct SeenEntry<I> {
    /// Round when first seen.
    /// Reserved for future use in protocol diagnostics.
    #[allow(dead_code)]
    round: u32,
    /// Number of times received.
    receive_count: u32,
    /// When this entry was first seen (for TTL-based cleanup).
    seen_at: std::time::Instant,
    /// Parent peer who delivered this message first.
    /// Reserved for future use in tree repair when a better path is found.
    #[allow(dead_code)]
    parent: Option<I>,
}

/// Statistics about the seen map (deduplication map).
#[derive(Debug, Clone, Copy)]
pub struct SeenMapStats {
    /// Current number of entries in the map.
    pub size: usize,
    /// Total maximum capacity across all shards.
    pub capacity: usize,
    /// Current utilization (size / capacity).
    pub utilization: f64,
    /// Number of shards.
    pub shard_count: usize,
    /// Maximum entries per shard.
    pub max_per_shard: usize,
}

/// Outgoing message to be sent.
#[derive(Debug)]
pub struct OutgoingMessage<I> {
    /// Target peer for unicast messages, None for broadcast.
    pub target: Option<I>,
    /// Message to send.
    pub message: PlumtreeMessage,
    /// Message priority for scheduling.
    pub priority: crate::priority::MessagePriority,
}

impl<I> OutgoingMessage<I> {
    /// Create a unicast message to a specific peer.
    ///
    /// Priority is automatically derived from the message type.
    pub fn unicast(target: I, message: PlumtreeMessage) -> Self {
        let priority = message.priority();
        Self {
            target: Some(target),
            message,
            priority,
        }
    }

    /// Create a broadcast message (for initial broadcast only).
    ///
    /// Priority is automatically derived from the message type.
    pub fn broadcast(message: PlumtreeMessage) -> Self {
        let priority = message.priority();
        Self {
            target: None,
            message,
            priority,
        }
    }

    /// Check if this is a unicast message.
    pub fn is_unicast(&self) -> bool {
        self.target.is_some()
    }

    /// Check if this is a broadcast message.
    pub fn is_broadcast(&self) -> bool {
        self.target.is_none()
    }
}

/// Message ID used by a Graft that carries no payload request.
///
/// Sent when maintenance promotes a peer to eager: the point is to make the
/// tree edge symmetric, not to recover a message. A receiver looks this ID up,
/// finds nothing, and completes the promotion without sending a payload.
pub const GRAFT_TOPOLOGY_ONLY: MessageId = MessageId::from_parts(0, 0, 0);

/// Incoming message received from a peer.
#[derive(Debug)]
pub struct IncomingMessage<I> {
    /// Source peer.
    pub from: I,
    /// Received message.
    pub message: PlumtreeMessage,
}

impl<I, D> Plumtree<I, D>
where
    I: Clone + Eq + Hash + Ord + Debug + Send + Sync + 'static,
    D: PlumtreeDelegate<I>,
{
    /// Create a new Plumtree instance.
    ///
    /// # Arguments
    ///
    /// - `local_id`: This node's identifier
    /// - `config`: Plumtree configuration
    /// - `delegate`: Event handler
    ///
    /// # Panics
    ///
    /// Panics if `config` is invalid (see [`PlumtreeConfig::validate`]).
    /// Use [`Plumtree::try_new`] to handle an invalid configuration as an
    /// error instead — preferable when the config comes from a file, flags, or
    /// any other runtime source.
    pub fn new(local_id: I, config: PlumtreeConfig, delegate: D) -> (Self, PlumtreeHandle<I>) {
        match Self::try_new(local_id, config, delegate) {
            Ok(result) => result,
            Err(e) => panic!("Invalid PlumtreeConfig: {}", e),
        }
    }

    /// Create a new Plumtree instance, returning an error for invalid config.
    ///
    /// Same as [`Plumtree::new`] but reports a configuration problem as
    /// [`Error::Config`] rather than panicking.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if `config` fails [`PlumtreeConfig::validate`]
    /// — for example an `ihave_batch_size` above the wire limit, which would
    /// otherwise disable missed-message recovery cluster-wide with no error.
    pub fn try_new(
        local_id: I,
        config: PlumtreeConfig,
        delegate: D,
    ) -> Result<(Self, PlumtreeHandle<I>)> {
        // Validate configuration
        config.validate().map_err(Error::Config)?;

        // Initialize metrics descriptions (safe to call multiple times)
        #[cfg(feature = "metrics")]
        crate::metrics::init_metrics();

        // Create priority queue for outgoing messages
        let priority_config = config.priority.clone();
        let outgoing_queue = Arc::new(Mutex::new(PriorityQueue::new(priority_config)));

        // Notification channel to wake up the receiver
        let (outgoing_notify, outgoing_notify_rx) = async_channel::bounded(1);

        let (incoming_tx, incoming_rx) = async_channel::bounded(1024);

        // Rate limiter: allow 10 Graft requests per peer per second, burst of 20
        let graft_rate_limiter = RateLimiter::new(
            config.graft_rate_limit_burst,
            config.graft_rate_limit_per_second,
        );

        // Create peer state with or without hash ring topology
        // Always set local_id for diverse peer selection even without hash ring
        let mut peer_builder = PeerStateBuilder::new()
            .with_local_id(local_id.clone())
            .use_hash_ring(config.use_hash_ring)
            .with_protect_ring_neighbors(config.protect_ring_neighbors)
            .with_max_protected_neighbors(config.max_protected_neighbors);

        // Apply hard caps if configured
        if let Some(max) = config.max_eager_peers {
            peer_builder = peer_builder.with_max_eager_peers(max);
        }
        if let Some(max) = config.max_lazy_peers {
            peer_builder = peer_builder.with_max_lazy_peers(max);
        }

        let peers = Arc::new(peer_builder.build());

        // Memberlist's event delegate shares the peer state but has no way to
        // send, so it announces role changes through here. The sender is weak:
        // the delegate may outlive this instance, and must not keep the
        // outgoing channel open then.
        let role_queue = outgoing_queue.clone();
        let role_notify = outgoing_notify.downgrade();
        peers.set_role_change_notifier(move |changes| {
            let Some(notify) = role_notify.upgrade() else {
                return;
            };
            for peer in &changes.promoted {
                enqueue_outgoing(&role_queue, &notify, eager_edge_notice(peer.clone()));
            }
            for peer in &changes.demoted {
                let prune = OutgoingMessage::unicast(peer.clone(), PlumtreeMessage::Prune);
                enqueue_outgoing(&role_queue, &notify, prune);
            }
        });

        let inner = Arc::new(PlumtreeInner {
            peers,
            cache: Arc::new(MessageCache::new(
                config.message_cache_ttl,
                config.message_cache_max_size,
            )),
            scheduler: Arc::new(IHaveScheduler::new(
                config.ihave_interval,
                config.ihave_batch_size,
                10000,
            )),
            graft_timer: Arc::new(GraftTimer::with_backoff(
                config.graft_timeout,
                config.graft_timeout * 8,
                config.graft_max_retries,
            )),
            graft_rate_limiter,
            peer_scoring: Arc::new(PeerScoring::new(ScoringConfig::default())),
            cleanup_tuner: Arc::new(CleanupTuner::new(CleanupConfig::default())),
            adaptive_batcher: Arc::new(AdaptiveBatcher::new(BatcherConfig::default())),
            delegate,
            config,
            local_id,
            round: AtomicU32::new(0),
            shutdown: AtomicBool::new(false),
            shutdown_notify: event_listener::Event::new(),
            outgoing_queue: outgoing_queue.clone(),
            outgoing_notify,
            incoming_tx,
            seen: ShardedSeenMap::new(),
            successful_grafts: AtomicU64::new(0),
            failed_grafts: AtomicU64::new(0),
        });

        let plumtree = Self {
            inner: inner.clone(),
        };

        let handle = PlumtreeHandle {
            outgoing_queue,
            outgoing_notify_rx,
            incoming_rx,
            incoming_tx: plumtree.inner.incoming_tx.clone(),
        };

        Ok((plumtree, handle))
    }

    /// Get the local node ID.
    pub fn local_id(&self) -> &I {
        &self.inner.local_id
    }

    /// Get the configuration.
    pub fn config(&self) -> &PlumtreeConfig {
        &self.inner.config
    }

    /// Get peer statistics.
    pub fn peer_stats(&self) -> crate::peer_state::PeerStats {
        self.inner.peers.stats()
    }

    /// Get cache statistics.
    pub fn cache_stats(&self) -> crate::message::CacheStats {
        self.inner.cache.stats()
    }

    /// Get seen map statistics (deduplication map).
    ///
    /// Returns None if the statistics cannot be computed without blocking.
    pub fn seen_map_stats(&self) -> Option<SeenMapStats> {
        let size = self.inner.seen.try_len()?;
        let capacity = self.inner.seen.total_capacity();
        let utilization = if capacity > 0 {
            size as f64 / capacity as f64
        } else {
            0.0
        };
        Some(SeenMapStats {
            size,
            capacity,
            utilization,
            shard_count: self.inner.seen.shard_count(),
            max_per_shard: self.inner.seen.max_capacity_per_shard(),
        })
    }

    /// Get peer scoring statistics.
    pub fn scoring_stats(&self) -> crate::peer_scoring::ScoringStats {
        self.inner.peer_scoring.stats()
    }

    /// Get cleanup tuner statistics.
    pub fn cleanup_stats(&self) -> crate::cleanup_tuner::CleanupStats {
        self.inner.cleanup_tuner.stats()
    }

    /// Get adaptive batcher statistics.
    pub fn batcher_stats(&self) -> crate::adaptive_batcher::BatcherStats {
        self.inner.adaptive_batcher.stats()
    }

    /// Record an RTT sample for a peer.
    ///
    /// Call this when receiving a response from a peer to update their score.
    /// Lower RTT results in higher peer scores.
    pub fn record_peer_rtt(&self, peer: &I, rtt: std::time::Duration) {
        self.inner.peer_scoring.record_rtt(peer, rtt);
    }

    /// Record a failure for a peer (e.g., timeout, connection error).
    ///
    /// This penalizes the peer's score, making them less likely to be
    /// selected for eager promotion.
    pub fn record_peer_failure(&self, peer: &I) {
        self.inner.peer_scoring.record_failure(peer);
    }

    /// Get the score for a specific peer.
    pub fn get_peer_score(&self, peer: &I) -> Option<crate::peer_scoring::PeerScore> {
        self.inner.peer_scoring.get_score(peer)
    }

    /// Get the best peers by score for potential eager promotion.
    pub fn best_peers_for_eager(&self, count: usize) -> Vec<I> {
        self.inner.peer_scoring.best_peers(count)
    }

    /// Get a health report for the protocol.
    ///
    /// The health report provides information about peer connectivity,
    /// message delivery status, and cache utilization.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let health = plumtree.health();
    /// if health.status.is_unhealthy() {
    ///     eprintln!("Warning: {}", health.message);
    /// }
    /// ```
    pub fn health(&self) -> HealthReport {
        let peer_stats = self.inner.peers.stats();
        let cache_stats = self.inner.cache.stats();
        let pending_grafts = self.inner.graft_timer.pending_count();

        let successful_grafts = self.inner.successful_grafts.load(Ordering::Relaxed);
        let failed_grafts = self.inner.failed_grafts.load(Ordering::Relaxed);

        let total_peers = peer_stats.eager_count + peer_stats.lazy_count;

        HealthReportBuilder::new()
            .peers(
                total_peers,
                peer_stats.eager_count,
                peer_stats.lazy_count,
                self.inner
                    .peers
                    .capped_eager_target(self.inner.config.eager_fanout),
            )
            .grafts(pending_grafts, successful_grafts, failed_grafts)
            .cache(
                cache_stats.entries,
                self.inner.config.message_cache_max_size,
                self.inner.config.message_cache_ttl,
            )
            .shutdown(self.inner.shutdown.load(Ordering::Acquire))
            .with_health_config(self.inner.config.health.clone())
            .build()
    }

    /// Add a peer with automatic classification.
    ///
    /// The peer is automatically classified as eager or lazy based on
    /// the current state and configuration:
    /// - If `max_peers` is set and the limit is reached, the peer is rejected
    /// - If the eager set is below `eager_fanout`, the peer joins as eager
    /// - Otherwise, the peer joins as lazy
    ///
    /// Returns the result of the add operation.
    pub fn add_peer(&self, peer: I) -> crate::peer_state::AddPeerResult {
        use crate::peer_state::AddPeerResult;

        if peer == self.inner.local_id {
            return AddPeerResult::AlreadyExists;
        }

        let (result, changes) = self.inner.peers.add_peer_tracked(
            peer,
            self.inner.config.max_peers,
            self.inner.config.eager_fanout,
            true,
        );
        self.announce_role_changes(&changes);

        #[cfg(feature = "metrics")]
        {
            if matches!(result, AddPeerResult::AddedEager | AddPeerResult::AddedLazy) {
                crate::metrics::record_peer_added();
            }
            self.inner.peers.publish_gauges();
        }

        result
    }

    /// Add a peer to the lazy set only (traditional behavior).
    ///
    /// New peers always start as lazy. They are promoted to eager
    /// via the Graft mechanism if needed.
    ///
    /// If `max_peers` is configured, the peer will not be added if the limit is reached.
    /// The max_peers check and add are performed atomically under a single lock
    /// via `add_peer_auto` to prevent TOCTOU races.
    pub fn add_peer_lazy(&self, peer: I) {
        if peer != self.inner.local_id {
            // Use add_peer_auto with eager_fanout=0 to force lazy-only placement.
            // This performs the max_peers check atomically inside the PeerState lock.
            let (_result, changes) = self.inner.peers.add_peer_tracked(
                peer,
                self.inner.config.max_peers,
                0, // eager_fanout=0: always add as lazy
                true,
            );
            self.announce_role_changes(&changes);

            #[cfg(feature = "metrics")]
            {
                use crate::peer_state::AddPeerResult;
                if matches!(
                    _result,
                    AddPeerResult::AddedEager | AddPeerResult::AddedLazy
                ) {
                    crate::metrics::record_peer_added();
                }
                self.inner.peers.publish_gauges();
            }
        }
    }

    /// Remove a peer.
    ///
    /// Removes the peer from both the topology state (eager/lazy sets) and
    /// the scoring state (RTT, failure counts) to prevent memory leaks.
    pub fn remove_peer(&self, peer: &I) {
        #[cfg_attr(not(feature = "metrics"), allow(unused_variables))]
        let (removed, changes) = self
            .inner
            .peers
            .remove_peer_tracked(peer, self.inner.config.eager_fanout);
        self.announce_role_changes(&changes);

        // Clean up scoring data to free memory for departed peers
        self.inner.peer_scoring.remove_peer(peer);

        // Drop the departed peer's Graft rate-limiter bucket too, rather than
        // waiting for the next cleanup sweep to notice it.
        self.inner.graft_rate_limiter.remove(peer);

        #[cfg(feature = "metrics")]
        if removed != crate::peer_state::RemovePeerResult::NotFound {
            crate::metrics::record_peer_removed();
            self.inner.peers.publish_gauges();
        }
    }

    /// Broadcast a message to all nodes.
    ///
    /// The message is sent immediately to eager peers and queued
    /// as IHave announcements for lazy peers.
    ///
    /// Returns the unique message ID assigned to this broadcast.
    #[instrument(skip(self, payload), fields(payload_size))]
    pub async fn broadcast(&self, payload: impl Into<Bytes>) -> Result<MessageId> {
        // Check if shutdown has been requested
        if self.is_shutdown() {
            return Err(Error::Shutdown);
        }

        let raw_payload = payload.into();
        let payload_size = raw_payload.len();
        tracing::Span::current().record("payload_size", payload_size);

        // Check size limit (before compression)
        if payload_size > self.inner.config.max_message_size {
            warn!(
                payload_size,
                max_size = self.inner.config.max_message_size,
                "message too large"
            );
            return Err(Error::MessageTooLarge {
                size: payload_size,
                max_size: self.inner.config.max_message_size,
            });
        }

        // Compress the payload if enabled
        #[cfg(feature = "metrics")]
        let (payload, compression_stats) =
            compress_payload(&raw_payload, &self.inner.config.compression);
        #[cfg(not(feature = "metrics"))]
        let (payload, _compression_stats) =
            compress_payload(&raw_payload, &self.inner.config.compression);

        // Record compression metrics
        #[cfg(feature = "metrics")]
        if let Some((original, compressed)) = compression_stats {
            crate::metrics::record_compression(original, compressed);
        }

        let msg_id = MessageId::new();
        let round = self.inner.round.fetch_add(1, Ordering::Relaxed);

        debug!(
            message_id = %msg_id,
            round,
            payload_size,
            compressed_size = payload.len(),
            "broadcasting new message"
        );

        // Cache the compressed message
        self.inner.cache.insert(msg_id, payload.clone());

        // Mark as seen (no parent since we originated this message)
        self.inner
            .seen
            .insert(
                msg_id,
                SeenEntry {
                    round,
                    receive_count: 1,
                    seen_at: std::time::Instant::now(),
                    parent: None, // We originated this message
                },
            )
            .await;

        // Send to eager peers with backpressure handling
        let eager_peers = self.inner.peers.eager_peers();
        let eager_count = eager_peers.len();
        let mut dropped_count = 0;

        for peer in eager_peers {
            let msg = PlumtreeMessage::Gossip {
                id: msg_id,
                round,
                payload: payload.clone(),
            };
            // Never blocks: a full queue drops the message (backpressure)
            if !self
                .inner
                .enqueue_message(OutgoingMessage::unicast(peer.clone(), msg))
            {
                self.announce_dropped_push(peer, msg_id, round);
                dropped_count += 1;
                trace!(
                    message_id = %msg_id,
                    "outgoing queue full, message to eager peer dropped"
                );
            }
        }

        // Queue IHave for lazy peers
        self.inner.scheduler.queue().push(msg_id, round);

        // Check for backpressure condition
        if dropped_count > 0 {
            warn!(
                message_id = %msg_id,
                dropped = dropped_count,
                total_eager = eager_count,
                "backpressure: some eager push messages were dropped"
            );
            // Still return the message ID since it was cached and IHave was queued.
            // The message can still reach peers via lazy push (IHave/Graft).
            // But warn the caller about backpressure so they can throttle.
            if dropped_count == eager_count && eager_count > 0 {
                // All eager messages dropped - severe backpressure
                // Message still propagates via lazy path (IHave was queued above)
                warn!(
                    message_id = %msg_id,
                    "all eager pushes dropped due to backpressure, relying on lazy path"
                );
            }
        }

        trace!(
            message_id = %msg_id,
            eager_peers = eager_count,
            sent = eager_count - dropped_count,
            "broadcast complete, IHave queued for lazy peers"
        );

        // Record metrics
        #[cfg(feature = "metrics")]
        {
            crate::metrics::record_broadcast();
            crate::metrics::record_message_size(payload_size);
            // Record gossip sent for each eager peer we sent to
            for _ in 0..(eager_count - dropped_count) {
                crate::metrics::record_gossip_sent();
            }
        }

        Ok(msg_id)
    }

    /// Handle an incoming Plumtree message.
    ///
    /// This should be called when a message is received from the network.
    pub async fn handle_message(&self, from: I, message: PlumtreeMessage) -> Result<()> {
        if self.inner.shutdown.load(Ordering::Acquire) {
            return Err(Error::Shutdown);
        }

        let msg_type = message.type_name();
        let span = debug_span!("handle_message", msg_type, ?from);

        async {
            match message {
                PlumtreeMessage::Gossip { id, round, payload } => {
                    self.handle_gossip(from, id, round, payload).await
                }
                PlumtreeMessage::IHave { message_ids, round } => {
                    self.handle_ihave(from, message_ids, round).await
                }
                PlumtreeMessage::Graft { message_id, round } => {
                    self.handle_graft(from, message_id, round).await
                }
                PlumtreeMessage::Prune => self.handle_prune(from).await,
                PlumtreeMessage::Sync(sync_msg) => {
                    // Sync message handling is not implemented in this module.
                    // Use the sync module for anti-entropy synchronization.
                    trace!("received sync message: {:?}", sync_msg.type_name());
                    Ok(())
                }
            }
        }
        .instrument(span)
        .await
    }

    /// Handle a Gossip message (eager push).
    async fn handle_gossip(
        &self,
        from: I,
        msg_id: MessageId,
        round: u32,
        payload: Bytes,
    ) -> Result<()> {
        let payload_size = payload.len();
        trace!(
            message_id = %msg_id,
            round,
            payload_size,
            "received gossip"
        );

        // Record message for cleanup tuner's message rate tracking
        self.inner.cleanup_tuner.record_message();
        // Record message for adaptive batcher's throughput tracking
        self.inner.adaptive_batcher.record_message();

        // Decompress the payload before the ID is marked as seen: a copy that
        // cannot be delivered must never make an intact one, possibly being
        // handled at the same time, look like a duplicate. Known duplicates skip
        // this, their payload is not needed.
        //
        // The output is capped at `max_message_size`: an incoming frame is
        // untrusted input, and an uncapped inflate lets a peer turn a tiny
        // frame into a multi-gigabyte allocation. A payload that fails to
        // decompress (or refuses to fit) is dropped outright — delivering the
        // still-compressed bytes to the application would hand it garbage it
        // has no way to recognize as such, and forwarding it would spread the
        // hostile frame across the tree.
        let decompressed_payload = if self.inner.seen.contains(&msg_id).await {
            None
        } else {
            match decompress_payload(&payload, self.inner.config.max_message_size) {
                Ok(data) => Some(data),
                Err(e) => {
                    warn!(
                        message_id = %msg_id,
                        error = %e,
                        payload_size,
                        "dropping message: payload failed to decompress within limits"
                    );
                    #[cfg(feature = "metrics")]
                    crate::metrics::record_decompress_failure();
                    // Any Graft timer keeps running: this copy delivered nothing.
                    return Ok(());
                }
            }
        };

        // Check if already seen and track parent atomically (single shard lock)
        let (is_duplicate, receive_count, evicted) = self
            .inner
            .seen
            .check_and_mark_seen(msg_id, || SeenEntry {
                round,
                receive_count: 1,
                seen_at: std::time::Instant::now(),
                parent: Some(from.clone()), // Track who delivered this message
            })
            .await;

        if evicted > 0 {
            debug!(
                message_id = %msg_id,
                evicted,
                "emergency eviction in seen map due to capacity"
            );
            #[cfg(feature = "metrics")]
            crate::metrics::record_seen_map_evictions(evicted);
        }

        // Without a payload the message was a duplicate a moment ago, and stays
        // one even if its entry has expired since.
        let new_payload = decompressed_payload.filter(|_| !is_duplicate);
        let Some(decompressed_payload) = new_payload else {
            // The message is here already; an IHave handled concurrently with
            // its first delivery may have armed the timer all the same.
            self.cancel_graft_timer(&msg_id);

            trace!(
                message_id = %msg_id,
                receive_count,
                "duplicate gossip received"
            );

            #[cfg(feature = "metrics")]
            crate::metrics::record_duplicate();

            // Optimization: prune redundant path after threshold
            if receive_count > self.inner.config.optimization_threshold {
                // Only send Prune if the peer is in the eager set
                // Pruning a peer that is already lazy is redundant traffic
                if self.inner.peers.is_eager(&from) {
                    debug!(
                        message_id = %msg_id,
                        receive_count,
                        threshold = self.inner.config.optimization_threshold,
                        "pruning redundant path"
                    );
                    // Send Prune unicast to the duplicate sender
                    self.inner.enqueue_message(OutgoingMessage::unicast(
                        from.clone(),
                        PlumtreeMessage::Prune,
                    ));
                    self.inner.delegate.on_prune_sent(&from);

                    #[cfg(feature = "metrics")]
                    crate::metrics::record_prune_sent();

                    // Demote to lazy
                    if self.inner.peers.demote_to_lazy(&from) {
                        self.inner.delegate.on_lazy_demotion(&from);

                        #[cfg(feature = "metrics")]
                        {
                            crate::metrics::record_peer_demotion();
                            self.inner.peers.publish_gauges();
                        }
                    }
                }
            }
            return Ok(());
        };

        // First time seeing this message (parent already tracked above)
        debug!(
            message_id = %msg_id,
            round,
            payload_size,
            "delivering new message"
        );

        self.cancel_graft_timer(&msg_id);

        // Cache the compressed payload for potential Graft requests. Done only
        // after the payload is known to be well-formed, so we never serve a
        // rejected frame onward to grafting peers.
        self.inner.cache.insert(msg_id, payload.clone());

        // Deliver decompressed payload to application
        self.inner
            .delegate
            .on_deliver(msg_id, decompressed_payload.clone());

        // Record delivery metrics (use decompressed size for accurate stats)
        #[cfg(feature = "metrics")]
        {
            crate::metrics::record_delivery();
            crate::metrics::record_message_size(decompressed_payload.len());
            crate::metrics::record_message_hops(round);
        }

        // Forward to eager peers (except sender) via unicast
        let eager_peers = self.inner.peers.random_eager_except(&from, usize::MAX);
        let forward_count = eager_peers.len();
        let mut dropped = 0;

        for peer in eager_peers {
            let msg = PlumtreeMessage::Gossip {
                id: msg_id,
                // `round` is attacker-controlled from the inbound frame;
                // saturate rather than overflow on a crafted u32::MAX.
                round: round.saturating_add(1),
                payload: payload.clone(),
            };
            // Never blocks: a full queue drops the message (backpressure)
            if !self
                .inner
                .enqueue_message(OutgoingMessage::unicast(peer.clone(), msg))
            {
                self.announce_dropped_push(peer, msg_id, round.saturating_add(1));
                dropped += 1;
            }
        }

        // Queue IHave for lazy peers (except sender)
        // Announce to lazy peers. A full queue means we are dropping the
        // reliability backstop, so surface it rather than discarding silently.
        if !self
            .inner
            .scheduler
            .queue()
            .push(msg_id, round.saturating_add(1))
        {
            warn!(
                message_id = %msg_id,
                "IHave queue full or closed; dropping lazy-push announcement"
            );
            #[cfg(feature = "metrics")]
            crate::metrics::record_ihave_queue_overflow(1);
        }

        if dropped > 0 {
            debug!(
                message_id = %msg_id,
                dropped,
                total = forward_count,
                "backpressure: some gossip forwards dropped"
            );
        }

        trace!(
            message_id = %msg_id,
            forward_count,
            sent = forward_count - dropped,
            "forwarded gossip to eager peers"
        );

        // Record gossip forwarding metrics
        #[cfg(feature = "metrics")]
        {
            let sent_count = forward_count - dropped;
            for _ in 0..sent_count {
                crate::metrics::record_gossip_sent();
            }
        }

        Ok(())
    }

    /// Tell an eager peer about a message whose payload was dropped by a full queue.
    ///
    /// The periodic IHaves go to lazy peers only, so without this the peer may
    /// never hear of the message. IHaves are small and have a queue of their own.
    fn announce_dropped_push(&self, peer: I, message_id: MessageId, round: u32) {
        let ihave = PlumtreeMessage::IHave {
            message_ids: smallvec::smallvec![message_id],
            round,
        };
        if !self
            .inner
            .enqueue_message(OutgoingMessage::unicast(peer, ihave))
        {
            debug!(%message_id, "could not announce a dropped eager push either");
        }
    }

    /// Cancel the missed-message timer once a message has arrived.
    fn cancel_graft_timer(&self, msg_id: &MessageId) {
        // Returns true if a graft was actually sent and satisfied
        // Note: graft_timer.message_received() internally records metrics (graft_success, latency)
        if self.inner.graft_timer.message_received(msg_id) {
            // Record graft success for adaptive batcher to adjust batch sizes
            self.inner.adaptive_batcher.record_graft_received();
            self.inner.successful_grafts.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Handle an IHave message (lazy push announcement).
    async fn handle_ihave(
        &self,
        from: I,
        message_ids: SmallVec<[MessageId; 8]>,
        round: u32,
    ) -> Result<()> {
        let count = message_ids.len();
        trace!(count, round, "received IHave batch");

        let mut missing_count = 0;
        for msg_id in message_ids {
            // Check if we already have this message (only locks one shard)
            let have_message = self.inner.seen.contains(&msg_id).await;

            if !have_message {
                missing_count += 1;
                trace!(message_id = %msg_id, "missing message, arming Graft timer");

                // Arm the missed-message timer and stop there. Per the Plumtree
                // paper, a Graft is sent only once this timer *expires* — i.e.
                // the eager path failed to deliver the message in time.
                //
                // Grafting immediately on every IHave turns lazy push into
                // eager pull: IHave batches from several lazy peers routinely
                // beat the eager-path gossip (a 100ms IHave interval against
                // per-hop latency), so the node would graft all of them, pull a
                // full payload copy from each, then prune to undo it — constant
                // eager-set churn and duplicate traffic. Waiting lets the
                // in-flight gossip arrive and cancel the timer
                // (`message_received`) in the common case, so a Graft is sent
                // only when it is genuinely needed.
                //
                // Repeated IHaves for the same message do not stack up grafts:
                // for a message ID already pending,
                // `expect_message_with_alternatives` only notes that this peer
                // has it too, so that a retry can ask it.
                //
                // Promotion to eager is likewise deferred to the point the
                // graft actually fires, so a peer is only added to the eager set
                // when it is about to serve as a real repair path.
                let alternatives: Vec<I> = self.inner.peers.random_eager_except(&from, 2);

                self.inner.graft_timer.expect_message_with_alternatives(
                    msg_id,
                    from.clone(),
                    alternatives,
                    round,
                );

                // Note: We do NOT demote any existing parent here. This avoids a race condition
                // where we might demote a peer that is about to (or just did) deliver the message.
                //
                // Example race without this fix:
                // 1. IHave(msg) arrives from C, we check seen -> not seen
                // 2. Meanwhile Gossip(msg) from B arrives and sets message_parents[msg] = B
                // 3. We demote B even though B just delivered successfully!
                //
                // Instead, tree optimization happens naturally via handle_gossip:
                // - If we receive duplicate Gossip, we send Prune to the redundant sender
                // - This is the correct place to demote, as it's based on actual delivery
            }
        }

        if missing_count > 0 {
            debug!(
                total = count,
                missing = missing_count,
                "IHave processing complete"
            );
        }

        Ok(())
    }

    /// Handle a Graft message (request to establish eager link).
    async fn handle_graft(&self, from: I, msg_id: MessageId, round: u32) -> Result<()> {
        trace!(message_id = %msg_id, round, "received Graft request");

        // Rate limit Graft requests per peer
        if !self.inner.graft_rate_limiter.check(&from) {
            warn!(message_id = %msg_id, "rate limiting Graft request");
            return Ok(());
        }

        // Promote requester to eager (may be rejected if at max_eager_peers limit)
        if self.inner.peers.promote_to_eager(&from) {
            debug!("promoted peer to eager after Graft request");
            self.inner.delegate.on_eager_promotion(&from);

            #[cfg(feature = "metrics")]
            {
                crate::metrics::record_peer_promotion();
                self.inner.peers.publish_gauges();
            }
        } else if !self.inner.peers.is_eager(&from) {
            // Promotion was rejected (likely due to max_eager_peers limit)
            debug!("could not promote peer to eager (at capacity or unknown peer)");
        }

        // Send the requested message unicast to the requester
        if let Some(payload) = self.inner.cache.get(&msg_id) {
            debug!(
                message_id = %msg_id,
                payload_size = payload.len(),
                "responding to Graft with cached message"
            );
            let msg = PlumtreeMessage::Gossip {
                id: msg_id,
                round,
                payload: (*payload).clone(),
            };
            self.inner
                .enqueue_message(OutgoingMessage::unicast(from, msg));
        } else {
            debug!(message_id = %msg_id, "Graft request for unknown message");
        }

        Ok(())
    }

    /// Handle a Prune message (demote to lazy).
    async fn handle_prune(&self, from: I) -> Result<()> {
        trace!("received Prune request");
        if self.inner.peers.demote_to_lazy(&from) {
            debug!("demoted peer to lazy after Prune");
            self.inner.delegate.on_lazy_demotion(&from);

            #[cfg(feature = "metrics")]
            {
                crate::metrics::record_peer_demotion();
                self.inner.peers.publish_gauges();
            }
        } else if self.inner.peers.is_ring_neighbor(&from) {
            // Prune is deliberately *not* honored for a protected ring
            // neighbor: the hash-ring topology guarantees these edges for
            // connectivity, and dropping one on request would open a partition
            // risk that the ring exists to prevent. The peer will keep
            // receiving Gossip from us and may keep pruning, so log it rather
            // than let the disagreement stay invisible.
            debug!(
                peer = ?from,
                "ignoring Prune from a protected ring neighbor; ring edges are \
                 kept for connectivity"
            );
            #[cfg(feature = "metrics")]
            crate::metrics::record_prune_ignored();
        }
        Ok(())
    }

    /// Run the IHave scheduler background task.
    ///
    /// This should be spawned as a background task.
    /// Uses a "linger" strategy: flushes immediately if batch is full,
    /// otherwise waits for the configured interval.
    ///
    /// Uses the AdaptiveBatcher for dynamic batch size adjustment based on:
    /// - Network latency (smaller batches for low-latency)
    /// - Graft success rate (reduce batches if many Grafts fail)
    /// - Message throughput (larger batches under high load)
    #[instrument(skip(self), name = "ihave_scheduler")]
    pub async fn run_ihave_scheduler(&self) {
        info!("IHave scheduler started with adaptive batching");
        let ihave_interval = self.inner.config.ihave_interval;
        let notifier = self.inner.scheduler.queue().notifier();
        let mut last_flush = std::time::Instant::now();
        let mut last_batch_size_update = std::time::Instant::now();
        let batch_size_update_interval = std::time::Duration::from_secs(5);

        loop {
            if self.inner.shutdown.load(Ordering::Acquire) {
                info!("IHave scheduler shutting down");
                break;
            }

            // Periodically update batch size from adaptive batcher
            if last_batch_size_update.elapsed() >= batch_size_update_interval {
                let recommended_size = self.inner.adaptive_batcher.recommended_batch_size();
                self.inner
                    .scheduler
                    .queue()
                    .set_flush_threshold(recommended_size);
                trace!(
                    batch_size = recommended_size,
                    "updated IHave batch size from adaptive batcher"
                );
                last_batch_size_update = std::time::Instant::now();
            }

            // Check if we should flush early (queue reached batch size)
            let should_flush = self.inner.scheduler.queue().should_flush();
            let interval_elapsed = last_flush.elapsed() >= ihave_interval;

            if should_flush || interval_elapsed {
                // Flush: either queue is full or interval elapsed
                self.flush_ihave_batch().await;
                last_flush = std::time::Instant::now();
            } else {
                // Wait for either: a new item notification, or the interval to elapse.
                // This replaces the previous 10ms polling loop with an event-driven
                // approach that wakes immediately when new items are pushed.
                let remaining = ihave_interval.saturating_sub(last_flush.elapsed());
                let listen = notifier.listen();
                // Shutdown wakes the listeners registered by then, so look again
                // now that this one is.
                if self.is_shutdown() {
                    continue;
                }
                let delay = Delay::new(remaining);
                futures::pin_mut!(listen, delay);
                futures::future::select(listen, delay).await;
            }
        }
    }

    /// Flush pending IHave messages to lazy peers.
    async fn flush_ihave_batch(&self) {
        // Get batch of IHaves to send
        let batch: SmallVec<[PendingIHave; 16]> = self.inner.scheduler.pop_batch();

        if batch.is_empty() {
            return;
        }

        // Collect message IDs
        let message_ids: SmallVec<[MessageId; 8]> = batch.iter().map(|p| p.message_id).collect();
        let round = batch.iter().map(|p| p.round).max().unwrap_or(0);

        // Get lazy peers to send to
        let lazy_peers = self
            .inner
            .peers
            .random_lazy_except(&self.inner.local_id, self.inner.config.lazy_fanout);

        let peer_count = lazy_peers.len();
        let batch_size = message_ids.len();

        trace!(
            batch_size,
            peer_count,
            round,
            "flushing IHave batch to lazy peers"
        );

        // Send IHave to each lazy peer with backpressure handling
        let mut ihave_dropped = 0;
        for peer in lazy_peers {
            let msg = PlumtreeMessage::IHave {
                message_ids: message_ids.clone(),
                round,
            };
            // Never blocks: a full queue drops the message (backpressure)
            if !self
                .inner
                .enqueue_message(OutgoingMessage::unicast(peer, msg))
            {
                ihave_dropped += 1;
            }
        }

        if ihave_dropped > 0 {
            debug!(
                batch_size,
                dropped = ihave_dropped,
                total = peer_count,
                "backpressure: some IHave messages dropped"
            );
        }

        // Record IHaves sent for adaptive batcher feedback
        let ihaves_sent = (peer_count - ihave_dropped) * batch_size;
        self.inner.adaptive_batcher.record_ihave_sent(ihaves_sent);

        // Record metrics
        #[cfg(feature = "metrics")]
        {
            crate::metrics::record_ihave_batch_size(batch_size);
            let sent_count = peer_count - ihave_dropped;
            for _ in 0..sent_count {
                crate::metrics::record_ihave_sent();
            }
        }
    }

    /// Run the Graft timer checker background task.
    ///
    /// This should be spawned as a background task.
    #[instrument(skip(self), name = "graft_timer")]
    pub async fn run_graft_timer(&self) {
        info!("Graft timer started");
        let check_interval = self.inner.config.graft_timeout / 2;

        loop {
            if self.inner.shutdown.load(Ordering::Acquire) {
                info!("Graft timer shutting down");
                break;
            }

            // Wait for interval
            self.sleep_until_shutdown(check_interval).await;
            if self.is_shutdown() {
                continue;
            }

            // Check for expired Graft timers and failures
            let (expired, failed) = self.inner.graft_timer.get_expired_with_failures();

            // Handle failed grafts (zombie peer detection)
            for failed_graft in &failed {
                warn!(
                    message_id = %failed_graft.message_id,
                    retries = failed_graft.total_retries,
                    peer = ?failed_graft.original_peer,
                    "Graft failed after max retries - penalizing peer"
                );
                // Record failure in peer scoring to penalize unresponsive peers
                self.inner
                    .peer_scoring
                    .record_failure(&failed_graft.original_peer);
                // Record failure for adaptive batcher to adjust batch sizes
                self.inner.adaptive_batcher.record_graft_timeout();
                self.inner
                    .delegate
                    .on_graft_failed(&failed_graft.message_id, &failed_graft.original_peer);
                self.inner.failed_grafts.fetch_add(1, Ordering::Relaxed);

                #[cfg(feature = "metrics")]
                crate::metrics::record_graft_failed();
            }

            for expired_graft in expired {
                // Send Graft to the peer determined by the timer (primary or alternative)
                debug!(
                    message_id = %expired_graft.message_id,
                    attempt = expired_graft.retry_count,
                    is_retry = expired_graft.retry_count > 0,
                    "sending Graft request"
                );

                // Graft - Critical priority for tree repair
                //
                // The queue has room for a limited number of Grafts, and more
                // messages than that can go missing at once. The rest wait for
                // their next turn.
                if !self.inner.enqueue_message(OutgoingMessage::unicast(
                    expired_graft.peer.clone(),
                    PlumtreeMessage::Graft {
                        message_id: expired_graft.message_id,
                        round: expired_graft.round,
                    },
                )) {
                    self.inner
                        .graft_timer
                        .graft_not_sent(&expired_graft.message_id);
                    continue;
                }

                // Record retry metric if this is a retry attempt
                #[cfg(feature = "metrics")]
                if expired_graft.retry_count > 0 {
                    crate::metrics::record_graft_retry();
                }

                // The eager path failed to deliver in time, so this peer now
                // becomes a real repair path: promote it to eager. Doing this
                // here rather than on IHave means only peers we actually graft
                // from enter the eager set.
                if self.inner.peers.promote_to_eager(&expired_graft.peer) {
                    debug!(peer = ?expired_graft.peer, "promoted peer to eager for Graft");
                    self.inner.delegate.on_eager_promotion(&expired_graft.peer);

                    #[cfg(feature = "metrics")]
                    {
                        crate::metrics::record_peer_promotion();
                        self.inner.peers.publish_gauges();
                    }
                }

                self.inner
                    .delegate
                    .on_graft_sent(&expired_graft.peer, &expired_graft.message_id);

                #[cfg(feature = "metrics")]
                crate::metrics::record_graft_sent();
            }
        }
    }

    /// Run the seen map cleanup background task.
    ///
    /// This removes old entries from the deduplication map to prevent
    /// unbounded memory growth. Entries older than message_cache_ttl are removed.
    ///
    /// Uses the CleanupTuner for dynamic cleanup intervals based on:
    /// - Cache utilization (more aggressive when near capacity)
    /// - Message rate (more conservative under high load)
    /// - Cleanup duration (adjusts batch size for responsiveness)
    ///
    /// This should be spawned as a background task.
    #[instrument(skip(self), name = "seen_cleanup")]
    pub async fn run_seen_cleanup(&self) {
        info!("seen map cleanup started with dynamic tuning");
        let ttl = self.inner.config.message_cache_ttl;
        let tuner = &self.inner.cleanup_tuner;

        // Start with initial interval from tuner
        let mut interval = tuner.get_parameters(0.0, ttl).interval;
        let mut rate_window_reset = std::time::Instant::now();

        loop {
            if self.inner.shutdown.load(Ordering::Acquire) {
                info!("seen map cleanup shutting down");
                break;
            }

            // Wait for dynamically-tuned interval
            self.sleep_until_shutdown(interval).await;
            if self.is_shutdown() {
                continue;
            }

            // Get current utilization for tuning
            let utilization = self.seen_map_stats().map(|s| s.utilization).unwrap_or(0.0);

            // Get tuned parameters based on current state
            let params = tuner.get_parameters(utilization, ttl);

            trace!(
                interval_ms = params.interval.as_millis(),
                batch_size = params.batch_size,
                aggressive = params.aggressive,
                utilization = format!("{:.2}", params.utilization),
                message_rate = format!("{:.1}", params.message_rate),
                "cleanup tuner parameters"
            );

            // Use the tuned duration for the next interval
            interval = params.interval;

            // Clean up expired entries from seen map, one shard at a time
            let cleanup_start = std::time::Instant::now();
            let now = cleanup_start;
            let mut total_removed = 0;
            let shard_count = self.inner.seen.shard_count();

            for shard_idx in 0..shard_count {
                // Check for shutdown between shards
                if self.inner.shutdown.load(Ordering::Acquire) {
                    break;
                }

                // Clean up one shard (only locks that shard)
                let removed = self.inner.seen.cleanup_shard(shard_idx, now, ttl).await;
                total_removed += removed;

                // Brief yield to allow other tasks to make progress
                Delay::new(std::time::Duration::from_micros(1)).await;
            }

            // Record cleanup metrics for tuner feedback
            let cleanup_duration = cleanup_start.elapsed();
            tuner.record_cleanup(cleanup_duration, total_removed, &params);

            if total_removed > 0 {
                debug!(
                    removed = total_removed,
                    shards = shard_count,
                    duration_ms = cleanup_duration.as_millis(),
                    aggressive = params.aggressive,
                    "cleaned up expired entries from seen map"
                );
            }

            // Periodically reset the rate window for responsive tuning
            if rate_window_reset.elapsed() >= tuner.config().rate_window {
                tuner.reset_rate_window();
                rate_window_reset = std::time::Instant::now();
            }

            // Update seen map size metric after cleanup
            #[cfg(feature = "metrics")]
            if let Some(stats) = self.seen_map_stats() {
                crate::metrics::set_seen_map_size(stats.size);
            }
        }
    }

    /// Run the periodic topology maintenance loop.
    ///
    /// This background task periodically checks if the eager peer count has
    /// dropped below `eager_fanout` and promotes lazy peers to restore the
    /// spanning tree. This is critical for automatic recovery from node failures.
    ///
    /// The loop includes random jitter to prevent "thundering herd" effects
    /// when multiple nodes detect topology degradation simultaneously.
    ///
    /// This should be spawned as a background task.
    #[instrument(skip(self), name = "maintenance_loop")]
    pub async fn run_maintenance_loop(&self)
    where
        I: Clone + Eq + std::hash::Hash + std::fmt::Debug,
    {
        let interval = self.inner.config.maintenance_interval;
        let jitter = self.inner.config.maintenance_jitter;

        // Skip if maintenance is disabled
        if interval.is_zero() {
            info!("maintenance loop disabled (interval=0)");
            return;
        }

        info!(
            interval_ms = interval.as_millis(),
            jitter_ms = jitter.as_millis(),
            "topology maintenance loop started"
        );

        loop {
            if self.inner.shutdown.load(Ordering::Acquire) {
                info!("maintenance loop shutting down");
                break;
            }

            // Add random jitter to prevent thundering herd
            let jitter_duration = jitter.mul_f64(rand::random::<f64>());

            // Wait for interval + jitter
            self.sleep_until_shutdown(interval.saturating_add(jitter_duration))
                .await;

            // Check for shutdown after waking
            if self.inner.shutdown.load(Ordering::Acquire) {
                break;
            }

            // Check if repair is needed
            let target_eager = self.inner.config.eager_fanout;
            if self.inner.peers.needs_repair(target_eager) {
                // Use network-aware rebalancing with PeerScoring
                // This prefers peers with lower RTT and higher reliability for eager set
                let peer_scoring = &self.inner.peer_scoring;
                let scorer = |peer: &I| peer_scoring.normalized_score(peer, 0.5);

                // Try non-blocking rebalance first to avoid contention
                match self
                    .inner
                    .peers
                    .try_promote_with_scorer(target_eager, scorer)
                {
                    Some(promoted) if !promoted.is_empty() => {
                        let stats = self.inner.peers.stats();
                        info!(
                            promoted = promoted.len(),
                            eager_after = stats.eager_count,
                            lazy_count = stats.lazy_count,
                            target = target_eager,
                            "topology repair: promoted lazy peers to eager (network-aware)"
                        );

                        for peer in &promoted {
                            self.announce_promotion(peer);

                            #[cfg(feature = "metrics")]
                            crate::metrics::record_peer_promotion();
                        }
                    }
                    Some(_) => {}
                    // Lock was contended, will retry next cycle
                    None => trace!("maintenance: lock contended, will retry"),
                }
            }

            // Promotions free lazy slots and Prunes can overfill them
            self.inner.peers.refresh_lazy_from_reserve();

            // Update metrics
            #[cfg(feature = "metrics")]
            {
                self.inner.peers.publish_gauges();
                let cache_stats = self.inner.cache.stats();
                crate::metrics::set_cache_size(cache_stats.entries);
                crate::metrics::set_ihave_queue_size(self.inner.scheduler.queue().len());
                crate::metrics::set_pending_grafts(self.inner.graft_timer.pending_count());
            }
        }
    }

    /// Run anti-entropy sync background task at the core Plumtree layer.
    ///
    /// The full sync protocol (storage integration, message exchange over
    /// transport) lives in [`PlumtreeDiscovery::run_anti_entropy_sync`]. This
    /// method exists only so the bare Plumtree runner has a uniform task
    /// surface — it is a no-op and exits immediately. If sync is configured,
    /// callers should spawn the `PlumtreeDiscovery` variant instead; this one
    /// will not perform any synchronization.
    ///
    /// This is `pub(crate)` because the bare-layer path is internal to the
    /// runner. Application code should reach sync via `PlumtreeDiscovery`.
    #[instrument(skip(self), name = "anti_entropy_sync")]
    pub(crate) async fn run_anti_entropy_sync(&self) {
        let Some(ref sync_config) = self.inner.config.sync else {
            return;
        };

        if !sync_config.enabled {
            return;
        }

        warn!(
            "Anti-entropy sync configured but the core Plumtree layer does not \
             implement the sync protocol. Spawn PlumtreeDiscovery::run_anti_entropy_sync \
             with a transport instead. This task is exiting without doing work."
        );
    }

    /// Shutdown the Plumtree instance.
    pub fn shutdown(&self) {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.scheduler.shutdown();
        self.inner.outgoing_notify.close();
        self.inner.incoming_tx.close();
        // Wake any loop sleeping on an interval so it observes the flag now
        // rather than after its next tick.
        self.inner.shutdown_notify.notify(usize::MAX);
    }

    /// Wait until shutdown is requested, or until `duration` elapses.
    ///
    /// Background loops use this instead of a bare sleep so that shutdown is
    /// observed promptly regardless of how long their interval is.
    pub(crate) async fn sleep_until_shutdown(&self, duration: std::time::Duration) {
        if self.is_shutdown() {
            return;
        }
        let listener = self.inner.shutdown_notify.listen();
        // Re-check after registering so a signal racing the check above is not
        // missed.
        if self.is_shutdown() {
            return;
        }
        futures::future::select(
            listener,
            std::pin::pin!(futures_timer::Delay::new(duration)),
        )
        .await;
    }

    /// Check if shutdown has been requested.
    pub fn is_shutdown(&self) -> bool {
        self.inner.shutdown.load(Ordering::Acquire)
    }

    /// Report a local eager promotion to the delegate and to the peer itself.
    fn announce_promotion(&self, peer: &I) {
        self.inner.delegate.on_eager_promotion(peer);
        if !self.inner.enqueue_message(eager_edge_notice(peer.clone())) {
            debug!(peer = ?peer, "could not notify peer of eager promotion");
        }
    }

    /// Report role changes to the delegate and to the peers themselves.
    ///
    /// A tree edge is only useful if both ends agree on it: silently promoting a
    /// peer locally leaves a one-way edge where we forward Gossip that the peer
    /// does not reciprocate, and silently demoting one leaves the peer still
    /// forwarding to us as an eager child. Graft/Prune are exactly the messages
    /// that carry this.
    fn announce_role_changes(&self, changes: &RebalanceResult<I>) {
        for peer in &changes.promoted {
            self.announce_promotion(peer);
            #[cfg(feature = "metrics")]
            crate::metrics::record_peer_promotion();
        }

        for peer in &changes.demoted {
            self.inner.delegate.on_lazy_demotion(peer);
            if !self.inner.enqueue_message(OutgoingMessage::unicast(
                peer.clone(),
                PlumtreeMessage::Prune,
            )) {
                debug!(peer = ?peer, "could not notify peer of lazy demotion");
            } else {
                self.inner.delegate.on_prune_sent(peer);
            }
            #[cfg(feature = "metrics")]
            crate::metrics::record_peer_demotion();
        }

        #[cfg(feature = "metrics")]
        self.inner.peers.publish_gauges();
    }

    /// Rebalance peers to match target fanout using network-aware scoring.
    ///
    /// Uses hybrid scoring that combines:
    /// - Topology proximity (hash ring distance)
    /// - Network performance (RTT and reliability from PeerScoring)
    ///
    /// Ring neighbors are protected and will not be demoted.
    pub fn rebalance_peers(&self) {
        let peer_scoring = &self.inner.peer_scoring;
        let result = self
            .inner
            .peers
            .rebalance_with_scorer(self.inner.config.eager_fanout, |peer| {
                peer_scoring.normalized_score(peer, 0.5)
            });

        self.announce_role_changes(&result);
    }

    /// Get access to the peer state for testing/debugging.
    pub fn peers(&self) -> &SharedPeerState<I> {
        &self.inner.peers
    }
}

impl<I, D> Clone for Plumtree<I, D> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

/// Handle for interacting with Plumtree from the network layer.
///
/// Provides channels for sending and receiving messages.
pub struct PlumtreeHandle<I> {
    /// Priority queue for outgoing messages.
    outgoing_queue: Arc<Mutex<PriorityQueue<OutgoingMessage<I>>>>,
    /// Notification receiver - signaled when messages are available.
    outgoing_notify_rx: Receiver<()>,
    /// Channel for receiving incoming messages (for internal processing).
    incoming_rx: Receiver<IncomingMessage<I>>,
    /// Channel for submitting incoming messages.
    incoming_tx: Sender<IncomingMessage<I>>,
}

impl<I> PlumtreeHandle<I> {
    /// Get the next outgoing message to send.
    ///
    /// Messages are returned in priority order:
    /// - Critical (Graft) - tree repair
    /// - High (Gossip) - payload delivery
    /// - Normal (IHave/Sync) - announcements
    /// - Low (Prune) - optimization
    pub async fn next_outgoing(&self) -> Option<OutgoingMessage<I>> {
        loop {
            // Try to get a message from the queue
            {
                let mut queue = self.outgoing_queue.lock();
                #[allow(unused_variables)]
                if let Some((msg, priority)) = queue.pop() {
                    #[cfg(feature = "metrics")]
                    crate::metrics::record_priority_dequeue(priority);
                    return Some(msg);
                }
            }
            // Wait for notification that a message is available
            if self.outgoing_notify_rx.recv().await.is_err() {
                return None; // Channel closed
            }
        }
    }

    /// Try to get the next outgoing message without blocking.
    ///
    /// Returns `Some(message)` if a message is available, `None` otherwise.
    /// This is useful for non-blocking polling in tests and simulations.
    pub fn try_next_outgoing(&self) -> Option<OutgoingMessage<I>> {
        #[allow(unused_variables)]
        self.outgoing_queue.lock().pop().map(|(msg, priority)| {
            #[cfg(feature = "metrics")]
            crate::metrics::record_priority_dequeue(priority);
            msg
        })
    }

    /// Get a batch of outgoing messages using weighted fair scheduling.
    ///
    /// Returns up to `max_count` messages, respecting priority weights.
    /// Higher priority messages get more slots per batch.
    pub async fn next_outgoing_batch(&self, max_count: usize) -> Vec<OutgoingMessage<I>> {
        let mut queue = self.outgoing_queue.lock();
        #[allow(unused_variables)]
        queue
            .pop_batch(max_count)
            .into_iter()
            .map(|(msg, priority)| {
                #[cfg(feature = "metrics")]
                crate::metrics::record_priority_dequeue(priority);
                msg
            })
            .collect()
    }

    /// Submit an incoming message for processing.
    pub async fn submit_incoming(&self, from: I, message: PlumtreeMessage) -> Result<()> {
        self.incoming_tx
            .send(IncomingMessage { from, message })
            .await
            .map_err(|e| Error::Channel(e.to_string()))
    }

    /// Get the current queue statistics.
    pub async fn queue_stats(&self) -> crate::priority::PriorityQueueStatsSnapshot {
        let queue = self.outgoing_queue.lock();
        queue.stats().snapshot()
    }

    /// Get a stream of incoming messages for processing.
    ///
    /// Use this to receive messages that were submitted via `submit_incoming`.
    /// This is useful for custom message processing pipelines.
    pub fn incoming_stream(&self) -> impl futures::Stream<Item = IncomingMessage<I>> + '_ {
        self.incoming_rx.clone()
    }

    /// Get the next incoming message for processing.
    ///
    /// Use this to receive messages that were submitted via `submit_incoming`.
    pub async fn next_incoming(&self) -> Option<IncomingMessage<I>> {
        self.incoming_rx.recv().await.ok()
    }

    /// Check if the handle is closed.
    pub fn is_closed(&self) -> bool {
        self.outgoing_notify_rx.is_closed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct TestNodeId(u64);

    struct TestDelegate {
        delivered: parking_lot::Mutex<Vec<(MessageId, Bytes)>>,
    }

    impl TestDelegate {
        fn new() -> Self {
            Self {
                delivered: parking_lot::Mutex::new(Vec::new()),
            }
        }

        fn delivered_count(&self) -> usize {
            self.delivered.lock().len()
        }
    }

    impl PlumtreeDelegate<TestNodeId> for TestDelegate {
        fn on_deliver(&self, message_id: MessageId, payload: Bytes) {
            self.delivered.lock().push((message_id, payload));
        }
    }

    #[tokio::test]
    async fn test_broadcast() {
        let delegate = Arc::new(TestDelegate::new());
        let (plumtree, _handle) =
            Plumtree::new(TestNodeId(1), PlumtreeConfig::default(), delegate.clone());

        // Add some peers
        plumtree.add_peer(TestNodeId(2));
        plumtree.add_peer(TestNodeId(3));
        plumtree.add_peer(TestNodeId(4));

        // Broadcast a message
        let msg_id = plumtree
            .broadcast(Bytes::from_static(b"hello"))
            .await
            .unwrap();

        // Message should be in cache
        assert!(plumtree.inner.cache.contains(&msg_id));
    }

    #[tokio::test]
    async fn test_handle_gossip() {
        let delegate = Arc::new(TestDelegate::new());
        let (plumtree, _handle) =
            Plumtree::new(TestNodeId(1), PlumtreeConfig::default(), delegate.clone());

        plumtree.add_peer(TestNodeId(2));

        let msg_id = MessageId::new();
        let payload = Bytes::from_static(b"test message");

        // Handle incoming gossip
        plumtree
            .handle_message(
                TestNodeId(2),
                PlumtreeMessage::Gossip {
                    id: msg_id,
                    round: 0,
                    payload: payload.clone(),
                },
            )
            .await
            .unwrap();

        // Message should be delivered
        assert_eq!(delegate.delivered_count(), 1);
    }

    /// Keeps the value of every gauge and ignores all other metrics.
    #[cfg(feature = "metrics")]
    #[derive(Default)]
    struct GaugeRecorder(Mutex<HashMap<String, Arc<AtomicU64>>>);

    #[cfg(feature = "metrics")]
    impl GaugeRecorder {
        fn value(&self, name: &str) -> f64 {
            let gauges = self.0.lock();
            gauges
                .get(name)
                .map_or(0.0, |bits| f64::from_bits(bits.load(Ordering::Relaxed)))
        }
    }

    #[cfg(feature = "metrics")]
    impl metrics::Recorder for GaugeRecorder {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn register_counter(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            metrics::Counter::noop()
        }
        fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            let mut gauges = self.0.lock();
            metrics::Gauge::from_arc(gauges.entry(key.name().to_string()).or_default().clone())
        }
        fn register_histogram(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    /// Peers whose role here changes when somebody else joins or leaves must hear
    /// about it, or the edge to them becomes one-way.
    #[test]
    fn test_joins_and_leaves_announce_role_changes() {
        let config = PlumtreeConfig::default()
            .with_eager_fanout(4)
            .with_hash_ring(true);
        let (plumtree, handle) = Plumtree::new(TestNodeId(0), config, NoopDelegate);
        let eager = || -> std::collections::BTreeSet<TestNodeId> {
            plumtree.peers().eager_peers().into_iter().collect()
        };
        let mut changed = 0;

        let joins = (1..=40).map(|id| (true, TestNodeId(id)));
        let leaves = (1..=35).map(|id| (false, TestNodeId(id)));
        for (join, peer) in joins.chain(leaves) {
            let before = eager();
            if join {
                plumtree.add_peer(peer.clone());
            } else {
                plumtree.remove_peer(&peer);
            }
            let after = eager();

            // The one that joins or leaves itself is not told anything.
            let mut expected: Vec<_> = after
                .difference(&before)
                .map(|p| (p.clone(), "graft"))
                .chain(before.difference(&after).map(|p| (p.clone(), "prune")))
                .filter(|(p, _)| *p != peer)
                .collect();
            let mut sent: Vec<_> = std::iter::from_fn(|| handle.try_next_outgoing())
                .map(|out| match out.message {
                    PlumtreeMessage::Graft { message_id, .. } => {
                        assert_eq!(message_id, GRAFT_TOPOLOGY_ONLY);
                        (out.target.unwrap(), "graft")
                    }
                    PlumtreeMessage::Prune => (out.target.unwrap(), "prune"),
                    other => panic!("unexpected message {other:?}"),
                })
                .collect();
            expected.sort();
            sent.sort();
            assert_eq!(sent, expected, "join={join} peer={peer:?}");
            changed += sent.len();
        }
        assert!(changed > 0, "the test must cause some role changes");
    }

    /// Changes on several threads at once must not make the gauges drift.
    #[cfg(feature = "metrics")]
    #[test]
    fn test_peer_gauges_survive_concurrent_changes() {
        let recorder = GaugeRecorder::default();
        let (plumtree, _handle) =
            Plumtree::new(TestNodeId(0), PlumtreeConfig::default(), NoopDelegate);

        std::thread::scope(|scope| {
            for thread in 0..4u64 {
                let (plumtree, recorder) = (&plumtree, &recorder);
                scope.spawn(move || {
                    metrics::with_local_recorder(recorder, || {
                        for i in 0..2000 {
                            let peer = TestNodeId(1 + thread * 10 + i % 10);
                            plumtree.add_peer(peer.clone());
                            // Every thread leaves some of its peers behind.
                            if i % 10 != 0 {
                                plumtree.remove_peer(&peer);
                            }
                        }
                    });
                });
            }
        });

        let stats = plumtree.peer_stats();
        assert_eq!(stats.total(), 4);
        assert_eq!(
            (
                recorder.value("plumtree_eager_peers"),
                recorder.value("plumtree_lazy_peers"),
                recorder.value("plumtree_peer_count"),
                recorder.value("plumtree_peers_healthy"),
            ),
            (
                stats.eager_count as f64,
                stats.lazy_count as f64,
                stats.total() as f64,
                stats.total() as f64,
            )
        );
    }

    /// The peer gauges follow the actual counts, also when a Graft goes to a peer
    /// in reserve and when `rebalance_peers` moves peers around.
    #[cfg(feature = "metrics")]
    #[test]
    fn test_peer_gauges_match_the_peer_state() {
        let recorder = GaugeRecorder::default();

        metrics::with_local_recorder(&recorder, || {
            let config = PlumtreeConfig::default()
                .with_eager_fanout(3)
                .with_max_lazy_peers(2)
                .with_max_peers(7)
                .with_graft_timeout(std::time::Duration::from_millis(10));
            let (plumtree, _handle) = Plumtree::new(TestNodeId(1), config, NoopDelegate);
            for peer in 2..=8 {
                plumtree.add_peer_lazy(TestNodeId(peer));
            }
            let check = |step: &str| {
                let stats = plumtree.peer_stats();
                assert_eq!(
                    (
                        recorder.value("plumtree_eager_peers"),
                        recorder.value("plumtree_lazy_peers"),
                        recorder.value("plumtree_peer_count"),
                    ),
                    (
                        stats.eager_count as f64,
                        stats.lazy_count as f64,
                        stats.total() as f64,
                    ),
                    "after {step}"
                );
            };

            // A peer in reserve announces a message that never arrives.
            let reserve = (2..=8)
                .map(TestNodeId)
                .find(|peer| !plumtree.peers().is_lazy(peer))
                .unwrap();
            futures::executor::block_on(async {
                let ihave = PlumtreeMessage::IHave {
                    message_ids: smallvec::smallvec![MessageId::new()],
                    round: 0,
                };
                plumtree.handle_message(reserve, ihave).await.unwrap();
                let stop = async {
                    while plumtree.peer_stats().eager_count == 0 {
                        Delay::new(std::time::Duration::from_millis(1)).await;
                    }
                    plumtree.shutdown();
                };
                futures::future::join(plumtree.run_graft_timer(), stop).await;
            });
            check("a Graft to a peer in reserve");

            plumtree.rebalance_peers();
            assert_eq!(plumtree.peer_stats().eager_count, 3);
            check("a rebalance");

            // The lazy set is empty, so a peer in reserve gives way.
            assert_eq!(plumtree.peer_stats().lazy_count, 0);
            plumtree.add_peer_lazy(TestNodeId(9));
            assert!(plumtree.peers().is_lazy(&TestNodeId(9)));
            check("replacing a peer in reserve");
        });
    }

    #[tokio::test]
    async fn test_duplicate_detection() {
        let delegate = Arc::new(TestDelegate::new());
        let (plumtree, _handle) =
            Plumtree::new(TestNodeId(1), PlumtreeConfig::default(), delegate.clone());

        plumtree.add_peer(TestNodeId(2));

        let msg_id = MessageId::new();
        let payload = Bytes::from_static(b"test message");

        // Handle same message twice
        for _ in 0..2 {
            plumtree
                .handle_message(
                    TestNodeId(2),
                    PlumtreeMessage::Gossip {
                        id: msg_id,
                        round: 0,
                        payload: payload.clone(),
                    },
                )
                .await
                .unwrap();
        }

        // Should only be delivered once
        assert_eq!(delegate.delivered_count(), 1);
    }

    #[tokio::test]
    async fn test_peer_promotion() {
        let delegate = Arc::new(TestDelegate::new());
        let (plumtree, _handle) =
            Plumtree::new(TestNodeId(1), PlumtreeConfig::default(), delegate.clone());

        // Use add_peer_lazy to test promotion from lazy to eager
        plumtree.add_peer_lazy(TestNodeId(2));

        // Peer starts as lazy
        assert!(plumtree.inner.peers.is_lazy(&TestNodeId(2)));

        // Send IHave for an unknown message. This arms the missed-message
        // timer but must NOT promote or Graft yet: the in-flight eager gossip
        // usually arrives first, and promoting on every IHave degenerates lazy
        // push into eager pull.
        let msg_id = MessageId::new();
        plumtree
            .handle_message(
                TestNodeId(2),
                PlumtreeMessage::IHave {
                    message_ids: smallvec::smallvec![msg_id],
                    round: 0,
                },
            )
            .await
            .unwrap();

        // Still lazy, with a Graft pending on the timer.
        assert!(
            plumtree.inner.peers.is_lazy(&TestNodeId(2)),
            "IHave alone must not promote the sender"
        );
        assert_eq!(
            plumtree.inner.graft_timer.pending_count(),
            1,
            "missed-message timer should be armed"
        );

        // Promotion happens when the timer expires and the Graft is actually
        // sent, since only then does the peer become a real repair path.
        let expired = loop {
            let expired = plumtree.inner.graft_timer.get_expired();
            if !expired.is_empty() {
                break expired;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        };
        assert_eq!(expired[0].peer, TestNodeId(2));

        assert!(plumtree.inner.peers.promote_to_eager(&TestNodeId(2)));
        assert!(plumtree.inner.peers.is_eager(&TestNodeId(2)));
    }

    #[tokio::test]
    async fn test_message_too_large() {
        let delegate = Arc::new(TestDelegate::new());
        let config = PlumtreeConfig::default().with_max_message_size(10);
        let (plumtree, _handle) = Plumtree::new(TestNodeId(1), config, delegate);

        let result = plumtree
            .broadcast(Bytes::from_static(b"this is too large"))
            .await;

        assert!(matches!(result, Err(Error::MessageTooLarge { .. })));
    }

    /// Delegate that tracks on_graft_failed calls for testing.
    struct GraftFailedTrackingDelegate {
        delivered: parking_lot::Mutex<Vec<(MessageId, Bytes)>>,
        graft_failed: parking_lot::Mutex<Vec<(MessageId, TestNodeId)>>,
    }

    impl GraftFailedTrackingDelegate {
        fn new() -> Self {
            Self {
                delivered: parking_lot::Mutex::new(Vec::new()),
                graft_failed: parking_lot::Mutex::new(Vec::new()),
            }
        }

        fn graft_failed_count(&self) -> usize {
            self.graft_failed.lock().len()
        }

        fn graft_failed_entries(&self) -> Vec<(MessageId, TestNodeId)> {
            self.graft_failed.lock().clone()
        }
    }

    impl PlumtreeDelegate<TestNodeId> for GraftFailedTrackingDelegate {
        fn on_deliver(&self, message_id: MessageId, payload: Bytes) {
            self.delivered.lock().push((message_id, payload));
        }

        fn on_graft_failed(&self, message_id: &MessageId, peer: &TestNodeId) {
            self.graft_failed.lock().push((*message_id, peer.clone()));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_on_graft_failed_after_max_retries() {
        // Use very short graft timeout and low max retries for fast test
        let config = PlumtreeConfig::default()
            .with_graft_timeout(std::time::Duration::from_millis(20))
            .with_graft_max_retries(2);
        let delegate = Arc::new(GraftFailedTrackingDelegate::new());
        let (plumtree, _handle) = Plumtree::new(TestNodeId(1), config, delegate.clone());

        // Add a lazy peer that will send IHave
        plumtree.add_peer_lazy(TestNodeId(2));

        // Simulate receiving an IHave for a message we don't have.
        // This triggers a Graft request and starts the graft timer.
        let unknown_msg_id = MessageId::new();
        plumtree
            .handle_message(
                TestNodeId(2),
                PlumtreeMessage::IHave {
                    message_ids: smallvec::smallvec![unknown_msg_id],
                    round: 0,
                },
            )
            .await
            .unwrap();

        // Spawn the graft timer background task
        let pt = plumtree.clone();
        let graft_task = tokio::spawn(async move {
            pt.run_graft_timer().await;
        });

        // Wait for the graft retries to exhaust without delivering the message.
        // With graft_timeout=20ms, max_retries=2, and backoff:
        //   retry_count starts at 1 (initial graft already sent)
        //   The graft timer check_interval = graft_timeout / 2 = 10ms
        //   retry 1 fires after ~20ms (base timeout)
        //   retry_count becomes 2
        //   retry 2 fires after ~40ms (2x backoff)
        //   retry_count becomes 3 which exceeds max_retries=2 -> on_graft_failed
        // Use async polling to avoid blocking the runtime.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if delegate.graft_failed_count() > 0 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("on_graft_failed should be called after max retries exhausted");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        // Verify the callback was called with correct parameters
        let entries = delegate.graft_failed_entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, unknown_msg_id);
        assert_eq!(entries[0].1, TestNodeId(2));

        // Shut down
        plumtree.shutdown();
        let _ = graft_task.await;
    }
}
