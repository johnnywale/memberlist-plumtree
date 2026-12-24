//! Background scheduler for IHave announcements.
//!
//! Batches IHave messages and sends them periodically to lazy peers,
//! using a lock-free queue for efficient producer/consumer pattern.

use crossbeam_queue::SegQueue;
use event_listener::Event;
use smallvec::SmallVec;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use crate::message::MessageId;

/// Pending IHave entry in the queue.
#[derive(Debug, Clone)]
pub struct PendingIHave {
    /// Message ID to announce.
    pub message_id: MessageId,
    /// Round number for this announcement.
    pub round: u32,
}

/// Lock-free queue for pending IHave announcements.
///
/// Uses crossbeam's SegQueue for efficient concurrent access
/// without lock contention in the hot path. An [`Event`] is used
/// to wake the scheduler when new items are pushed, replacing the
/// previous 10ms polling loop with an event-driven approach.
#[derive(Debug)]
pub struct IHaveQueue {
    /// Lock-free queue of pending announcements.
    queue: SegQueue<PendingIHave>,
    /// Approximate length (may be slightly stale).
    len: AtomicUsize,
    /// Maximum queue size before dropping.
    max_size: usize,
    /// Flag indicating if the queue is accepting new items.
    accepting: AtomicBool,
    /// Threshold for early flush notification.
    flush_threshold: AtomicUsize,
    /// Event to notify the scheduler when new items are pushed.
    notify: Event,
}

impl IHaveQueue {
    /// Create a new IHave queue with the specified maximum size.
    pub fn new(max_size: usize) -> Self {
        Self {
            queue: SegQueue::new(),
            len: AtomicUsize::new(0),
            max_size,
            accepting: AtomicBool::new(true),
            flush_threshold: AtomicUsize::new(16), // Default batch size
            notify: Event::new(),
        }
    }

    /// Create a new IHave queue with a specific flush threshold.
    pub fn with_flush_threshold(max_size: usize, flush_threshold: usize) -> Self {
        Self {
            queue: SegQueue::new(),
            len: AtomicUsize::new(0),
            max_size,
            accepting: AtomicBool::new(true),
            flush_threshold: AtomicUsize::new(flush_threshold),
            notify: Event::new(),
        }
    }

    /// Set the flush threshold (batch size).
    pub fn set_flush_threshold(&self, threshold: usize) {
        self.flush_threshold.store(threshold, Ordering::Relaxed);
    }

    /// Push a new IHave announcement to the queue.
    ///
    /// Returns `true` if the item was queued, `false` if the queue is full
    /// or not accepting new items.
    ///
    /// Note: The length check is approximate due to lock-free design. The queue
    /// may slightly exceed `max_size` under high concurrency, which is acceptable
    /// for IHave announcements.
    pub fn push(&self, message_id: MessageId, round: u32) -> bool {
        // Check if accepting
        if !self.accepting.load(Ordering::Acquire) {
            return false;
        }

        // Check approximate size
        let current_len = self.len.load(Ordering::Relaxed);
        if current_len >= self.max_size {
            return false;
        }

        // Push to queue
        self.queue.push(PendingIHave { message_id, round });
        self.len.fetch_add(1, Ordering::Relaxed);

        // Wake the scheduler so it can check for early flush
        self.notify.notify(1);

        true
    }

    /// Check if the queue has reached the flush threshold.
    ///
    /// This can be used to trigger early batch flush in high-throughput scenarios.
    pub fn should_flush(&self) -> bool {
        let current_len = self.len.load(Ordering::Relaxed);
        let threshold = self.flush_threshold.load(Ordering::Relaxed);
        current_len >= threshold
    }

    /// Get the current flush threshold.
    pub fn flush_threshold(&self) -> usize {
        self.flush_threshold.load(Ordering::Relaxed)
    }

    /// Get a reference to the notification event.
    ///
    /// The scheduler can listen on this event to be woken when new items
    /// are pushed, avoiding the need for polling.
    pub fn notifier(&self) -> &Event {
        &self.notify
    }

    /// Pop a batch of IHave announcements from the queue.
    ///
    /// Returns up to `max_batch` items.
    pub fn pop_batch(&self, max_batch: usize) -> SmallVec<[PendingIHave; 16]> {
        let mut batch = SmallVec::new();

        for _ in 0..max_batch {
            if let Some(item) = self.queue.pop() {
                self.len.fetch_sub(1, Ordering::Relaxed);
                batch.push(item);
            } else {
                break;
            }
        }

        batch
    }

    /// Get the approximate length of the queue.
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Relaxed)
    }

    /// Check if the queue is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Stop accepting new items, and wake whoever waits for them.
    pub fn stop(&self) {
        self.accepting.store(false, Ordering::Release);
        self.notify.notify(usize::MAX);
    }

    /// Resume accepting new items.
    pub fn resume(&self) {
        self.accepting.store(true, Ordering::Release);
    }

    /// Clear all pending items from the queue.
    pub fn clear(&self) {
        while self.queue.pop().is_some() {
            self.len.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Default for IHaveQueue {
    fn default() -> Self {
        Self::new(10000)
    }
}

/// Scheduler for managing IHave announcement timing.
///
/// Tracks pending Graft timeouts and manages the IHave send interval.
#[derive(Debug)]
pub struct IHaveScheduler {
    /// Queue of pending IHave announcements.
    queue: Arc<IHaveQueue>,
    /// Interval between IHave batches.
    interval: Duration,
    /// Maximum batch size.
    batch_size: usize,
    /// Shutdown flag.
    shutdown: AtomicBool,
}

impl IHaveScheduler {
    /// Create a new IHave scheduler.
    pub fn new(interval: Duration, batch_size: usize, max_queue_size: usize) -> Self {
        Self {
            queue: Arc::new(IHaveQueue::with_flush_threshold(max_queue_size, batch_size)),
            interval,
            batch_size,
            shutdown: AtomicBool::new(false),
        }
    }

    /// Get a reference to the IHave queue.
    pub fn queue(&self) -> &Arc<IHaveQueue> {
        &self.queue
    }

    /// Get the configured interval.
    pub fn interval(&self) -> Duration {
        self.interval
    }

    /// Get the configured batch size.
    pub fn batch_size(&self) -> usize {
        self.batch_size
    }

    /// Check if shutdown has been requested.
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    /// Request shutdown.
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.queue.stop();
    }

    /// Pop a batch for sending.
    pub fn pop_batch(&self) -> SmallVec<[PendingIHave; 16]> {
        self.queue.pop_batch(self.batch_size)
    }
}

/// Tracks pending Graft requests with timeouts and exponential backoff.
///
/// When an IHave is received, we wait for the actual message.
/// If not received within timeout, we send a Graft with exponential backoff.
///
/// # Performance
///
/// Uses a dual-index structure for efficient operations:
/// - `HashMap<MessageId, GraftEntry>` for O(1) lookup by message ID (cancel on receive)
/// - `BTreeMap<Instant, HashSet<MessageId>>` for O(K) expired entry retrieval (K = expired count)
///
/// This avoids the O(N) full scan on every timer tick, which is critical under high load
/// when thousands of messages may be pending Graft.
///
/// # Type Parameters
///
/// - `I`: Peer identifier type (must be Clone + Send + Sync)
#[derive(Debug)]
pub struct GraftTimer<I> {
    /// Inner state protected by mutex.
    inner: parking_lot::Mutex<GraftTimerInner<I>>,
    /// Base timeout for expecting message after IHave.
    base_timeout: Duration,
    /// Maximum timeout after backoff.
    max_timeout: Duration,
    /// Maximum retry attempts before giving up.
    max_retries: u32,
}

/// Inner state of GraftTimer (held under lock).
#[derive(Debug)]
struct GraftTimerInner<I> {
    /// Pending message IDs waiting for content (fast lookup by ID).
    entries: std::collections::HashMap<MessageId, GraftEntry<I>>,
    /// Time-sorted index for efficient expired entry retrieval.
    /// Maps timeout instant -> set of message IDs expiring at that time.
    timeouts: std::collections::BTreeMap<std::time::Instant, std::collections::HashSet<MessageId>>,
}

impl<I> Default for GraftTimerInner<I> {
    fn default() -> Self {
        Self {
            entries: std::collections::HashMap::new(),
            timeouts: std::collections::BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
struct GraftEntry<I> {
    /// When this entry was created.
    /// Reserved for future use in timeout diagnostics.
    #[allow(dead_code)]
    created: std::time::Instant,
    /// When the next retry should occur.
    next_retry: std::time::Instant,
    /// Node that sent the IHave.
    from: I,
    /// Alternative peers to try.
    alternative_peers: Vec<I>,
    /// Round from the IHave.
    round: u32,
    /// Number of retry attempts made.
    retry_count: u32,
}

/// Result of checking for expired Graft timers.
#[derive(Debug, Clone)]
pub struct ExpiredGraft<I> {
    /// Message ID that needs to be requested.
    pub message_id: MessageId,
    /// Peer to request from.
    pub peer: I,
    /// Round number.
    pub round: u32,
    /// Which retry attempt this is (0 = first attempt).
    pub retry_count: u32,
}

/// Information about a failed Graft after max retries exhausted.
#[derive(Debug, Clone)]
pub struct FailedGraft<I> {
    /// Message ID that could not be retrieved.
    pub message_id: MessageId,
    /// Original peer that sent the IHave (potential zombie).
    pub original_peer: I,
    /// Total retry attempts made.
    pub total_retries: u32,
}

/// Peers to retry with, per message. Enough to outlast the retries of any
/// sensible configuration.
const MAX_ALTERNATIVE_PEERS: usize = 16;

impl<I: PartialEq> GraftEntry<I> {
    /// Note that `peer` announced this message as well, and ask it next.
    ///
    /// The initial alternatives are only guesses, while this peer is known to
    /// have the message.
    fn add_announcer(&mut self, peer: I) {
        if peer == self.from {
            return;
        }
        self.alternative_peers.retain(|p| *p != peer);
        if self.alternative_peers.len() >= MAX_ALTERNATIVE_PEERS {
            return;
        }
        // Where `get_expired_with_failures` looks for the next retry.
        let next = self.retry_count.saturating_sub(1) as usize % (self.alternative_peers.len() + 1);
        self.alternative_peers.insert(next, peer);
    }
}

impl<I: Clone + Send + Sync + 'static> GraftTimer<I> {
    /// Create a new Graft timer with default backoff settings.
    pub fn new(timeout: Duration) -> Self {
        Self {
            inner: parking_lot::Mutex::new(GraftTimerInner::default()),
            base_timeout: timeout,
            max_timeout: timeout * 8, // Max 8x base timeout
            max_retries: 5,
        }
    }

    /// Create a new Graft timer with custom backoff settings.
    pub fn with_backoff(base_timeout: Duration, max_timeout: Duration, max_retries: u32) -> Self {
        Self {
            inner: parking_lot::Mutex::new(GraftTimerInner::default()),
            base_timeout,
            max_timeout,
            max_retries,
        }
    }

    /// Add a message ID to the timeout index at a given instant.
    fn add_to_timeout_index(
        inner: &mut GraftTimerInner<I>,
        timeout: std::time::Instant,
        message_id: MessageId,
    ) {
        inner
            .timeouts
            .entry(timeout)
            .or_default()
            .insert(message_id);
    }

    /// Remove a message ID from the timeout index at a given instant.
    fn remove_from_timeout_index(
        inner: &mut GraftTimerInner<I>,
        timeout: std::time::Instant,
        message_id: &MessageId,
    ) {
        if let Some(ids) = inner.timeouts.get_mut(&timeout) {
            ids.remove(message_id);
            // Clean up empty sets to avoid memory leak
            if ids.is_empty() {
                inner.timeouts.remove(&timeout);
            }
        }
    }

    /// Record that we're expecting a message (received IHave).
    ///
    /// Note: This assumes the initial Graft has already been sent, so
    /// retry_count starts at 1. See `expect_message_with_alternatives`.
    pub fn expect_message(&self, message_id: MessageId, from: I, round: u32) {
        let now = std::time::Instant::now();
        let next_retry = now + self.base_timeout;
        let mut inner = self.inner.lock();

        // Only insert if not already present
        if inner.entries.contains_key(&message_id) {
            return;
        }

        inner.entries.insert(
            message_id,
            GraftEntry {
                created: now,
                next_retry,
                from,
                alternative_peers: Vec::new(),
                round,
                // Start at 1 because initial Graft is sent before this is called
                retry_count: 1,
            },
        );
        Self::add_to_timeout_index(&mut inner, next_retry, message_id);
    }

    /// Record that we're expecting a message with alternative peers to try.
    ///
    /// Called on IHave for a message we don't have. No Graft has been sent yet:
    /// `retry_count` starts at 0, and the first Graft goes out only when this
    /// entry expires (the Plumtree missed-message timer). If the message
    /// arrives first, [`GraftTimer::message_received`] cancels the entry and no
    /// Graft is ever sent.
    ///
    /// If the message is already expected, `from` becomes the next peer to ask
    /// and `alternatives` is ignored.
    pub fn expect_message_with_alternatives(
        &self,
        message_id: MessageId,
        from: I,
        alternatives: Vec<I>,
        round: u32,
    ) where
        I: PartialEq,
    {
        let now = std::time::Instant::now();
        let next_retry = now + self.base_timeout;
        let mut inner = self.inner.lock();

        if let Some(entry) = inner.entries.get_mut(&message_id) {
            entry.add_announcer(from);
            return;
        }

        inner.entries.insert(
            message_id,
            GraftEntry {
                created: now,
                next_retry,
                from,
                alternative_peers: alternatives,
                round,
                // Start at 0: no Graft has been sent yet. The first one is sent
                // when this entry expires.
                retry_count: 0,
            },
        );
        Self::add_to_timeout_index(&mut inner, next_retry, message_id);
    }

    /// Mark that a message was received (cancel Graft timer).
    ///
    /// This records a successful graft and the latency from when the entry
    /// was created to when the message was received.
    ///
    /// Returns `true` if a graft was actually pending and sent (retry_count > 0),
    /// which indicates a successful graft that the adaptive batcher should track.
    pub fn message_received(&self, message_id: &MessageId) -> bool {
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.entries.remove(message_id) {
            // Also remove from timeout index
            Self::remove_from_timeout_index(&mut inner, entry.next_retry, message_id);

            // Only count as success if we actually sent a graft (retry_count > 0)
            let was_graft_sent = entry.retry_count > 0;

            // Record metrics if the feature is enabled
            #[cfg(feature = "metrics")]
            if was_graft_sent {
                crate::metrics::record_graft_success();
                let latency = entry.created.elapsed().as_secs_f64();
                crate::metrics::record_graft_latency(latency);
            }

            return was_graft_sent;
        }
        false
    }

    /// Calculate backoff duration for a given retry count.
    ///
    /// Note: retry_count starts at 1 (initial graft already sent), so backoff
    /// uses (retry_count - 1) to give: 1x, 2x, 4x, ... for retries 1, 2, 3, ...
    fn calculate_backoff(&self, retry_count: u32) -> Duration {
        // Exponential backoff: base * 2^(retry_count - 1), capped at max
        // With retry_count starting at 1: retry 1 → 1x, retry 2 → 2x, retry 3 → 4x
        let exponent = retry_count.saturating_sub(1);
        let multiplier = 1u32.checked_shl(exponent).unwrap_or(u32::MAX);
        let backoff = self.base_timeout.saturating_mul(multiplier);
        std::cmp::min(backoff, self.max_timeout)
    }

    /// Get expired entries that need Graft requests.
    ///
    /// Returns list of expired grafts with peer to try and retry info.
    /// Entries that exceed max_retries are removed.
    pub fn get_expired(&self) -> Vec<ExpiredGraft<I>> {
        let (expired, _) = self.get_expired_with_failures();
        expired
    }

    /// Get expired entries and failed entries (max retries exceeded).
    ///
    /// This operation is O(K) where K is the number of expired entries,
    /// NOT O(N) where N is total pending entries.
    ///
    /// Returns:
    /// - `Vec<ExpiredGraft<I>>`: Entries that need retry
    /// - `Vec<FailedGraft<I>>`: Entries whose last retry also went unanswered
    ///   (zombie peer detection)
    pub fn get_expired_with_failures(&self) -> (Vec<ExpiredGraft<I>>, Vec<FailedGraft<I>>) {
        let now = std::time::Instant::now();
        let mut inner = self.inner.lock();

        let mut expired = Vec::new();
        let mut failed = Vec::new();

        // Collect expired timeout keys - only iterate over times <= now
        // This is O(K) where K is the number of expired time buckets
        let expired_times: Vec<std::time::Instant> =
            inner.timeouts.range(..=now).map(|(t, _)| *t).collect();

        // Collect updates to apply after processing (to avoid borrow issues)
        let mut to_reschedule: Vec<(MessageId, std::time::Instant)> = Vec::new();
        let mut to_remove: Vec<MessageId> = Vec::new();

        // Process each expired time bucket
        for timeout in expired_times {
            // Remove the entire bucket from the BTreeMap
            let Some(message_ids) = inner.timeouts.remove(&timeout) else {
                continue;
            };

            for message_id in message_ids {
                // Get the entry - it might have been removed by message_received()
                let Some(entry) = inner.entries.get_mut(&message_id) else {
                    continue;
                };

                // Verify this entry is actually expired (defensive check)
                if now < entry.next_retry {
                    // Need to re-add to timeout index at correct time
                    to_reschedule.push((message_id, entry.next_retry));
                    continue;
                }

                // `retry_count` counts the Grafts sent so far: the first one
                // plus `max_retries` retries. Fail only once the last of them
                // has had its time to be answered.
                if entry.retry_count > self.max_retries {
                    failed.push(FailedGraft {
                        message_id,
                        original_peer: entry.from.clone(),
                        total_retries: entry.retry_count,
                    });
                    to_remove.push(message_id);
                    continue;
                }

                // Determine which peer to try.
                //
                // `retry_count` is 0 for the first Graft, which goes to the
                // peer whose IHave announced the message. Subsequent attempts
                // walk the alternatives round-robin, falling back to the
                // original peer when there are none.
                let peer = if entry.retry_count == 0 || entry.alternative_peers.is_empty() {
                    entry.from.clone()
                } else {
                    let alt_idx = (entry.retry_count - 1) as usize % entry.alternative_peers.len();
                    entry.alternative_peers[alt_idx].clone()
                };

                expired.push(ExpiredGraft {
                    message_id,
                    peer,
                    round: entry.round,
                    retry_count: entry.retry_count,
                });

                entry.retry_count += 1;

                // Schedule the next retry, or the failure, with backoff
                let backoff = self.calculate_backoff(entry.retry_count);
                let new_timeout = now + backoff;
                entry.next_retry = new_timeout;
                // Mark for rescheduling
                to_reschedule.push((message_id, new_timeout));
            }
        }

        // Apply deferred updates
        for id in to_remove {
            inner.entries.remove(&id);
        }
        for (id, timeout) in to_reschedule {
            Self::add_to_timeout_index(&mut inner, timeout, id);
        }

        (expired, failed)
    }

    /// Take back an attempt whose Graft could not be sent.
    ///
    /// The same peer is asked again when the entry expires next, and nobody is
    /// blamed for leaving a request unanswered that was never made.
    pub(crate) fn graft_not_sent(&self, message_id: &MessageId) {
        if let Some(entry) = self.inner.lock().entries.get_mut(message_id) {
            entry.retry_count = entry.retry_count.saturating_sub(1);
        }
    }

    /// Clear all pending entries.
    pub fn clear(&self) {
        let mut inner = self.inner.lock();
        inner.entries.clear();
        inner.timeouts.clear();
    }

    /// Get the number of pending entries.
    pub fn pending_count(&self) -> usize {
        self.inner.lock().entries.len()
    }

    /// Get the base timeout.
    pub fn base_timeout(&self) -> Duration {
        self.base_timeout
    }

    /// Get the max retries.
    pub fn max_retries(&self) -> u32 {
        self.max_retries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ihave_queue_push_pop() {
        let queue = IHaveQueue::new(100);

        let id = MessageId::new();
        assert!(queue.push(id, 0));

        let batch = queue.pop_batch(10);
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message_id, id);
    }

    #[test]
    fn test_ihave_queue_capacity() {
        let queue = IHaveQueue::new(3);

        for i in 0..5 {
            let pushed = queue.push(MessageId::new(), i);
            if i < 3 {
                assert!(pushed);
            } else {
                assert!(!pushed);
            }
        }

        assert_eq!(queue.len(), 3);
    }

    #[test]
    fn test_ihave_queue_batch() {
        let queue = IHaveQueue::new(100);

        for i in 0..10 {
            queue.push(MessageId::new(), i);
        }

        let batch = queue.pop_batch(5);
        assert_eq!(batch.len(), 5);
        assert_eq!(queue.len(), 5);
    }

    #[test]
    fn test_ihave_queue_stop() {
        let queue = IHaveQueue::new(100);

        assert!(queue.push(MessageId::new(), 0));
        queue.stop();
        assert!(!queue.push(MessageId::new(), 0));
        queue.resume();
        assert!(queue.push(MessageId::new(), 0));
    }

    #[test]
    fn test_graft_timer() {
        let timer: GraftTimer<u64> = GraftTimer::new(Duration::from_millis(50));

        let id = MessageId::new();
        timer.expect_message(id, 42u64, 0);

        // Not expired yet
        let expired = timer.get_expired();
        assert!(expired.is_empty());

        // Wait for timeout
        std::thread::sleep(Duration::from_millis(100));

        let expired = timer.get_expired();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].message_id, id);
        assert_eq!(expired[0].peer, 42u64);
        // retry_count starts at 1 (initial graft already sent)
        assert_eq!(expired[0].retry_count, 1);
    }

    #[test]
    fn test_graft_timer_message_received() {
        let timer: GraftTimer<u64> = GraftTimer::new(Duration::from_millis(50));

        let id = MessageId::new();
        timer.expect_message(id, 42u64, 0);
        timer.message_received(&id);

        std::thread::sleep(Duration::from_millis(100));

        let expired = timer.get_expired();
        assert!(expired.is_empty());
    }

    #[test]
    fn test_graft_timer_backoff() {
        use crate::testing::wait_for;

        // Use longer timeouts for CI stability
        let timer: GraftTimer<u64> =
            GraftTimer::with_backoff(Duration::from_millis(50), Duration::from_millis(400), 3);

        let id = MessageId::new();
        timer.expect_message(id, 1u64, 0);

        // Helper to wait for expiry using the testing utility
        let wait_for_expiry = |expected_count: usize, timeout: Duration| -> Vec<_> {
            let mut result = Vec::new();
            wait_for(
                || {
                    result = timer.get_expired();
                    result.len() == expected_count
                },
                timeout,
                Duration::from_millis(5),
            )
            .unwrap_or_else(|_| {
                panic!(
                    "Timeout waiting for {} expired entries, got {}",
                    expected_count,
                    result.len()
                )
            });
            result
        };

        // First expiry after base timeout (retry_count starts at 1)
        let expired = wait_for_expiry(1, Duration::from_millis(500));
        assert_eq!(expired[0].retry_count, 1, "First retry");

        // Second expiry after 2x base timeout
        let expired = wait_for_expiry(1, Duration::from_millis(500));
        assert_eq!(expired[0].retry_count, 2, "Second retry (backoff)");

        // Third expiry after 4x base timeout
        let expired = wait_for_expiry(1, Duration::from_secs(1));
        assert_eq!(expired[0].retry_count, 3, "Third retry (more backoff)");

        // The last Graft still gets its time to be answered.
        assert_eq!(timer.pending_count(), 1);

        // Unanswered, the entry fails without another Graft and is removed.
        let mut failed = Vec::new();
        wait_for(
            || {
                let (expired, newly_failed) = timer.get_expired_with_failures();
                assert!(expired.is_empty());
                failed.extend(newly_failed);
                !failed.is_empty()
            },
            Duration::from_secs(2),
            Duration::from_millis(5),
        )
        .expect("the entry fails after the last retry times out");
        assert_eq!(failed[0].original_peer, 1u64);
        assert_eq!(timer.pending_count(), 0);
    }

    #[test]
    fn test_answer_to_the_last_graft_is_not_a_failure() {
        let timer: GraftTimer<u64> =
            GraftTimer::with_backoff(Duration::from_millis(10), Duration::from_millis(10), 0);
        let id = MessageId::new();
        timer.expect_message_with_alternatives(id, 1, vec![], 0);

        std::thread::sleep(Duration::from_millis(20));
        let (expired, failed) = timer.get_expired_with_failures();
        assert_eq!(expired.len(), 1);
        assert!(failed.is_empty(), "the Graft has only just been sent");

        assert!(timer.message_received(&id), "counts as a successful graft");
        std::thread::sleep(Duration::from_millis(20));
        let (expired, failed) = timer.get_expired_with_failures();
        assert!(expired.is_empty() && failed.is_empty());
    }

    #[test]
    fn test_announcer_during_retries_is_asked_next() {
        let timer: GraftTimer<u64> =
            GraftTimer::with_backoff(Duration::from_millis(5), Duration::from_millis(5), 9);
        let id = MessageId::new();
        let next = || {
            std::thread::sleep(Duration::from_millis(10));
            timer.get_expired()[0].peer
        };

        timer.expect_message_with_alternatives(id, 1, vec![10, 11], 0);
        assert_eq!(next(), 1);
        assert_eq!(next(), 10);
        timer.expect_message_with_alternatives(id, 2, vec![], 0);
        assert_eq!(next(), 2);
        // The peer already asked first is not queued a second time.
        timer.expect_message_with_alternatives(id, 1, vec![], 0);
        assert_ne!(next(), 1);
    }

    #[test]
    fn test_graft_timer_alternatives() {
        let timer: GraftTimer<u64> =
            GraftTimer::with_backoff(Duration::from_millis(20), Duration::from_millis(200), 4);

        let id = MessageId::new();
        let primary = 1u64;
        let alt1 = 2u64;
        let alt2 = 3u64;
        timer.expect_message_with_alternatives(id, primary, vec![alt1, alt2], 0);

        // No Graft is sent when the IHave arrives: the first one goes out when
        // this timer expires, addressed to the peer that announced the message.

        // First attempt: the primary (the IHave sender).
        std::thread::sleep(Duration::from_millis(30));
        let expired = timer.get_expired();
        assert_eq!(expired[0].peer, primary);
        assert_eq!(expired[0].retry_count, 0, "first Graft, not a retry");

        // First retry: first alternative.
        std::thread::sleep(Duration::from_millis(50));
        let expired = timer.get_expired();
        assert_eq!(expired[0].peer, alt1);

        // Second retry: second alternative.
        std::thread::sleep(Duration::from_millis(90));
        let expired = timer.get_expired();
        assert_eq!(expired[0].peer, alt2);

        // Third retry: back to the first alternative (round-robin).
        std::thread::sleep(Duration::from_millis(170));
        let expired = timer.get_expired();
        assert_eq!(expired[0].peer, alt1);
    }

    #[test]
    fn test_scheduler() {
        let scheduler = IHaveScheduler::new(Duration::from_millis(100), 16, 1000);

        scheduler.queue().push(MessageId::new(), 0);
        scheduler.queue().push(MessageId::new(), 1);

        let batch = scheduler.pop_batch();
        assert_eq!(batch.len(), 2);
    }
}
