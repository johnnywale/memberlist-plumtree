//! Connection management for QUIC transport.
//!
//! This module provides connection pooling and lifecycle management:
//! - Connection caching with LRU eviction
//! - Automatic reconnection on failure
//! - Connection health monitoring
//! - Thundering herd prevention via pending connection tracking
//! - Strict connection limits via semaphore
//!
//! ## Semaphore permit lifetime
//!
//! Each cached connection (`PooledConnection`) holds an `Arc`-flavored
//! semaphore permit. The permit is released automatically when the
//! `PooledConnection` is dropped — i.e., whenever a connection is removed
//! from the pool (eviction, idle cleanup, explicit `remove`, `close_all`).
//! Removal sites therefore do not need to call `release`/`add_permits` by
//! hand; dropping the value is sufficient.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Debug;
use std::hash::Hash;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_channel::{bounded, Receiver, Sender};
use async_lock::{RwLock, Semaphore, SemaphoreGuardArc};
use futures::FutureExt;
use parking_lot::Mutex as SyncMutex;
use quinn::{Connection, Endpoint};

/// Type alias for semaphore permit with Arc ownership.
type SemaphorePermitArc = SemaphoreGuardArc;

use super::config::QuicConfig;
use super::error::QuicError;

/// Result of a get_or_connect operation with additional metadata.
#[derive(Debug, Clone)]
pub struct ConnectionResult {
    /// The QUIC connection.
    pub connection: Connection,
    /// Whether this was a newly established connection.
    pub newly_connected: bool,
    /// Remote address of the peer.
    pub remote_addr: SocketAddr,
    /// Initial RTT estimate.
    pub rtt: Option<Duration>,
}

/// Result of a send operation with connection and 0-RTT metadata.
#[derive(Debug, Clone)]
pub struct SendResult {
    /// Connection information.
    pub connection: ConnectionResult,
    /// Whether 0-RTT early data was used for this send.
    ///
    /// This is true when:
    /// - 0-RTT is enabled in config
    /// - A session ticket existed for the peer
    /// - The connection was in 0-RTT mode (handshake not complete)
    pub used_0rtt: bool,
}

/// Statistics for the connection manager.
///
/// # Note on Accuracy
///
/// `active_connections` is a **point-in-time snapshot** taken when `stats()` is called.
/// It may be stale by the time you read it due to concurrent connection changes.
/// The atomic counters (`connections_established`, `messages_sent`, etc.) are eventually
/// consistent but may show temporary inconsistencies under high concurrency.
///
/// For monitoring purposes, these values are suitable for dashboards and alerts.
/// For precise connection limiting, the internal semaphore provides strict enforcement.
#[derive(Debug, Clone, Default)]
pub struct ConnectionStats {
    /// Total connections established (monotonically increasing).
    pub connections_established: u64,
    /// Total connections closed (monotonically increasing).
    pub connections_closed: u64,
    /// Current active connections (approximate snapshot, may be stale).
    pub active_connections: usize,
    /// Connection errors encountered (monotonically increasing).
    pub connection_errors: u64,
    /// Messages sent (monotonically increasing).
    pub messages_sent: u64,
    /// Bytes sent (monotonically increasing).
    pub bytes_sent: u64,
}

/// Internal statistics tracking.
#[derive(Debug, Default)]
struct StatsInner {
    connections_established: AtomicU64,
    connections_closed: AtomicU64,
    connection_errors: AtomicU64,
    messages_sent: AtomicU64,
    bytes_sent: AtomicU64,
}

/// A pooled connection with metadata.
///
/// This struct owns the semaphore permit, ensuring it's automatically released
/// when the connection is dropped (RAII pattern). This prevents permit leaks
/// in all scenarios: explicit removal, eviction, overwrites, and panics.
struct PooledConnection {
    /// The QUIC connection.
    connection: Connection,
    /// The address that was dialed. Not the connection's remote address, which
    /// quinn may report in another form (IPv4-mapped).
    addr: SocketAddr,
    /// Semaphore permit - released automatically on drop.
    /// This ensures we never leak permits regardless of how the connection is removed.
    _permit: SemaphorePermitArc,
    /// When the connection was established.
    #[allow(dead_code)]
    established_at: Instant,
    /// Last time the connection was used.
    last_used: Instant,
    /// Number of messages sent on this connection.
    messages_sent: u64,
}

impl PooledConnection {
    fn new(connection: Connection, addr: SocketAddr, permit: SemaphorePermitArc) -> Self {
        let now = Instant::now();
        Self {
            connection,
            addr,
            _permit: permit,
            established_at: now,
            last_used: now,
            messages_sent: 0,
        }
    }

    fn touch(&mut self) {
        self.last_used = Instant::now();
        self.messages_sent += 1;
    }

    fn is_usable(&self) -> bool {
        // Check if connection is still open
        self.connection.close_reason().is_none()
    }

    #[allow(dead_code)]
    fn age(&self) -> Duration {
        self.established_at.elapsed()
    }

    fn idle_time(&self) -> Duration {
        self.last_used.elapsed()
    }
}

impl std::fmt::Debug for PooledConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PooledConnection")
            .field("connection", &"...")
            .field("established_at", &self.established_at)
            .field("last_used", &self.last_used)
            .field("messages_sent", &self.messages_sent)
            .finish()
    }
}

/// Result type for pending connection broadcasts.
type PendingResult = Result<Connection, Arc<QuicError>>;

/// Entry for tracking a pending connection attempt.
///
/// Supports multiple concurrent waiters: each waiter gets its own
/// channel and all are notified when the connection attempt completes.
struct PendingConnection {
    /// Senders for notifying all waiting tasks of the connection result.
    /// Each waiter registers a new sender/receiver pair.
    waiter_senders: Vec<Sender<PendingResult>>,
}

/// LRU index for efficient O(log N) eviction.
///
/// Maps last_used timestamps to peer IDs. When we need to evict the oldest
/// connection, we can find it in O(log N) by looking at the first entry.
struct LruIndex<I> {
    /// Maps timestamp -> set of peer IDs with that timestamp.
    /// Using a set because multiple connections might have the same timestamp.
    by_time: BTreeMap<Instant, HashSet<I>>,
    /// Maps peer ID -> timestamp for O(1) lookup when updating.
    by_peer: HashMap<I, Instant>,
}

impl<I: Clone + Eq + Hash> LruIndex<I> {
    fn new() -> Self {
        Self {
            by_time: BTreeMap::new(),
            by_peer: HashMap::new(),
        }
    }

    /// Insert or update a peer's timestamp.
    fn touch(&mut self, peer: &I, new_time: Instant) {
        // Remove old timestamp if exists
        if let Some(old_time) = self.by_peer.get(peer) {
            if let Some(peers) = self.by_time.get_mut(old_time) {
                peers.remove(peer);
                if peers.is_empty() {
                    self.by_time.remove(old_time);
                }
            }
        }

        // Insert new timestamp
        self.by_time
            .entry(new_time)
            .or_default()
            .insert(peer.clone());
        self.by_peer.insert(peer.clone(), new_time);
    }

    /// Remove a peer from the index.
    fn remove(&mut self, peer: &I) {
        if let Some(time) = self.by_peer.remove(peer) {
            if let Some(peers) = self.by_time.get_mut(&time) {
                peers.remove(peer);
                if peers.is_empty() {
                    self.by_time.remove(&time);
                }
            }
        }
    }

    /// Get the oldest (least recently used) peer ID.
    /// Returns None if the index is empty.
    fn oldest(&self) -> Option<I> {
        self.by_time
            .first_key_value()
            .and_then(|(_, peers)| peers.iter().next().cloned())
    }

    /// Check if index is empty.
    #[allow(dead_code)]
    fn is_empty(&self) -> bool {
        self.by_peer.is_empty()
    }
}

/// Callback type for connection events during retry attempts.
pub type ReconnectCallback<I> = Arc<dyn Fn(I, u32) + Send + Sync>;

/// Manages QUIC connections with pooling and LRU eviction.
pub struct ConnectionManager<I> {
    /// The QUIC endpoint for creating connections.
    endpoint: Endpoint,
    /// Client configuration for outbound connections.
    client_config: quinn::ClientConfig,
    /// Pooled connections indexed by peer ID.
    connections: RwLock<HashMap<I, PooledConnection>>,
    /// LRU index for O(log N) eviction of oldest connections.
    ///
    /// Only updated while holding the `connections` lock, so that it lists
    /// exactly the pooled connections: a read lock is enough to touch an entry
    /// that is pooled, anything else needs the write lock. A synchronous lock, so
    /// taking it never awaits with `connections` held.
    lru: SyncMutex<LruIndex<I>>,
    /// Pending connections being established (prevents thundering herd).
    /// Uses synchronous mutex to enable panic-safe cleanup via Drop guards.
    pending: SyncMutex<HashMap<I, PendingConnection>>,
    /// Semaphore to enforce strict connection limit.
    connection_semaphore: Arc<Semaphore>,
    /// Configuration.
    config: QuicConfig,
    /// Statistics.
    stats: StatsInner,
    /// Optional callback for reconnection attempts (peer, attempt number).
    /// Uses SyncMutex for interior mutability so it can be set after construction.
    reconnect_callback: SyncMutex<Option<ReconnectCallback<I>>>,
}

impl<I> ConnectionManager<I>
where
    I: Clone + Eq + Hash + Debug + Send + Sync + 'static,
{
    /// Create a new connection manager.
    pub fn new(endpoint: Endpoint, client_config: quinn::ClientConfig, config: QuicConfig) -> Self {
        let max_connections = config.connection.max_connections;
        Self {
            endpoint,
            client_config,
            connections: RwLock::new(HashMap::new()),
            lru: SyncMutex::new(LruIndex::new()),
            pending: SyncMutex::new(HashMap::new()),
            connection_semaphore: Arc::new(Semaphore::new(max_connections)),
            config,
            stats: StatsInner::default(),
            reconnect_callback: SyncMutex::new(None),
        }
    }

    /// Set a callback to be invoked during reconnection attempts.
    ///
    /// The callback receives the peer ID and the attempt number (1-based).
    /// This can be called after construction to enable reconnection events.
    pub fn set_reconnect_callback(&self, callback: ReconnectCallback<I>) {
        *self.reconnect_callback.lock() = Some(callback);
    }

    /// Get or create a connection to a peer, with metadata about the connection.
    ///
    /// Returns a `ConnectionResult` containing:
    /// - The connection
    /// - Whether this was a newly established connection (`newly_connected`)
    /// - Remote address and RTT
    ///
    /// This method prevents the "thundering herd" problem by tracking pending
    /// connection attempts. If multiple tasks try to connect to the same peer
    /// simultaneously, only one will initiate the actual connection while
    /// others wait for the result.
    ///
    /// # Panic Safety
    ///
    /// The pending map cleanup uses a RAII guard (`PendingGuard`) that ensures
    /// the entry is removed even if `do_connect` panics. This prevents peers
    /// from getting stuck in the pending state.
    ///
    /// # Race Condition (Best-Effort Check)
    ///
    /// There is a potential race between the fast path (checking existing connection
    /// with a read lock) and the slow path (acquiring the pending lock). A connection
    /// could close or be removed between these two checks. This is acceptable because:
    ///
    /// - Reconnection is idempotent (creating a new connection is harmless)
    /// - The pending map prevents redundant concurrent connects to the same peer
    /// - Holding both async RwLock and sync Mutex simultaneously risks deadlock
    ///
    /// The worst case is a single unnecessary reconnection, which is preferable to
    /// the complexity and deadlock risk of stricter locking.
    pub async fn get_or_connect(
        &self,
        peer: &I,
        addr: SocketAddr,
    ) -> Result<ConnectionResult, QuicError> {
        // Fast path: check for existing usable connection (read lock)
        {
            let connections = self.connections.read().await;
            if let Some(pooled) = connections.get(peer) {
                // A connection to an address the peer has left may look alive
                // until its idle timeout, and swallows everything until then.
                if pooled.is_usable() && pooled.addr == addr {
                    // Handed out for a send, so it is in use from now on, not
                    // only once the send completes. Sends to other peers run at
                    // the same time and may have to evict the idlest connection.
                    self.lru.lock().touch(peer, Instant::now());
                    return Ok(ConnectionResult {
                        connection: pooled.connection.clone(),
                        newly_connected: false,
                        remote_addr: pooled.connection.remote_address(),
                        rtt: Some(pooled.connection.rtt()),
                    });
                }
            }
        }

        // Slow path: need to connect or wait for pending connection
        // Determine if we should initiate connection or wait for pending one
        enum Action {
            /// We are the initiator - perform the connection.
            Initiate,
            /// Another task is connecting - wait for result on our dedicated channel.
            Wait(Receiver<PendingResult>),
        }

        let action = {
            let mut pending = self.pending.lock();

            // Double-check for existing connection after acquiring lock
            // Note: We can't hold the async lock here while holding the sync lock,
            // but this is a best-effort check. The connection manager handles races.

            // Check if there's already a pending connection for this peer
            if let Some(pending_conn) = pending.get_mut(peer) {
                // Another task is already connecting - register as a waiter
                let (tx, rx) = bounded::<PendingResult>(1);
                pending_conn.waiter_senders.push(tx);
                Action::Wait(rx)
            } else {
                // We're the first to connect - create the pending entry
                pending.insert(
                    peer.clone(),
                    PendingConnection {
                        waiter_senders: Vec::new(),
                    },
                );

                Action::Initiate
            }
            // pending lock is dropped here before we do any async work
        };

        match action {
            Action::Initiate => {
                // RAII guard for panic-safe cleanup
                // This ensures the pending entry is removed even if do_connect panics,
                // and any waiters that haven't received a result will see their
                // channel close, which they handle as an error.
                struct PendingGuard<'a, I: Clone + Eq + Hash> {
                    pending: &'a SyncMutex<HashMap<I, PendingConnection>>,
                    peer: I,
                }

                impl<I: Clone + Eq + Hash> Drop for PendingGuard<'_, I> {
                    fn drop(&mut self) {
                        let mut pending = self.pending.lock();
                        pending.remove(&self.peer);
                    }
                }

                // Create guard - will cleanup on drop (normal or panic)
                let _guard = PendingGuard {
                    pending: &self.pending,
                    peer: peer.clone(),
                };

                // We are responsible for establishing the connection
                let connection =
                    self.do_connect(peer.clone(), addr).await.map_err(
                        |e| match Arc::try_unwrap(e) {
                            Ok(err) => err,
                            Err(arc_err) => QuicError::Internal(arc_err.to_string()),
                        },
                    )?;

                // Guard is dropped here, removing from pending map
                // (happens whether we return Ok, Err, or panic)

                // We initiated this connection, so it's newly connected
                Ok(ConnectionResult {
                    remote_addr: connection.remote_address(),
                    rtt: Some(connection.rtt()),
                    connection,
                    newly_connected: true,
                })
            }
            Action::Wait(receiver) => {
                // Wait for the pending connection result
                let connection = match receiver.recv().await {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(arc_err)) => {
                        return Err(match Arc::try_unwrap(arc_err) {
                            Ok(err) => err,
                            Err(arc_err) => QuicError::Internal(arc_err.to_string()),
                        });
                    }
                    Err(_) => {
                        return Err(QuicError::Internal(
                            "pending connection channel closed".to_string(),
                        ));
                    }
                };

                // We waited for another task to connect, so from our perspective
                // this is not a new connection (another task initiated it)
                Ok(ConnectionResult {
                    remote_addr: connection.remote_address(),
                    rtt: Some(connection.rtt()),
                    connection,
                    newly_connected: false,
                })
            }
        }
    }

    /// Internal method to perform the actual connection with semaphore-based limiting.
    ///
    /// # Semaphore Behavior
    ///
    /// Uses `async_lock::Semaphore::acquire_arc()` which returns `Future<Output = SemaphoreGuardArc>`
    /// (not a Result). The future completes when a permit is available - it never errors.
    /// The select! with timeout ensures we don't wait forever if the pool is exhausted.
    ///
    /// The semaphore is owned by ConnectionManager, so it cannot be dropped while
    /// do_connect is running, making the acquire safe.
    async fn do_connect(&self, peer: I, addr: SocketAddr) -> Result<Connection, Arc<QuicError>> {
        // Acquire semaphore permit before connecting (enforces strict limit)
        // Try to acquire without blocking first
        let permit = match self.connection_semaphore.try_acquire_arc() {
            Some(permit) => permit,
            None => {
                // At connection limit - try to evict an idle connection
                self.evict_idle().await;

                // Try again with a configurable timeout
                let acquire_result = futures::select! {
                    permit = self.connection_semaphore.acquire_arc().fuse() => Some(permit),
                    _ = futures_timer::Delay::new(self.config.connection.acquire_timeout).fuse() => None,
                };

                match acquire_result {
                    Some(permit) => permit,
                    None => {
                        // Get current count from connections map
                        let current = self.connections.read().await.len();
                        let err = Arc::new(QuicError::MaxConnectionsReached {
                            current,
                            max: self.config.connection.max_connections,
                        });
                        self.broadcast_to_waiters(&peer, Err(err.clone()));
                        return Err(err);
                    }
                }
            }
        };

        // Perform the connection with retry logic
        let mut last_error = None;
        for attempt in 0..=self.config.connection.retries {
            if attempt > 0 {
                // Emit reconnecting event via callback
                if let Some(ref callback) = &*self.reconnect_callback.lock() {
                    callback(peer.clone(), attempt);
                }
                futures_timer::Delay::new(Self::retry_backoff(
                    self.config.connection.retry_delay,
                    attempt,
                    self.config.connection.retry_backoff,
                ))
                .await;
            }

            match self.try_connect(addr).await {
                Ok(connection) => {
                    // Store the connection with its permit (RAII)
                    // The permit is moved into PooledConnection and will be automatically
                    // released when the connection is dropped (removed, evicted, or on panic)
                    //
                    // The LRU index is updated under the same lock, so the two
                    // can never disagree about what is pooled.
                    {
                        let mut connections = self.connections.write().await;
                        let pooled = PooledConnection::new(connection.clone(), addr, permit);
                        if let Some(replaced) = connections.insert(peer.clone(), pooled) {
                            replaced.connection.close(0u32.into(), b"replaced");
                            self.stats
                                .connections_closed
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        self.lru.lock().touch(&peer, Instant::now());
                    }
                    self.stats
                        .connections_established
                        .fetch_add(1, Ordering::Relaxed);

                    // Broadcast success to all waiting tasks
                    self.broadcast_to_waiters(&peer, Ok(connection.clone()));

                    return Ok(connection);
                }
                Err(e) => {
                    last_error = Some(e);
                    self.stats.connection_errors.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let err = Arc::new(last_error.unwrap_or(QuicError::Internal(
            "connection failed with no error".to_string(),
        )));

        // Broadcast failure to all waiting tasks
        self.broadcast_to_waiters(&peer, Err(err.clone()));

        // Permit is dropped here automatically, releasing the slot
        Err(err)
    }

    /// Broadcast a connection result to all waiting tasks for a given peer.
    ///
    /// Drains the waiter senders from the pending entry and sends the result
    /// to each one. Uses `try_send` since each channel has capacity 1 and
    /// only one message is ever sent per waiter.
    fn broadcast_to_waiters(&self, peer: &I, result: PendingResult) {
        let mut pending = self.pending.lock();
        if let Some(pending_conn) = pending.get_mut(peer) {
            for sender in pending_conn.waiter_senders.drain(..) {
                let _ = sender.try_send(result.clone());
            }
        }
    }

    /// Compute the delay before retry attempt `attempt` (1-based).
    ///
    /// Exponential backoff with full jitter, capped at 30x the base delay.
    /// A flat delay would have every node that wants a popular dead peer retry
    /// in lockstep, so the peer is hit by a synchronized burst on each round
    /// (a thundering herd) and recovers into an immediate overload. Jitter
    /// spreads the retries out; the exponential growth stops the retries from
    /// being a sustained load while the peer is down.
    fn retry_backoff(base: Duration, attempt: u32, exponential: bool) -> Duration {
        // With backoff enabled, attempt 1 waits `base` and each further attempt
        // doubles it; the exponent is clamped so the shift cannot overflow and
        // the delay stays bounded on a long retry chain.
        let capped = if exponential {
            let exponent = attempt.saturating_sub(1).min(4);
            base.saturating_mul(1u32 << exponent)
        } else {
            base
        };

        // Decorrelated jitter: pick uniformly from [capped/2, capped]. A flat
        // delay has every node wanting the same dead peer retry in lockstep,
        // so it is hit by a synchronized burst each round; spreading the
        // retries avoids that while keeping a floor so they never tight-loop.
        let millis = capped.as_millis() as u64;
        if millis == 0 {
            return capped;
        }
        let half = millis / 2;
        let jittered = half + rand::random::<u64>() % (millis - half).max(1);
        Duration::from_millis(jittered)
    }

    /// Try to establish a connection once.
    async fn try_connect(&self, addr: SocketAddr) -> Result<Connection, QuicError> {
        // Use configured server name for TLS SNI, defaulting to "localhost" for self-signed certs.
        // For production with real certificates, configure `tls.server_name` to match the cert's CN/SAN.
        let server_name = self.config.tls.server_name_or_default();

        let connecting = self
            .endpoint
            .connect_with(self.client_config.clone(), addr, server_name)
            .map_err(|e| QuicError::TlsConfig(format!("connect failed: {}", e)))?;

        // Wait for connection with timeout using futures::select
        let timeout_duration = self.config.connection.handshake_timeout;
        let timer = futures_timer::Delay::new(timeout_duration).fuse();
        let connect_fut = connecting.fuse();

        futures::pin_mut!(timer, connect_fut);

        futures::select! {
            result = connect_fut => {
                result.map_err(QuicError::Connection)
            }
            _ = timer => {
                Err(QuicError::HandshakeTimeout {
                    addr,
                    timeout_ms: timeout_duration.as_millis() as u64,
                })
            }
        }
    }

    /// Send data on a connection to a peer, with connection metadata.
    ///
    /// Returns information about whether a new connection was established,
    /// which can be used to emit connection events.
    ///
    /// # 0-RTT Support
    ///
    /// Currently, `get_or_connect` awaits the full handshake before returning,
    /// so streams opened here are 1-RTT. Real 0-RTT requires `Connecting::into_0rtt`
    /// during connection setup; until that path is wired up, `used_0rtt` is always
    /// `false` regardless of the `zero_rtt` config.
    pub async fn send(
        &self,
        peer: &I,
        addr: SocketAddr,
        data: bytes::Bytes,
    ) -> Result<SendResult, QuicError> {
        let conn_result = self.get_or_connect(peer, addr).await?;

        // 0-RTT is not currently used: get_or_connect waits for handshake completion,
        // so any stream opened on the returned connection is 1-RTT. Report this
        // honestly in the metric rather than guessing from handshake_data().
        let used_0rtt = false;

        // Bound the stream-write phase. Only the handshake was timed out
        // before, so a peer that keeps answering keep-alives but stops reading
        // its streams could park a sender here forever.
        let send_timeout = self.config.connection.send_timeout;
        // Clone the connection handle (cheap: internally reference-counted) so
        // the future does not borrow `conn_result`, which is returned below.
        let conn = conn_result.connection.clone();
        let data_len = data.len() as u64;
        let write_fut = async move {
            let mut stream = conn
                .open_uni()
                .await
                .map_err(|e| QuicError::Stream(e.to_string()))?;
            stream.write_all(&data).await.map_err(QuicError::Write)?;
            stream
                .finish()
                .map_err(|_| QuicError::Write(quinn::WriteError::ClosedStream))?;
            Ok::<(), QuicError>(())
        };

        let timer = futures_timer::Delay::new(send_timeout).fuse();
        let write_fut = write_fut.fuse();
        futures::pin_mut!(timer, write_fut);

        let send_result = futures::select! {
            result = write_fut => result,
            _ = timer => Err(QuicError::SendTimeout {
                timeout_ms: send_timeout.as_millis() as u64,
            }),
        };

        send_result?;

        // Update stats and touch connection
        self.stats.messages_sent.fetch_add(1, Ordering::Relaxed);
        self.stats.bytes_sent.fetch_add(data_len, Ordering::Relaxed);

        // Update the LRU index while still holding the pool lock, and only for a
        // connection that is still pooled. An entry for one removed during the
        // send would never go away, and eviction would keep picking it.
        {
            let mut connections = self.connections.write().await;
            if let Some(pooled) = connections.get_mut(peer) {
                pooled.touch();
                self.lru.lock().touch(peer, Instant::now());
            }
        }

        Ok(SendResult {
            connection: conn_result,
            used_0rtt,
        })
    }

    /// Remove a connection to a peer.
    pub async fn remove(&self, peer: &I) -> bool {
        let mut connections = self.connections.write().await;
        self.lru.lock().remove(peer);
        if let Some(pooled) = connections.remove(peer) {
            pooled.connection.close(0u32.into(), b"removed");
            self.stats
                .connections_closed
                .fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Evict the most idle (least recently used) connection.
    ///
    /// Uses the LRU index for O(log N) lookup instead of scanning all connections.
    async fn evict_idle(&self) {
        let mut connections = self.connections.write().await;
        let mut lru = self.lru.lock();

        // Find the oldest connection using LRU index (O(log N)). Every entry
        // looked at leaves the index, so one without a pooled connection cannot
        // block eviction.
        while let Some(peer_id) = lru.oldest() {
            lru.remove(&peer_id);
            if let Some(pooled) = connections.remove(&peer_id) {
                pooled.connection.close(0u32.into(), b"evicted");
                self.stats
                    .connections_closed
                    .fetch_add(1, Ordering::Relaxed);
                break;
            }
        }
    }

    /// Close all connections.
    pub async fn close_all(&self) {
        let mut connections = self.connections.write().await;
        *self.lru.lock() = LruIndex::new();
        for (_, pooled) in connections.drain() {
            pooled.connection.close(0u32.into(), b"shutdown");
            self.stats
                .connections_closed
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Get the number of active connections.
    #[allow(dead_code)]
    pub async fn connection_count(&self) -> usize {
        self.connections.read().await.len()
    }

    /// Get connection statistics.
    pub async fn stats(&self) -> ConnectionStats {
        ConnectionStats {
            connections_established: self.stats.connections_established.load(Ordering::Relaxed),
            connections_closed: self.stats.connections_closed.load(Ordering::Relaxed),
            active_connections: self.connections.read().await.len(),
            connection_errors: self.stats.connection_errors.load(Ordering::Relaxed),
            messages_sent: self.stats.messages_sent.load(Ordering::Relaxed),
            bytes_sent: self.stats.bytes_sent.load(Ordering::Relaxed),
        }
    }

    /// Get the RTT for a connection to a peer.
    pub async fn get_rtt(&self, peer: &I) -> Option<Duration> {
        let connections = self.connections.read().await;
        connections
            .get(peer)
            .filter(|p| p.is_usable())
            .map(|p| p.connection.rtt())
    }

    /// Clean up stale connections.
    ///
    /// Removes connections that have been idle longer than the idle timeout.
    pub async fn cleanup_stale(&self) -> usize {
        let idle_timeout = self.config.connection.idle_timeout;

        let stale: Vec<I> = {
            let connections = self.connections.read().await;
            connections
                .iter()
                .filter(|(_, pooled)| !pooled.is_usable() || pooled.idle_time() > idle_timeout)
                .map(|(id, _)| id.clone())
                .collect()
        };

        let mut count = 0;
        if !stale.is_empty() {
            let mut connections = self.connections.write().await;
            let mut lru = self.lru.lock();

            for peer_id in &stale {
                // Re-check under the write lock. The staleness decision above
                // was made under a read lock that has since been released, so a
                // connection may have been used in between; closing it on the
                // strength of the earlier snapshot would tear down a live
                // connection mid-send.
                let still_stale = connections
                    .get(peer_id)
                    .map(|pooled| !pooled.is_usable() || pooled.idle_time() > idle_timeout)
                    .unwrap_or(false);

                if !still_stale {
                    continue;
                }

                if let Some(pooled) = connections.remove(peer_id) {
                    if pooled.is_usable() {
                        pooled.connection.close(0u32.into(), b"idle");
                    }
                    self.stats
                        .connections_closed
                        .fetch_add(1, Ordering::Relaxed);
                    lru.remove(peer_id);
                    count += 1;
                }
            }
        }
        count
    }

    /// Check if a peer has an active connection.
    pub async fn has_connection(&self, peer: &I) -> bool {
        let connections = self.connections.read().await;
        connections
            .get(peer)
            .map(|p| p.is_usable())
            .unwrap_or(false)
    }

    /// Get the endpoint.
    #[allow(dead_code)]
    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }
}

impl<I> Debug for ConnectionManager<I>
where
    I: Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionManager")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Note: Full connection tests require tokio runtime and actual QUIC endpoints.
    // These tests verify the non-async parts of the module.

    #[test]
    fn test_pooled_connection_age() {
        // This test would require a mock Connection, which is complex.
        // For now, we verify the stats structure.
        let stats = ConnectionStats::default();
        assert_eq!(stats.connections_established, 0);
        assert_eq!(stats.active_connections, 0);
    }

    #[test]
    fn test_connection_stats_default() {
        let stats = ConnectionStats::default();
        assert_eq!(stats.connections_established, 0);
        assert_eq!(stats.connections_closed, 0);
        assert_eq!(stats.active_connections, 0);
        assert_eq!(stats.connection_errors, 0);
        assert_eq!(stats.messages_sent, 0);
        assert_eq!(stats.bytes_sent, 0);
    }

    /// A manager with a pool of the given size, and servers it can connect to.
    async fn manager_with_servers(
        max_connections: usize,
        server_count: usize,
    ) -> (ConnectionManager<u64>, Vec<Endpoint>) {
        use super::super::tls;

        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut config = QuicConfig::insecure_dev();
        config.connection.max_connections = max_connections;
        config.connection.acquire_timeout = Duration::from_millis(500);

        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let mut servers = Vec::new();
        for _ in 0..server_count {
            let server_config = tls::server_config_async_full(&config.tls, None, Some(&config))
                .await
                .unwrap();
            let endpoint = Endpoint::server(server_config, any).unwrap();
            let acceptor = endpoint.clone();
            tokio::spawn(async move {
                let mut accepted = Vec::new();
                while let Some(incoming) = acceptor.accept().await {
                    accepted.push(incoming.await);
                }
            });
            servers.push(endpoint);
        }

        let client_config = tls::client_config_full(&config.tls, false, Some(&config)).unwrap();
        let manager = ConnectionManager::new(Endpoint::client(any).unwrap(), client_config, config);
        (manager, servers)
    }

    /// Eviction must get past an index entry that has no pooled connection.
    /// Stopping there would leave the pool full for good.
    #[tokio::test]
    async fn test_eviction_skips_entries_without_a_connection() {
        let (manager, servers) = manager_with_servers(1, 2).await;

        // An older entry than anything in the pool.
        manager.lru.lock().touch(&99, Instant::now());

        manager
            .get_or_connect(&1, servers[0].local_addr().unwrap())
            .await
            .unwrap();
        manager
            .get_or_connect(&2, servers[1].local_addr().unwrap())
            .await
            .expect("the pooled connection is evicted to make room");
        assert!(!manager.has_connection(&1).await);
        assert!(manager.has_connection(&2).await);
    }

    /// Sends to different peers run at the same time. Making room for one must
    /// not close the connection another one has just started to use.
    #[tokio::test]
    async fn test_eviction_spares_a_connection_in_use() {
        let (manager, servers) = manager_with_servers(2, 3).await;
        let connect = |peer: u64| {
            let addr = servers[peer as usize - 1].local_addr().unwrap();
            let manager = &manager;
            async move { manager.get_or_connect(&peer, addr).await.unwrap() }
        };

        connect(1).await;
        connect(2).await;
        // A send to peer 1 begins and is still running when peer 3 is dialed.
        connect(1).await;
        connect(3).await;

        assert!(manager.has_connection(&1).await);
        assert!(!manager.has_connection(&2).await);
    }
}
