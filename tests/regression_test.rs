//! Regression tests for bugs that silently lost messages, wedged a node, or
//! crashed it.

#![cfg(all(feature = "quic", feature = "tokio"))]

mod common;

use bytes::{BufMut, Bytes, BytesMut};
use common::{allocate_ports, eventually, install_crypto_provider};
use memberlist_plumtree::{
    decode_plumtree_envelope,
    discovery::{ClusterDiscovery, DiscoveryEvent, SimpleDiscoveryHandle},
    encode_plumtree_envelope,
    storage::{MemoryStore, MessageStore, StoredMessage},
    ConnectionConfig, DatagramConfig, IncomingConfig, MapPeerResolver, MessageId, NoopDelegate,
    Plumtree, PlumtreeConfig, PlumtreeDelegate, PlumtreeDiscovery, PlumtreeMessage,
    PlumtreeStackConfig, QuicConfig, QuicTransport, StorageConfig, SyncConfig, SyncMessage,
    Transport, ZeroRttConfig, GRAFT_TOPOLOGY_ONLY,
};
use parking_lot::Mutex;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

/// Frame a payload as the wire does: one compression-flags byte, then the data.
fn framed(content: &[u8]) -> Bytes {
    let mut payload = BytesMut::with_capacity(1 + content.len());
    payload.put_u8(0);
    payload.put_slice(content);
    payload.freeze()
}

fn gossip(id: MessageId, payload: Bytes) -> PlumtreeMessage {
    PlumtreeMessage::Gossip {
        id,
        round: 0,
        payload,
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[derive(Clone, Default)]
struct Recorder {
    delivered: Arc<Mutex<Vec<Bytes>>>,
    promoted: Arc<Mutex<Vec<u64>>>,
}

impl PlumtreeDelegate<u64> for Recorder {
    fn on_deliver(&self, _id: MessageId, payload: Bytes) {
        self.delivered.lock().push(payload);
    }

    fn on_eager_promotion(&self, peer: &u64) {
        self.promoted.lock().push(*peer);
    }
}

/// Transport that never completes a send to `stalled`, and records the rest.
#[derive(Clone)]
struct StallingTransport {
    stalled: u64,
    sent: Arc<Mutex<Vec<(u64, Bytes)>>>,
}

impl StallingTransport {
    fn new(stalled: u64) -> Self {
        Self {
            stalled,
            sent: Arc::default(),
        }
    }
}

impl Transport<u64> for StallingTransport {
    type Error = std::io::Error;

    async fn send_to(&self, target: &u64, data: Bytes) -> Result<(), Self::Error> {
        if *target == self.stalled {
            std::future::pending::<()>().await;
        }
        self.sent.lock().push((*target, data));
        Ok(())
    }
}

// ============================================================================
// Storage and sync
// ============================================================================

#[tokio::test]
async fn inverted_time_range_is_empty_not_a_panic() {
    let store = MemoryStore::new(10);
    // `BTreeMap::range` only checks its bounds on a non-empty map.
    let msg = StoredMessage::with_timestamp(MessageId::new(), 0, Bytes::from_static(b"m"), 7);
    store.insert(&msg).await.unwrap();
    let (ids, has_more) = store.get_range(10, 5, 100, 0).await.unwrap();
    assert!(ids.is_empty());
    assert!(!has_more);
}

/// A peer controls both ends of the range in a sync request. An inverted one
/// must not take down the task that processes every incoming message.
#[tokio::test]
async fn inverted_sync_request_does_not_kill_the_incoming_processor() {
    let delegate = Recorder::default();
    let pm = Arc::new(PlumtreeDiscovery::new(
        1u64,
        PlumtreeConfig::default(),
        delegate.clone(),
    ));
    pm.add_peer(2);
    pm.broadcast(Bytes::from_static(b"stored")).await.unwrap();

    let runner = pm.clone();
    let task = tokio::spawn(async move { runner.run_incoming_processor().await });

    let tx = pm.incoming_sender();
    tx.send((
        2,
        PlumtreeMessage::Sync(SyncMessage::Request {
            root_hash: [1u8; 32],
            time_start: 100,
            time_end: 1,
        }),
    ))
    .await
    .unwrap();
    tx.send((2, gossip(MessageId::new(), framed(b"after"))))
        .await
        .unwrap();

    eventually(Duration::from_secs(2), || async {
        delegate.delivered.lock().len() == 1
    })
    .await
    .expect("messages after the bad request must still be delivered");
    assert!(!task.is_finished());
    pm.shutdown();
}

/// Messages recovered late (all stored within the same moment, but created over
/// a spread of earlier times) must page forward and terminate.
#[cfg(feature = "sync")]
#[tokio::test]
async fn sync_pagination_advances_over_late_arrivals() {
    let base = now_ms() - 40_000;
    assert_syncs_completely(|i| base + i * 100).await;
}

/// More messages than fit into a page can share a millisecond. The part after
/// the first page must not be skipped.
#[cfg(feature = "sync")]
#[tokio::test]
async fn sync_transfers_a_burst_within_one_millisecond() {
    let at = now_ms() - 40_000;
    assert_syncs_completely(|_| at).await;
}

/// Give one node 250 messages with the given creation times, run one sync round
/// from another node, and check that it gets them all and then goes quiet.
#[cfg(feature = "sync")]
async fn assert_syncs_completely(created_at: impl Fn(u64) -> u64) {
    const TOTAL: usize = 250;

    let source = Arc::new(PlumtreeDiscovery::new(
        1u64,
        PlumtreeConfig::default().with_sync(SyncConfig::enabled()),
        NoopDelegate,
    ));
    let sink = Arc::new(PlumtreeDiscovery::new(
        2u64,
        PlumtreeConfig::default().with_sync(SyncConfig::enabled()),
        NoopDelegate,
    ));

    // `source` receives everything now, whenever it was created.
    for i in 0..TOTAL {
        let id = MessageId::from_parts(created_at(i as u64), i as u64, 7);
        source
            .handle_message(9, gossip(id, framed(format!("m{i}").as_bytes())))
            .await
            .unwrap();
    }
    eventually(Duration::from_secs(5), || async {
        source.message_count().await.unwrap() == TOTAL
    })
    .await
    .expect("source stores every message");

    // Wire the two nodes together and count the exchanged frames.
    let frames = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    #[derive(Clone)]
    struct Pipe {
        to: async_channel::Sender<(u64, PlumtreeMessage)>,
        frames: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl Transport<u64> for Pipe {
        type Error = std::io::Error;
        async fn send_to(&self, _target: &u64, data: Bytes) -> Result<(), Self::Error> {
            self.frames
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let (from, msg) = decode_plumtree_envelope::<u64>(&data).expect("valid frame");
            // Only sync traffic matters here.
            if msg.is_sync() {
                let _ = self.to.send((from, msg)).await;
            }
            Ok(())
        }
    }
    for (node, other) in [(&source, &sink), (&sink, &source)] {
        let pipe = Pipe {
            to: other.incoming_sender(),
            frames: frames.clone(),
        };
        let runner = node.clone();
        tokio::spawn(async move { runner.run_with_transport(pipe).await });
        let incoming = node.clone();
        tokio::spawn(async move { incoming.run_incoming_processor().await });
    }

    // Start one round from `sink`.
    source
        .incoming_sender()
        .send((
            2,
            PlumtreeMessage::Sync(SyncMessage::Request {
                root_hash: [0u8; 32],
                time_start: now_ms() - 90_000,
                time_end: now_ms(),
            }),
        ))
        .await
        .unwrap();

    eventually(Duration::from_secs(5), || async {
        sink.message_count().await.unwrap() == TOTAL
    })
    .await
    .expect("every page is transferred");

    // And the exchange stops once it is done.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let settled = frames.load(std::sync::atomic::Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        settled,
        frames.load(std::sync::atomic::Ordering::Relaxed),
        "pagination must terminate"
    );

    source.shutdown();
    sink.shutdown();
}

/// A pull reply must be split so every frame fits the receiver's message limit,
/// not only its per-frame message count.
#[tokio::test]
async fn sync_push_frames_respect_the_message_size_limit() {
    const PAYLOAD: usize = 20 * 1024;
    const COUNT: usize = 10;

    let config = PlumtreeConfig::default();
    let max = config.max_message_size;
    let pm = Arc::new(PlumtreeDiscovery::new(1u64, config, NoopDelegate));

    let mut ids = Vec::new();
    for _ in 0..COUNT {
        ids.push(pm.broadcast(vec![7u8; PAYLOAD]).await.unwrap());
    }

    let transport = StallingTransport::new(u64::MAX);
    let runner = pm.clone();
    let runner_transport = transport.clone();
    tokio::spawn(async move { runner.run_with_transport(runner_transport).await });
    let incoming = pm.clone();
    tokio::spawn(async move { incoming.run_incoming_processor().await });

    pm.incoming_sender()
        .send((
            2,
            PlumtreeMessage::Sync(SyncMessage::Pull {
                message_ids: ids.into(),
            }),
        ))
        .await
        .unwrap();

    let pushed = || {
        transport
            .sent
            .lock()
            .iter()
            .filter_map(|(_, data)| match decode_plumtree_envelope::<u64>(data) {
                Some((_, PlumtreeMessage::Sync(SyncMessage::Push { messages }))) => {
                    Some((data.len(), messages.len()))
                }
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    eventually(Duration::from_secs(2), || async {
        pushed().iter().map(|(_, n)| n).sum::<usize>() == COUNT
    })
    .await
    .expect("every requested message is pushed");

    for (len, _) in pushed() {
        assert!(len <= max + 1024, "push frame of {len} bytes exceeds {max}");
    }
    pm.shutdown();
}

/// Store that lets a test act between the prune task's snapshot and its use.
struct GatedStore {
    inner: MemoryStore,
    snapshot_taken: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

type StoreError = Box<dyn std::error::Error + Send + Sync>;

impl MessageStore for GatedStore {
    async fn insert(&self, msg: &StoredMessage) -> Result<bool, StoreError> {
        self.inner.insert(msg).await
    }
    async fn get(&self, id: &MessageId) -> Result<Option<StoredMessage>, StoreError> {
        self.inner.get(id).await
    }
    async fn contains(&self, id: &MessageId) -> Result<bool, StoreError> {
        self.inner.contains(id).await
    }
    async fn get_range(
        &self,
        start: u64,
        end: u64,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<MessageId>, bool), StoreError> {
        let page = self.inner.get_range(start, end, limit, offset).await;
        self.snapshot_taken.notify_one();
        self.resume.notified().await;
        page
    }
    async fn prune(&self, older_than: u64) -> Result<usize, StoreError> {
        self.inner.prune(older_than).await
    }
    async fn count(&self) -> Result<usize, StoreError> {
        self.inner.count().await
    }
}

/// Pruning old messages must not drop newer ones from the sync state.
#[cfg(feature = "sync")]
#[tokio::test]
async fn prune_keeps_messages_that_arrive_meanwhile() {
    let store = Arc::new(GatedStore {
        inner: MemoryStore::new(100),
        snapshot_taken: Default::default(),
        resume: Default::default(),
    });
    let config = PlumtreeConfig::default()
        .with_storage(StorageConfig::enabled().with_retention(Duration::from_secs(5)));
    let pm = Arc::new(PlumtreeDiscovery::with_storage(
        1u64,
        config,
        NoopDelegate,
        store.clone(),
    ));

    // One message past its retention, so that the first prune removes something.
    let old = MessageId::from_parts(now_ms() - 60_000, 0, 0);
    pm.handle_message(2, gossip(old, framed(b"old")))
        .await
        .unwrap();
    eventually(Duration::from_secs(1), || async { store.inner.len() == 1 })
        .await
        .unwrap();

    let pruner = pm.clone();
    tokio::spawn(async move { pruner.run_storage_prune().await });

    // The prune task may or may not take a snapshot; if it does, a message
    // arrives before the snapshot is applied.
    let _ =
        tokio::time::timeout(Duration::from_millis(1500), store.snapshot_taken.notified()).await;
    let new = pm.broadcast(Bytes::from_static(b"new")).await.unwrap();
    store.resume.notify_one();

    eventually(Duration::from_secs(3), || async {
        !pm.sync_handler().contains(&old)
    })
    .await
    .expect("the pruned message leaves the sync state");
    assert!(
        pm.sync_handler().contains(&new),
        "the store holds the new message, so the sync state must too"
    );
    pm.shutdown();
}

/// A persistent store still holds its messages after a restart. The sync state
/// starts out empty, and would tell an empty peer that there is nothing to get.
#[cfg(feature = "sync")]
#[tokio::test]
async fn sync_state_includes_messages_from_before_a_restart() {
    let store = Arc::new(MemoryStore::new(100));
    let id = MessageId::new();
    let kept = StoredMessage::with_timestamp(id, 0, framed(b"kept"), id.timestamp());
    store.insert(&kept).await.unwrap();

    let pm = Arc::new(PlumtreeDiscovery::with_storage(
        1u64,
        PlumtreeConfig::default().with_sync(SyncConfig::enabled()),
        NoopDelegate,
        store,
    ));
    let runner = pm.clone();
    tokio::spawn(async move { runner.run().await });
    eventually(Duration::from_secs(2), || async {
        pm.sync_handler().contains(&id)
    })
    .await
    .expect("the stored message is part of the sync state");

    // A peer that has nothing is not told that both are in sync.
    let answer = pm
        .sync_handler()
        .handle_sync_request([0u8; 32], (0, u64::MAX - 1))
        .await;
    assert!(!answer.matches);
    assert_eq!(answer.message_ids, [id]);
    pm.shutdown();
}

/// A store with a capacity limit drops its oldest messages by itself, so there
/// may never be anything left to prune. The sync state has to shrink regardless.
#[cfg(feature = "sync")]
#[tokio::test]
async fn sync_state_is_pruned_even_if_the_store_is_not() {
    let config = PlumtreeConfig::default()
        .with_storage(StorageConfig::enabled().with_retention(Duration::from_secs(5)));
    let pm = Arc::new(PlumtreeDiscovery::with_storage(
        1u64,
        config,
        NoopDelegate,
        Arc::new(MemoryStore::new(1)),
    ));

    let old = MessageId::from_parts(now_ms() - 60_000, 0, 0);
    pm.handle_message(2, gossip(old, framed(b"old")))
        .await
        .unwrap();
    eventually(Duration::from_secs(1), || async {
        pm.message_count().await.unwrap() == 1
    })
    .await
    .unwrap();
    // Takes the only slot, which leaves nothing to prune.
    let new = pm.broadcast(Bytes::from_static(b"new")).await.unwrap();
    assert!(pm.sync_handler().contains(&old));

    let pruner = pm.clone();
    tokio::spawn(async move { pruner.run_storage_prune().await });
    eventually(Duration::from_secs(4), || async {
        !pm.sync_handler().contains(&old)
    })
    .await
    .expect("a message past its retention leaves the sync state");
    assert!(pm.sync_handler().contains(&new));
    pm.shutdown();
}

// ============================================================================
// Core protocol
// ============================================================================

/// If the first peer to announce a message dies, the next peer known to have it
/// has to be asked before peers that were never heard to have it.
#[tokio::test]
async fn graft_retries_ask_later_announcers() {
    let config = PlumtreeConfig::default().with_graft_timeout(Duration::from_millis(40));
    let (plumtree, handle) = Plumtree::new(1u64, config, NoopDelegate);
    // Eager peers 10 and 11 never announce anything.
    plumtree.add_peer(10);
    plumtree.add_peer(11);
    plumtree.add_peer_lazy(2);
    plumtree.add_peer_lazy(3);

    let id = MessageId::new();
    for announcer in [2, 3] {
        plumtree
            .handle_message(
                announcer,
                PlumtreeMessage::IHave {
                    message_ids: smallvec::smallvec![id],
                    round: 0,
                },
            )
            .await
            .unwrap();
    }

    let timer = plumtree.clone();
    tokio::spawn(async move { timer.run_graft_timer().await });

    let mut asked = Vec::new();
    while asked.len() < 2 {
        let msg = tokio::time::timeout(Duration::from_secs(2), handle.next_outgoing())
            .await
            .expect("grafts keep being retried")
            .unwrap();
        if msg.message.is_graft() {
            asked.push(msg.target.unwrap());
        }
    }
    assert_eq!(asked, vec![2, 3]);
    plumtree.shutdown();
}

/// Jitter below one millisecond is a valid setting. It must not panic, which
/// would take every task joined with the maintenance loop down with it.
#[tokio::test]
async fn sub_millisecond_jitter_does_not_kill_the_runner() {
    let config = PlumtreeConfig::default()
        .with_maintenance_interval(Duration::from_millis(5))
        .with_maintenance_jitter(Duration::from_micros(500));
    let pm = Arc::new(PlumtreeDiscovery::new(1u64, config, NoopDelegate));
    let runner = pm.clone();
    let task = tokio::spawn(async move {
        runner
            .run_with_transport(StallingTransport::new(u64::MAX))
            .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!task.is_finished(), "the runner must still be alive");
    pm.shutdown();
    task.await.unwrap();
}

/// An eager peer whose copy did not fit into the queue gets no periodic IHave,
/// those go to lazy peers. It has to hear of the message some other way.
#[tokio::test]
async fn eager_push_dropped_by_a_full_queue_is_announced() {
    let mut config = PlumtreeConfig::default();
    config.priority.queue_depths = [8, 1, 8, 8];
    let (plumtree, handle) = Plumtree::new(1u64, config, NoopDelegate);
    plumtree.add_peer(2);

    let mut sent = Vec::new();
    for _ in 0..2 {
        sent.push(plumtree.broadcast(Bytes::from_static(b"x")).await.unwrap());
    }
    // The same for a message that is forwarded.
    sent.push(MessageId::new());
    plumtree
        .handle_message(3, gossip(sent[2], framed(b"x")))
        .await
        .unwrap();

    let mut heard_of = Vec::new();
    while let Some(out) = handle.try_next_outgoing() {
        assert_eq!(out.target, Some(2));
        match out.message {
            PlumtreeMessage::Gossip { id, .. } => heard_of.push(id),
            PlumtreeMessage::IHave { message_ids, .. } => heard_of.extend(message_ids),
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(heard_of, sent);
}

/// More messages can go missing at once than Grafts fit into the queue. Those
/// left out were never asked for, so that must not use up their attempts.
#[tokio::test]
async fn grafts_that_do_not_fit_the_queue_are_sent_later() {
    #[derive(Clone, Default)]
    struct Grafts {
        sent: Arc<Mutex<Vec<MessageId>>>,
        failed: Arc<Mutex<Vec<MessageId>>>,
    }
    impl PlumtreeDelegate<u64> for Grafts {
        fn on_deliver(&self, _id: MessageId, _payload: Bytes) {}
        fn on_graft_sent(&self, _peer: &u64, id: &MessageId) {
            self.sent.lock().push(*id);
        }
        fn on_graft_failed(&self, id: &MessageId, _peer: &u64) {
            self.failed.lock().push(*id);
        }
    }

    const MISSING: usize = 5;
    let mut config = PlumtreeConfig::default()
        .with_graft_timeout(Duration::from_millis(20))
        .with_graft_max_retries(0);
    config.priority.queue_depths = [1, 8, 8, 8];
    let delegate = Grafts::default();
    let (plumtree, handle) = Plumtree::new(1u64, config, delegate.clone());
    plumtree.add_peer_lazy(2);
    let ids: Vec<_> = (0..MISSING).map(|_| MessageId::new()).collect();
    let ihave = PlumtreeMessage::IHave {
        message_ids: ids.clone().into(),
        round: 0,
    };
    plumtree.handle_message(2, ihave).await.unwrap();

    let timer = plumtree.clone();
    tokio::spawn(async move { timer.run_graft_timer().await });
    let mut asked = std::collections::HashSet::new();
    while asked.len() < MISSING {
        let out = tokio::time::timeout(Duration::from_secs(2), handle.next_outgoing())
            .await
            .expect("every missing message is asked for")
            .unwrap();
        if let PlumtreeMessage::Graft { message_id, .. } = out.message {
            asked.insert(message_id);
        }
    }
    eventually(Duration::from_secs(2), || async {
        delegate.failed.lock().len() == MISSING
    })
    .await
    .expect("unanswered Grafts fail in the end");
    assert_eq!(delegate.sent.lock().len(), MISSING, "one Graft per message");
    plumtree.shutdown();
}

/// `max_eager_peers` limits the target too, so reaching it is sufficient.
#[tokio::test]
async fn health_accepts_the_eager_cap_as_target() {
    let config = PlumtreeConfig::default()
        .with_eager_fanout(3)
        .with_max_eager_peers(2);
    let (plumtree, _handle) = Plumtree::new(1u64, config, NoopDelegate);
    for peer in 2..=6 {
        plumtree.add_peer(peer);
    }
    assert_eq!(plumtree.peer_stats().eager_count, 2);
    assert!(plumtree.health().peers.is_sufficient());
}

/// Enqueueing while the sender drains the queue is contention, not
/// backpressure, and must not lose messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lock_contention_does_not_drop_gossip() {
    const TASKS: usize = 4;
    const PER_TASK: usize = 3_000;

    let mut config = PlumtreeConfig::default();
    config.priority.queue_depths = [1 << 16; 4];
    let (plumtree, handle) = Plumtree::new(1u64, config, NoopDelegate);
    plumtree.add_peer(2);

    let drained = tokio::spawn(async move {
        let mut count = 0usize;
        while let Some(msg) = handle.next_outgoing().await {
            if msg.message.is_gossip() {
                count += 1;
            }
        }
        count
    });

    let mut tasks = Vec::new();
    for _ in 0..TASKS {
        let plumtree = plumtree.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..PER_TASK {
                plumtree.broadcast(Bytes::from_static(b"x")).await.unwrap();
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    plumtree.shutdown();

    assert_eq!(drained.await.unwrap(), TASKS * PER_TASK);
}

/// A copy that cannot be decoded must not make the node ignore a good copy.
#[tokio::test]
async fn undecodable_copy_does_not_suppress_the_real_message() {
    let delegate = Recorder::default();
    let config = PlumtreeConfig::default().with_max_message_size(16);
    let (plumtree, _handle) = Plumtree::new(1u64, config, delegate.clone());
    plumtree.add_peer(2);
    plumtree.add_peer(3);

    let id = MessageId::new();
    plumtree
        .handle_message(2, gossip(id, framed(&[0u8; 64]))) // over the limit
        .await
        .unwrap();
    assert!(delegate.delivered.lock().is_empty());

    plumtree
        .handle_message(3, gossip(id, framed(b"real")))
        .await
        .unwrap();
    assert_eq!(
        delegate.delivered.lock().as_slice(),
        &[Bytes::from_static(b"real")]
    );
}

/// The same, with both copies being handled at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn undecodable_copy_does_not_race_the_real_message() {
    const MESSAGES: usize = 3_000;

    let delegate = Recorder::default();
    let config = PlumtreeConfig::default().with_max_message_size(16);
    let (plumtree, _handle) = Plumtree::new(1u64, config, delegate.clone());

    let bad = framed(&[0u8; 64]); // over the limit
    for _ in 0..MESSAGES {
        let id = MessageId::new();
        let copies = [(2, bad.clone()), (3, framed(b"real"))].map(|(from, payload)| {
            let plumtree = plumtree.clone();
            tokio::spawn(async move { plumtree.handle_message(from, gossip(id, payload)).await })
        });
        for copy in copies {
            copy.await.unwrap().unwrap();
        }
    }
    assert_eq!(delegate.delivered.lock().len(), MESSAGES);
}

/// Topology repair must tell the promoted peer, or the edge stays one-way. The
/// plain `run()` entry point has to perform the repair too.
#[tokio::test]
async fn maintenance_repairs_topology_and_notifies_the_peer() {
    let delegate = Recorder::default();
    let config = PlumtreeConfig::default()
        .with_protect_ring_neighbors(false)
        .with_maintenance_interval(Duration::from_millis(20))
        .with_maintenance_jitter(Duration::ZERO);
    let pm = Arc::new(PlumtreeDiscovery::new(1u64, config, delegate.clone()));
    pm.add_peer_lazy(2);
    assert_eq!(pm.peer_stats().eager_count, 0);

    let transport = StallingTransport::new(u64::MAX);
    let runner = pm.clone();
    let runner_transport = transport.clone();
    tokio::spawn(async move { runner.run_with_transport(runner_transport).await });

    eventually(Duration::from_secs(2), || async {
        transport.sent.lock().iter().any(|(target, data)| {
            *target == 2
                && matches!(
                    decode_plumtree_envelope::<u64>(data),
                    Some((1, PlumtreeMessage::Graft { message_id, .. }))
                        if message_id == GRAFT_TOPOLOGY_ONLY
                )
        })
    })
    .await
    .expect("the promoted peer is sent a Graft");
    assert_eq!(delegate.promoted.lock().as_slice(), &[2]);
    pm.shutdown();
}

#[tokio::test]
async fn run_includes_topology_maintenance() {
    let config = PlumtreeConfig::default()
        .with_protect_ring_neighbors(false)
        .with_maintenance_interval(Duration::from_millis(20))
        .with_maintenance_jitter(Duration::ZERO);
    let pm = Arc::new(PlumtreeDiscovery::new(1u64, config, NoopDelegate));
    pm.add_peer_lazy(2);

    let runner = pm.clone();
    tokio::spawn(async move { runner.run().await });

    eventually(Duration::from_secs(2), || async {
        pm.peer_stats().eager_count == 1
    })
    .await
    .expect("run() must restore the eager set");
    pm.shutdown();
}

/// One unreachable peer must not hold up traffic to the others.
#[tokio::test]
async fn stalled_peer_does_not_block_other_peers() {
    let pm = Arc::new(PlumtreeDiscovery::new(
        1u64,
        PlumtreeConfig::default(),
        NoopDelegate,
    ));
    pm.add_peer(2);
    pm.add_peer(3);

    let transport = StallingTransport::new(2);
    let runner = pm.clone();
    let runner_transport = transport.clone();
    tokio::spawn(async move { runner.run_with_transport(runner_transport).await });

    for _ in 0..20 {
        pm.broadcast(Bytes::from_static(b"hello")).await.unwrap();
    }

    eventually(Duration::from_secs(2), || async {
        transport
            .sent
            .lock()
            .iter()
            .filter(|(target, _)| *target == 3)
            .count()
            >= 20
    })
    .await
    .expect("the healthy peer receives every message");
    pm.shutdown();
}

/// Every background loop has to notice shutdown at once, whatever its interval.
#[tokio::test]
async fn background_tasks_stop_promptly_on_shutdown() {
    let config = PlumtreeConfig::default()
        .with_ihave_interval(Duration::from_secs(60))
        .with_graft_timeout(Duration::from_secs(60))
        .with_maintenance_interval(Duration::from_secs(60))
        .with_sync(SyncConfig::enabled().with_sync_interval(Duration::from_secs(60)));
    let pm = Arc::new(PlumtreeDiscovery::new(1u64, config, NoopDelegate));

    let runner = pm.clone();
    let task = tokio::spawn(async move {
        runner
            .run_with_transport(StallingTransport::new(u64::MAX))
            .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    pm.shutdown();

    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("all loops exit without sleeping out their interval")
        .unwrap();
}

// ============================================================================
// QUIC transport and stack
// ============================================================================

async fn quic_pair(
    client: QuicConfig,
    server: QuicConfig,
) -> (
    QuicTransport<u64, MapPeerResolver<u64>>,
    QuicTransport<u64, MapPeerResolver<u64>>,
) {
    install_crypto_provider();
    let ports = allocate_ports(2);
    let addr1: SocketAddr = format!("127.0.0.1:{}", ports[0]).parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{}", ports[1]).parse().unwrap();
    let resolver1 = MapPeerResolver::<u64>::new(addr1);
    resolver1.add_peer(2, addr2);
    let resolver2 = MapPeerResolver::<u64>::new(addr2);
    (
        QuicTransport::new(addr1, client, resolver1).await.unwrap(),
        QuicTransport::new(addr2, server, resolver2).await.unwrap(),
    )
}

#[tokio::test]
async fn zero_rtt_enabled_still_accepts_connections() {
    let config =
        QuicConfig::insecure_dev().with_zero_rtt(ZeroRttConfig::default().with_enabled(true));
    let (client, server) = quic_pair(config.clone(), config).await;
    let (rx, _handle) = server.start_incoming::<u64>(IncomingConfig::default());

    let frame = encode_plumtree_envelope(&1u64, &gossip(MessageId::new(), framed(b"hi")));
    tokio::time::timeout(Duration::from_secs(5), client.send_to(&2, frame))
        .await
        .expect("connect must not hang")
        .expect("connect must succeed");
    let (from, _) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("message arrives")
        .unwrap();
    assert_eq!(from, 1);
}

/// `QuicConfig` applies to the connections this transport opens, not only to
/// the ones it accepts.
#[tokio::test]
async fn client_connections_use_the_configured_transport_settings() {
    let client_config = QuicConfig::insecure_dev().with_connection(
        ConnectionConfig::default()
            .with_idle_timeout(Duration::from_millis(400))
            .with_keep_alive_interval(Duration::from_secs(60)),
    );
    let (client, server) = quic_pair(client_config, QuicConfig::insecure_dev()).await;
    let (_rx, _handle) = server.start_incoming::<u64>(IncomingConfig::default());

    let frame = encode_plumtree_envelope(&1u64, &PlumtreeMessage::Prune);
    client.send_to(&2, frame).await.unwrap();
    assert!(client.has_connection(&2).await);

    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        !client.has_connection(&2).await,
        "the configured 400ms idle timeout must apply to outbound connections"
    );
}

/// A receiver that falls behind has to slow the sender down. Dropping the
/// streams instead loses messages that the sender counts as delivered.
#[tokio::test]
async fn slow_receiver_does_not_lose_messages() {
    const COUNT: usize = 60;

    let config = QuicConfig::insecure_dev();
    let (client, server) = quic_pair(config.clone(), config).await;
    let (rx, _handle) = server.start_incoming::<u64>(IncomingConfig {
        channel_buffer: 1,
        max_streams_per_connection: 4,
        ..IncomingConfig::default()
    });

    let sender = tokio::spawn(async move {
        for _ in 0..COUNT {
            let frame = encode_plumtree_envelope(&1u64, &PlumtreeMessage::Prune);
            client.send_to(&2, frame).await.unwrap();
        }
        client
    });

    // Fall behind first, then catch up.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut received = 0;
    while let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
        received += 1;
    }
    assert_eq!(received, COUNT);
    drop(sender.await.unwrap());
}

/// Messages that arrived before the peer closed the connection still count, even
/// if the receiver has not got round to them yet.
#[tokio::test]
async fn messages_received_before_a_close_are_delivered() {
    const COUNT: usize = 20;

    let config = QuicConfig::insecure_dev();
    let (client, server) = quic_pair(config.clone(), config).await;
    let (rx, _handle) = server.start_incoming::<u64>(IncomingConfig {
        channel_buffer: 1,
        max_streams_per_connection: 4,
        ..IncomingConfig::default()
    });

    let frame = encode_plumtree_envelope(&1u64, &PlumtreeMessage::Prune);
    for _ in 0..COUNT {
        client.send_to(&2, frame.clone()).await.unwrap();
    }
    // Long enough for everything to arrive, then for the close to follow.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(client.close_connection(&2).await);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut received = 0;
    while let Ok(Ok(_)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
        received += 1;
    }
    assert_eq!(received, COUNT);
}

/// When the resolver learns a new address, sends have to go there at once. The
/// old connection looks alive until its idle timeout, and swallows messages.
#[tokio::test]
async fn sends_follow_a_changed_peer_address() {
    let config = QuicConfig::insecure_dev();
    let (client, old) = quic_pair(config.clone(), config.clone()).await;
    let (old_rx, _old_handle) = old.start_incoming::<u64>(IncomingConfig::default());
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let new = QuicTransport::new(any, config, MapPeerResolver::<u64>::new(any))
        .await
        .unwrap();
    let (new_rx, _new_handle) = new.start_incoming::<u64>(IncomingConfig::default());

    let frame = encode_plumtree_envelope(&1u64, &PlumtreeMessage::Prune);
    client.send_to(&2, frame.clone()).await.unwrap();
    old_rx.recv().await.unwrap();

    client.resolver().update_peer(2, new.local_addr().unwrap());
    for _ in 0..2 {
        client.send_to(&2, frame.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), new_rx.recv())
            .await
            .expect("the message goes to the new address")
            .unwrap();
    }
    let stats = client.stats().await.connections;
    assert_eq!(stats.connections_established, 2, "one per address");
    assert_eq!(stats.active_connections, 1);
}

/// The acceptor has to read what `send_datagram` sends.
#[tokio::test]
async fn datagrams_reach_the_incoming_channel() {
    let config =
        QuicConfig::insecure_dev().with_datagram(DatagramConfig::default().with_enabled(true));
    let (client, server) = quic_pair(config.clone(), config).await;
    let (rx, handle) = server.start_incoming::<u64>(IncomingConfig::default());

    let frame = encode_plumtree_envelope(&1u64, &gossip(MessageId::new(), framed(b"dgram")));
    client.send_datagram(&2, frame).await.unwrap();

    let (from, msg) = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("the datagram is delivered")
        .unwrap();
    assert_eq!(from, 1);
    assert!(msg.is_gossip());
    assert_eq!(handle.stats().messages_received, 1);
}

/// The configured buffers must hold a burst, not only the newest datagram.
#[tokio::test]
async fn datagram_buffers_hold_more_than_one_datagram() {
    const BURST: usize = 10;

    let config =
        QuicConfig::insecure_dev().with_datagram(DatagramConfig::default().with_enabled(true));
    let (client, server) = quic_pair(config.clone(), config).await;

    // The receiver only starts reading once the whole burst has arrived.
    let endpoint = server.endpoint().clone();
    let received = tokio::spawn(async move {
        let conn = endpoint.accept().await.unwrap().await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut count = 0;
        while let Ok(Ok(_)) =
            tokio::time::timeout(Duration::from_millis(200), conn.read_datagram()).await
        {
            count += 1;
        }
        count
    });

    for _ in 0..BURST {
        client
            .send_datagram(&2, Bytes::from(vec![0u8; 900]))
            .await
            .expect("datagram accepted for sending");
    }
    assert_eq!(received.await.unwrap(), BURST);
}

/// Raising `max_message_size` has to raise what the peer's acceptor takes too.
#[tokio::test]
async fn stack_delivers_messages_up_to_the_configured_size() {
    install_crypto_provider();
    let ports = allocate_ports(2);
    let addrs: Vec<SocketAddr> = ports
        .iter()
        .map(|p| format!("127.0.0.1:{p}").parse().unwrap())
        .collect();
    let max = 256 * 1024;

    let receiver = Recorder::default();
    let node1 = PlumtreeStackConfig::new(1u64, addrs[0])
        .with_quic(QuicConfig::insecure_dev())
        .with_plumtree(PlumtreeConfig::default().with_max_message_size(max))
        .build(NoopDelegate)
        .await
        .unwrap();
    let node2 = PlumtreeStackConfig::new(2u64, addrs[1])
        .with_quic(QuicConfig::insecure_dev())
        .with_plumtree(PlumtreeConfig::default().with_max_message_size(max))
        .build(receiver.clone())
        .await
        .unwrap();
    node1.add_peer(2, addrs[1]);
    node2.add_peer(1, addrs[0]);

    node1.broadcast(vec![5u8; max]).await.unwrap();
    eventually(Duration::from_secs(5), || async {
        receiver.delivered.lock().iter().any(|p| p.len() == max)
    })
    .await
    .expect("a message of exactly max_message_size is delivered");

    node1.shutdown().await;
    node2.shutdown().await;
}

/// The payload limit must not cut off control messages: a list of 100 IDs is
/// larger than the biggest payload of an application with tiny messages.
#[cfg(feature = "sync")]
#[tokio::test]
async fn stack_syncs_with_a_small_message_size() {
    const MESSAGES: usize = 100;

    install_crypto_provider();
    let ports = allocate_ports(2);
    let addrs: Vec<SocketAddr> = ports
        .iter()
        .map(|p| format!("127.0.0.1:{p}").parse().unwrap())
        .collect();
    let config = PlumtreeConfig::default()
        .with_max_message_size(256)
        .with_sync(SyncConfig::enabled().with_sync_interval(Duration::from_millis(200)));

    let node1 = PlumtreeStackConfig::new(1u64, addrs[0])
        .with_quic(QuicConfig::insecure_dev())
        .with_plumtree(config.clone())
        .build(NoopDelegate)
        .await
        .unwrap();
    let node2 = PlumtreeStackConfig::new(2u64, addrs[1])
        .with_quic(QuicConfig::insecure_dev())
        .with_plumtree(config)
        .build(NoopDelegate)
        .await
        .unwrap();
    // Sent before the nodes know each other, so only sync can transfer them.
    for _ in 0..MESSAGES {
        node1.broadcast(Bytes::from_static(b"tiny")).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    node1.add_peer(2, addrs[1]);
    node2.add_peer(1, addrs[0]);

    eventually(Duration::from_secs(8), || async {
        node2.plumtree().message_count().await.unwrap() == MESSAGES
    })
    .await
    .expect("sync transfers the messages");
    node1.shutdown().await;
    node2.shutdown().await;
}

/// `record_rtt` (on by default) has to feed the scores that topology repair uses.
#[tokio::test]
async fn stack_records_connection_rtt_for_peer_scoring() {
    install_crypto_provider();
    let ports = allocate_ports(2);
    let addrs: Vec<SocketAddr> = ports
        .iter()
        .map(|p| format!("127.0.0.1:{p}").parse().unwrap())
        .collect();
    let node1 = PlumtreeStackConfig::new(1u64, addrs[0])
        .with_quic(QuicConfig::insecure_dev())
        .build(NoopDelegate)
        .await
        .unwrap();
    let node2 = PlumtreeStackConfig::new(2u64, addrs[1])
        .with_quic(QuicConfig::insecure_dev())
        .build(NoopDelegate)
        .await
        .unwrap();
    node1.add_peer(2, addrs[1]);
    node1
        .broadcast(Bytes::from_static(b"connect"))
        .await
        .unwrap();

    eventually(Duration::from_secs(8), || async {
        let score = node1.plumtree().plumtree().get_peer_score(&2);
        score.is_some_and(|s| s.sample_count > 0)
    })
    .await
    .expect("the RTT of the open connection is recorded");

    node1.shutdown().await;
    node2.shutdown().await;
}

/// The server decides whether a peer may continue from a new address.
#[tokio::test]
async fn migration_setting_is_applied() {
    for (enabled, expected) in [(true, 1), (false, 0)] {
        let mut config = QuicConfig::insecure_dev();
        config.migration.enabled = enabled;
        let (client, server) = quic_pair(config.clone(), config).await;
        let (rx, _handle) = server.start_incoming::<u64>(IncomingConfig::default());
        let frame = encode_plumtree_envelope(&1u64, &PlumtreeMessage::Prune);

        client.send_to(&2, frame.clone()).await.unwrap();
        rx.recv().await.unwrap();

        // The client moves to another port and keeps using the connection.
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        client.endpoint().rebind(socket).unwrap();
        client.send_to(&2, frame).await.unwrap();

        let mut received = 0;
        while let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
            received += 1;
        }
        assert_eq!(received, expected, "migration enabled: {enabled}");
    }
}

/// Discovery that knows no peers up front and announces them later.
struct EventDiscovery {
    events: async_channel::Receiver<DiscoveryEvent<u64>>,
}

impl ClusterDiscovery<u64> for EventDiscovery {
    type Handle = SimpleDiscoveryHandle;

    async fn start(&self) -> (async_channel::Receiver<DiscoveryEvent<u64>>, Self::Handle) {
        let running = Arc::new(std::sync::atomic::AtomicBool::new(true));
        (self.events.clone(), SimpleDiscoveryHandle::new(running))
    }
}

#[tokio::test]
async fn stack_follows_discovery_events() {
    install_crypto_provider();
    let addr: SocketAddr = format!("127.0.0.1:{}", allocate_ports(1)[0])
        .parse()
        .unwrap();
    let peer_addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let (tx, events) = async_channel::bounded(8);

    let stack = PlumtreeStackConfig::new(1u64, addr)
        .with_quic(QuicConfig::insecure_dev())
        .with_discovery(EventDiscovery { events })
        .build(NoopDelegate)
        .await
        .unwrap();

    // Hearing about ourselves is normal for a registry-backed discovery.
    for id in [1, 2] {
        tx.send(DiscoveryEvent::PeerDiscovered {
            id,
            addr: peer_addr,
        })
        .await
        .unwrap();
    }
    eventually(Duration::from_secs(2), || async {
        stack.peer_stats().total() == 1
    })
    .await
    .expect("a discovered peer joins the topology");
    assert_eq!(stack.resolver().peer_ids(), vec![2]);

    tx.send(DiscoveryEvent::PeerLost { id: 2 }).await.unwrap();
    eventually(Duration::from_secs(2), || async {
        stack.peer_stats().total() == 0
    })
    .await
    .expect("a lost peer leaves the topology");
    assert_eq!(stack.resolver().peer_count(), 0);

    stack.shutdown().await;
}
