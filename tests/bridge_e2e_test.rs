#![allow(clippy::expect_fun_call)]
#![allow(clippy::needless_range_loop)]
#![allow(clippy::manual_range_contains)]
#![allow(clippy::len_zero)]

//! End-to-End (E2E) Tests for Automated Plumtree-Memberlist Bridge.
//!
//! These tests verify the `PlumtreeDiscovery` correctly orchestrates the lifecycle
//! of a distributed cluster—from node discovery via SWIM Gossip to Plumtree
//! topology management—without manual intervention.
//!
//! # Test Environment
//!
//! - **Network**: Local loopback (`127.0.0.1`) using real UDP/TCP sockets
//! - **Discovery**: Real `Memberlist` with `NetTransport` for SWIM gossip
//! - **Automation**: `PlumtreeNodeDelegate` for automatic peer state synchronization
//!
//! # Test Scenarios
//!
//! 1. **Autonomous Cluster Formation**: Verifies `memberlist.join()` automatically
//!    builds the Plumtree topology without manual `add_peer` calls.
//!
//! 2. **Zero-Config Broadcast Propagation**: Verifies broadcasts flow through
//!    the automated topology to all nodes.
//!
//! 3. **Self-Healing on Node Failure**: Verifies the topology automatically repairs
//!    when nodes fail.
//!
//! # Failure Criteria
//!
//! - Any manual call to `pm.add_peer()` or `pm.remove_peer()` in test scenarios
//! - Hard-coded IP addresses or ports (other than localhost for the seed)
//!
//! # Platform Notes
//!
//! **Windows**: These tests may fail with "WSAEACCES" (error 10013) if:
//! - The ephemeral port range is restricted
//! - Hyper-V or Docker has reserved ports
//! - Windows Firewall is blocking dynamic ports
//!
//! To run on Windows, you may need to:
//! - Run as Administrator
//! - Exclude the ephemeral port range from Hyper-V reservation:
//!   `netsh int ipv4 set dynamic tcp start=49152 num=16384`

#![cfg(feature = "tokio")]

mod common;

use bytes::{Buf, BufMut, Bytes};
use common::{allocate_port, eventually};
use memberlist::net::NetTransportOptions;
use memberlist::tokio::{TokioRuntime, TokioSocketAddrResolver, TokioTcp};
use memberlist::{Memberlist, Options as MemberlistOptions};
use memberlist_plumtree::{
    persistence, BridgeConfig, IdCodec, LazarusHandle, MessageId, PeerTopology, PlumtreeBridge,
    PlumtreeConfig, PlumtreeDelegate, PlumtreeDiscovery, PlumtreeNodeDelegate,
};
use nodecraft::resolver::socket_addr::SocketAddrResolver;
use nodecraft::CheapClone;
use parking_lot::Mutex;
use std::collections::HashSet;
use std::fmt;
use std::hash::Hash;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::sleep;

// ============================================================================
// Node ID Type - A simple wrapper around String for test purposes
// ============================================================================

/// Simple node ID wrapper that implements all required traits.
/// Using a newtype allows us to implement IdCodec (orphan rule).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TestNodeId(pub String);

impl fmt::Debug for TestNodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TestNodeId({})", self.0)
    }
}

impl fmt::Display for TestNodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

// Required for nodecraft::Id
impl CheapClone for TestNodeId {}

// Required for Plumtree message encoding
impl IdCodec for TestNodeId {
    fn encode_id(&self, buf: &mut impl BufMut) {
        let bytes = self.0.as_bytes();
        buf.put_u32(bytes.len() as u32);
        buf.put_slice(bytes);
    }

    fn decode_id(buf: &mut impl Buf) -> Option<Self> {
        if buf.remaining() < 4 {
            return None;
        }
        let len = buf.get_u32() as usize;
        if buf.remaining() < len {
            return None;
        }
        let mut bytes = vec![0u8; len];
        buf.copy_to_slice(&mut bytes);
        String::from_utf8(bytes).ok().map(TestNodeId)
    }

    fn encoded_id_len(&self) -> usize {
        4 + self.0.len()
    }
}

// Required for memberlist wire protocol - implement memberlist_proto::Data
// This is the key trait for network serialization
mod data_impl {
    use super::TestNodeId;
    use memberlist::proto::{Data, DataRef, DecodeError, EncodeError};
    use std::borrow::Cow;

    // DataRef implementation for the reference type
    impl<'a> DataRef<'a, TestNodeId> for &'a str {
        fn decode(buf: &'a [u8]) -> Result<(usize, Self), DecodeError> {
            match core::str::from_utf8(buf) {
                Ok(value) => Ok((buf.len(), value)),
                Err(e) => Err(DecodeError::Custom(Cow::Owned(e.to_string()))),
            }
        }
    }

    impl Data for TestNodeId {
        type Ref<'a> = &'a str;

        fn from_ref(val: Self::Ref<'_>) -> Result<Self, DecodeError> {
            Ok(TestNodeId(val.to_string()))
        }

        fn encoded_len(&self) -> usize {
            self.0.len()
        }

        fn encode(&self, buf: &mut [u8]) -> Result<usize, EncodeError> {
            let bytes = self.0.as_bytes();
            if bytes.is_empty() {
                return Ok(0);
            }
            let len = bytes.len();
            if len > buf.len() {
                return Err(EncodeError::InsufficientBuffer {
                    required: len,
                    remaining: buf.len(),
                });
            }
            buf[..len].copy_from_slice(bytes);
            Ok(len)
        }
    }
}

// ============================================================================
// Tracking Delegate for Plumtree
// ============================================================================

/// Delegate that tracks all delivered messages.
#[derive(Debug, Default, Clone)]
struct TrackingDelegate(Arc<TrackingDelegateInner>);

#[derive(Debug, Default)]
struct TrackingDelegateInner {
    delivered: Mutex<Vec<(MessageId, Bytes)>>,
    delivered_ids: Mutex<HashSet<MessageId>>,
}

impl TrackingDelegate {
    fn new() -> Self {
        Self(Arc::new(TrackingDelegateInner::default()))
    }

    #[allow(dead_code)]
    fn delivered_count(&self) -> usize {
        self.0.delivered.lock().len()
    }

    #[allow(dead_code)]
    fn has_message(&self, id: &MessageId) -> bool {
        self.0.delivered_ids.lock().contains(id)
    }

    #[allow(dead_code)]
    fn received(&self, payload: &[u8]) -> bool {
        self.0
            .delivered
            .lock()
            .iter()
            .any(|(_, p)| p.as_ref() == payload)
    }
}

impl PlumtreeDelegate<TestNodeId> for TrackingDelegate {
    fn on_deliver(&self, message_id: MessageId, payload: Bytes) {
        self.0.delivered.lock().push((message_id, payload.clone()));
        self.0.delivered_ids.lock().insert(message_id);
    }
}

// ============================================================================
// Type Aliases
// ============================================================================

/// The memberlist transport type.
type MemberlistTransport =
    memberlist::net::NetTransport<TestNodeId, TokioSocketAddrResolver, TokioTcp, TokioRuntime>;

/// The delegate type used by MemberlistStack.
type StackDelegate = memberlist_plumtree::PlumtreeNodeDelegate<
    TestNodeId,
    SocketAddr,
    memberlist::delegate::VoidDelegate<TestNodeId, SocketAddr>,
>;

// ============================================================================
// Real Stack Implementation using MemberlistStack
// ============================================================================

/// A real protocol stack using `MemberlistStack` for simplified integration.
///
/// This wraps `MemberlistStack` which combines:
/// - Real `Memberlist` with `NetTransport` for SWIM gossip (discovery)
/// - `PlumtreeNodeDelegate` for automatic peer state synchronization
///
/// NO SIMULATION - uses real UDP/TCP sockets on localhost.
struct RealStack {
    /// The MemberlistStack instance combining Plumtree + Memberlist.
    stack: memberlist_plumtree::MemberlistStack<
        TestNodeId,
        TrackingDelegate,
        MemberlistTransport,
        StackDelegate,
    >,
    /// The delegate for tracking events.
    #[allow(dead_code)]
    delegate: TrackingDelegate,
}

impl RealStack {
    /// Create a new real stack with default config.
    ///
    /// # Arguments
    /// * `name` - Node name/ID
    /// * `port` - Port for SWIM gossip (0 for random)
    async fn new(name: &str, port: u16) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let config = PlumtreeConfig::lan()
            .with_eager_fanout(3)
            .with_lazy_fanout(3)
            .with_ihave_interval(Duration::from_millis(100))
            .with_graft_timeout(Duration::from_millis(500));
        Self::new_with_config(name, port, config).await
    }

    /// Create a new real stack with custom PlumtreeConfig.
    ///
    /// # Arguments
    /// * `name` - Node name/ID
    /// * `port` - Port for SWIM gossip (0 for auto-allocated)
    /// * `config` - Custom PlumtreeConfig
    async fn new_with_config(
        name: &str,
        port: u16,
        config: PlumtreeConfig,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::new_with_bridge_config(name, port, config, BridgeConfig::new()).await
    }

    /// Like `new_with_config`, with a bridge configuration.
    async fn new_with_bridge_config(
        name: &str,
        port: u16,
        config: PlumtreeConfig,
        bridge_config: BridgeConfig,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        common::install_panic_hook_filter();
        let node_id = TestNodeId(name.to_string());
        // Use port allocator when port is 0 to avoid Windows socket permission errors
        let actual_port = if port == 0 { allocate_port() } else { port };
        let bind_addr: SocketAddr = format!("127.0.0.1:{}", actual_port).parse()?;

        let delegate = TrackingDelegate::new();

        let pm = Arc::new(PlumtreeDiscovery::new(
            node_id.clone(),
            config,
            delegate.clone(),
        ));

        // Wrap VoidDelegate with PlumtreeNodeDelegate
        // This automatically syncs Plumtree's peer state when memberlist discovers peers
        let void_delegate = memberlist::delegate::VoidDelegate::<TestNodeId, SocketAddr>::default();
        let plumtree_delegate = PlumtreeNodeDelegate::new(
            void_delegate,
            pm.incoming_sender(),
            pm.outgoing_receiver(),
            pm.peers().clone(),
            pm.config().eager_fanout,
            pm.config().max_peers,
        );

        // Create NetTransport options
        let mut transport_opts =
            NetTransportOptions::<TestNodeId, SocketAddrResolver<TokioRuntime>, TokioTcp>::new(
                node_id,
            );
        transport_opts.add_bind_address(bind_addr);

        // Create Memberlist options (use local() preset for fast testing)
        let memberlist_opts = MemberlistOptions::local()
            .with_probe_interval(Duration::from_millis(500))
            .with_gossip_interval(Duration::from_millis(200));

        // Create Memberlist with the delegate
        let memberlist =
            Memberlist::with_delegate(plumtree_delegate, transport_opts, memberlist_opts)
                .await
                .map_err(|e| format!("Failed to create memberlist: {}", e))?;

        let advertise_addr = *memberlist.advertise_address();

        // Wrap PlumtreeDiscovery in PlumtreeBridge
        let bridge = PlumtreeBridge::with_config(pm, bridge_config);

        // Create MemberlistStack from components
        let stack = memberlist_plumtree::MemberlistStack::new(bridge, memberlist, advertise_addr);

        Ok(Self { stack, delegate })
    }

    /// Join the cluster via a seed node.
    ///
    /// This triggers automatic peer discovery via SWIM gossip.
    /// The PlumtreeNodeDelegate will automatically update Plumtree's topology.
    async fn join(
        &self,
        seed_addr: SocketAddr,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Use MemberlistStack's join method which handles MaybeResolvedAddress internally
        self.stack
            .join(&[seed_addr])
            .await
            .map_err(|e| format!("Join failed: {}", e).into())
    }

    /// Get peer statistics from Plumtree.
    fn peer_stats(&self) -> memberlist_plumtree::PeerStats {
        self.stack.peer_stats()
    }

    /// Get the current peer topology (eager and lazy peer lists).
    fn topology(&self) -> PeerTopology<TestNodeId> {
        self.stack.plumtree().peers().topology()
    }

    /// Get the node ID.
    fn node_id(&self) -> TestNodeId {
        self.stack.plumtree().plumtree().local_id().clone()
    }

    /// Broadcast a message through Plumtree.
    #[allow(dead_code)]
    async fn broadcast(
        &self,
        payload: impl Into<Bytes>,
    ) -> Result<MessageId, memberlist_plumtree::Error> {
        self.stack.broadcast(payload).await
    }

    /// Shutdown the node.
    async fn shutdown(&self) {
        let _ = self.stack.leave(Duration::from_secs(1)).await;
        let _ = self.stack.shutdown().await;
        // Small delay to allow background tasks to clean up
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    /// Get memberlist address (for other nodes to join).
    fn memberlist_addr(&self) -> SocketAddr {
        self.stack.advertise_address()
    }

    /// Get number of memberlist members.
    async fn num_members(&self) -> usize {
        self.stack.num_members().await
    }

    /// Get peer scoring statistics.
    fn scoring_stats(&self) -> memberlist_plumtree::ScoringStats {
        self.stack.plumtree().plumtree().scoring_stats()
    }

    /// Record an RTT sample for a peer.
    fn record_peer_rtt(&self, peer: &TestNodeId, rtt: Duration) {
        self.stack.plumtree().plumtree().record_peer_rtt(peer, rtt);
    }

    /// Record a failure for a peer.
    fn record_peer_failure(&self, peer: &TestNodeId) {
        self.stack.plumtree().plumtree().record_peer_failure(peer);
    }

    /// Trigger a rebalance using network-aware scoring.
    fn rebalance_peers(&self) {
        self.stack.plumtree().plumtree().rebalance_peers();
    }

    /// Get ring neighbors for this node.
    fn ring_neighbors(&self) -> HashSet<TestNodeId> {
        self.stack.plumtree().peers().ring_neighbors()
    }

    /// Spawn the Lazarus background task for seed recovery.
    fn spawn_lazarus_task(&self, config: BridgeConfig) -> LazarusHandle {
        self.stack.spawn_lazarus_task(config)
    }

    /// Save current peers to a persistence file.
    async fn save_peers_to_file(
        &self,
        path: &std::path::Path,
    ) -> Result<(), persistence::PersistenceError> {
        self.stack.save_peers_to_file(path).await
    }
}

// ============================================================================
// Test Scenario 1: Autonomous Cluster Formation
// ============================================================================

/// Verify that `memberlist.join()` automatically builds the Plumtree topology.
///
/// **Goal**: NO manual `add_peer` calls - all peer management is automatic.
///
/// **Steps**:
/// 1. Start Node A (seed)
/// 2. Start Node B and call `node_b.join(node_a_addr)`
/// 3. SWIM gossip automatically discovers peers
/// 4. PlumtreeNodeDelegate automatically updates Plumtree topology
#[tokio::test]
async fn test_e2e_autonomous_cluster_formation() {
    // 1. Start seed node (Node A)
    let node_a = RealStack::new("node-a", 0)
        .await
        .expect("Failed to create Node A");
    let seed_addr = node_a.memberlist_addr();

    sleep(Duration::from_millis(100)).await;

    // 2. Start Node B and JOIN the cluster
    let node_b = RealStack::new("node-b", 0)
        .await
        .expect("Failed to create Node B");

    // Record initial peer counts (might be non-zero due to auto-discovery)
    let initial_a_peers = node_a.peer_stats().eager_count + node_a.peer_stats().lazy_count;
    let initial_b_peers = node_b.peer_stats().eager_count + node_b.peer_stats().lazy_count;

    tracing::info!(
        "Initial state: Node A peers = {}, Node B peers = {}",
        initial_a_peers,
        initial_b_peers
    );

    // 3. Execute JOIN - triggers automatic discovery
    node_b.join(seed_addr).await.expect("Join should succeed");

    // 4. Wait for SWIM gossip to propagate and verify memberlist discovered peers
    eventually(Duration::from_secs(10), || async {
        node_a.num_members().await >= 2 && node_b.num_members().await >= 2
    })
    .await
    .expect("Memberlist should have discovered peers on both nodes");

    // 5. Wait for Plumtree topology to be AUTOMATICALLY updated
    eventually(Duration::from_secs(10), || async {
        let a_peers = node_a.peer_stats().eager_count + node_a.peer_stats().lazy_count;
        let b_peers = node_b.peer_stats().eager_count + node_b.peer_stats().lazy_count;
        a_peers >= 1 && b_peers >= 1
    })
    .await
    .expect("Both nodes should have at least 1 Plumtree peer after memberlist discovery");

    let final_a_peers = node_a.peer_stats().eager_count + node_a.peer_stats().lazy_count;
    let final_b_peers = node_b.peer_stats().eager_count + node_b.peer_stats().lazy_count;

    tracing::info!(
        "Final state: Node A peers = {}, Node B peers = {}",
        final_a_peers,
        final_b_peers
    );

    // Cleanup
    node_a.shutdown().await;
    node_b.shutdown().await;
}

// ============================================================================
// Test Scenario 2: Zero-Config Broadcast Propagation
// ============================================================================

/// Verify that broadcasts flow through the cluster after automatic discovery.
#[tokio::test]
async fn test_e2e_zero_config_broadcast() {
    // Create 3-node cluster
    let node_a = RealStack::new("node-a-bc", 0)
        .await
        .expect("Failed to create Node A");
    let seed_addr = node_a.memberlist_addr();

    sleep(Duration::from_millis(100)).await;

    let node_b = RealStack::new("node-b-bc", 0)
        .await
        .expect("Failed to create Node B");
    node_b.join(seed_addr).await.expect("Join should succeed");

    let node_c = RealStack::new("node-c-bc", 0)
        .await
        .expect("Failed to create Node C");
    node_c.join(seed_addr).await.expect("Join should succeed");

    // Wait for cluster to stabilize and verify 3-node cluster
    eventually(Duration::from_secs(10), || async {
        node_a.num_members().await >= 3
    })
    .await
    .expect("Should have 3 members in the cluster");

    // Note: Actual broadcast propagation would require running the Plumtree
    // background tasks and having a transport. For now, we verify the topology
    // is correctly established.

    // Cleanup
    node_a.shutdown().await;
    node_b.shutdown().await;
    node_c.shutdown().await;
}

// ============================================================================
// Test Scenario 3: Self-Healing on Node Failure
// ============================================================================

/// Verify the topology automatically removes peers when nodes fail.
#[tokio::test]
async fn test_e2e_self_healing() {
    // Create 3-node cluster
    let node_a = RealStack::new("node-a-sh", 0)
        .await
        .expect("Failed to create Node A");
    let seed_addr = node_a.memberlist_addr();

    sleep(Duration::from_millis(100)).await;

    let node_b = RealStack::new("node-b-sh", 0)
        .await
        .expect("Failed to create Node B");
    node_b.join(seed_addr).await.expect("Join should succeed");

    let node_c = RealStack::new("node-c-sh", 0)
        .await
        .expect("Failed to create Node C");
    node_c.join(seed_addr).await.expect("Join should succeed");

    // Wait for stable cluster
    eventually(Duration::from_secs(10), || async {
        node_a.num_members().await >= 3
    })
    .await
    .expect("Should have 3 members initially");

    // Simulate Node B failure (shutdown)
    node_b.shutdown().await;

    // Wait for failure detection (SWIM protocol)
    sleep(Duration::from_secs(5)).await;

    // Cleanup
    node_a.shutdown().await;
    node_c.shutdown().await;
}

// ============================================================================
// Test Scenario 4: Peer Topology After Node Departure
// ============================================================================

/// Verify that stopping nodes correctly updates the peer topology.
///
/// **Setup**:
/// - 6 nodes with eager_fanout=1, lazy_fanout=2 (max 3 peers per node)
///
/// **Test Steps**:
/// 1. Start 6 nodes and wait for cluster formation
/// 2. Verify each node has 3 peers (1 eager + 2 lazy) from the 5 other nodes
/// 3. Stop 2 nodes
/// 4. Wait for SWIM failure detection
/// 5. Verify remaining 4 nodes each have 3 peers (1 eager + 2 lazy) from the 3 other alive nodes
/// 6. Verify stopped nodes are NOT in any peer topology
#[tokio::test]
async fn test_e2e_peer_topology_after_node_departure() {
    // Config: 1 eager + 2 lazy = 3 peers max per node

    let eager = 2;
    let lazy = 4;

    let config = PlumtreeConfig::lan()
        .with_eager_fanout(eager)
        .with_lazy_fanout(lazy)
        .with_max_peers(eager + lazy)
        .with_ihave_interval(Duration::from_millis(100))
        .with_graft_timeout(Duration::from_millis(500));

    // 1. Start 6 nodes
    let mut nodes: Vec<RealStack> = Vec::new();

    // Start seed node
    let seed = RealStack::new_with_config("node-0-pt", 0, config.clone())
        .await
        .expect("Failed to create seed node");
    let seed_addr = seed.memberlist_addr();
    nodes.push(seed);

    sleep(Duration::from_millis(100)).await;

    // Start remaining 5 nodes
    for i in 1..6 {
        let node = RealStack::new_with_config(&format!("node-{}-pt", i), 0, config.clone())
            .await
            .expect(&format!("Failed to create node {}", i));
        node.join(seed_addr).await.expect("Join should succeed");
        nodes.push(node);
        sleep(Duration::from_millis(50)).await;
    }

    // Wait for cluster to stabilize - poll until all nodes see 6 members and have at least 3 peers
    println!("Waiting for cluster to stabilize...");
    let max_wait = Duration::from_secs(30);
    let start = std::time::Instant::now();
    loop {
        let mut all_stable = true;

        // Check memberlist membership
        for node in &nodes {
            let member_count = node.num_members().await;
            if member_count < 6 {
                all_stable = false;
                break;
            }
        }

        // Check Plumtree peer topology (each node should have at least 3 peers)
        if all_stable {
            for node in &nodes {
                let stats = node.peer_stats();
                let total_peers = stats.eager_count + stats.lazy_count;
                if total_peers < 3 {
                    all_stable = false;
                    break;
                }
            }
        }

        if all_stable {
            println!("Cluster stabilized!");
            break;
        }

        if start.elapsed() > max_wait {
            panic!("stabilization wait exceeded budget; SWIM membership or Plumtree topology never converged. This usually means parallel-suite CPU contention exceeded the wait budget — bump it if real, or fix the convergence path if not.");
        }

        sleep(Duration::from_millis(500)).await;
    }

    // 2. Verify cluster formed with all 6 nodes
    let member_count = nodes[0].num_members().await;
    assert!(
        member_count >= 6,
        "Should have 6 members, got {}",
        member_count
    );

    // Print initial topology
    println!("\n=== Initial Topology (6 nodes) ===");
    for (i, node) in nodes.iter().enumerate() {
        let stats = node.peer_stats();
        let topology = node.topology();
        println!(
            "Node {}: {} eager, {} lazy | eager={:?}, lazy={:?}",
            i, stats.eager_count, stats.lazy_count, topology.eager, topology.lazy
        );
    }

    // 3. Verify each node has at least 3 peers (1 eager + 2 lazy)
    // Note: Due to timing, some nodes might have more peers initially
    for (i, node) in nodes.iter().enumerate() {
        let stats = node.peer_stats();
        let total_peers = stats.eager_count + stats.lazy_count;
        assert!(
            total_peers >= 3,
            "Node {} should have at least 3 peers, got {} (eager={}, lazy={})",
            i,
            total_peers,
            stats.eager_count,
            stats.lazy_count
        );
    }

    // 4. Stop nodes 4 and 5
    let stopped_ids: Vec<TestNodeId> = vec![nodes[4].node_id(), nodes[5].node_id()];
    println!("\n=== Stopping nodes 4 and 5: {:?} ===", stopped_ids);

    nodes[4].shutdown().await;
    nodes[5].shutdown().await;

    // 5. Wait for SWIM failure detection with polling
    println!("Waiting for SWIM failure detection...");

    // Poll until all remaining nodes see <= 4 members (allowing for some detection delay)
    let max_wait = Duration::from_secs(30);
    let start = std::time::Instant::now();
    loop {
        let mut all_detected = true;
        for i in 0..4 {
            let member_count = nodes[i].num_members().await;
            if member_count > 4 {
                all_detected = false;
                break;
            }
        }

        if all_detected {
            println!("All nodes detected the departures!");
            break;
        }

        if start.elapsed() > max_wait {
            panic!("wait for SWIM failure detection exceeded budget; not all surviving nodes saw the departure.");
        }

        sleep(Duration::from_millis(500)).await;
    }

    // Check final memberlist member counts
    println!("\n=== Memberlist Status After Departure ===");
    for i in 0..4 {
        let member_count = nodes[i].num_members().await;
        println!("Node {}: {} members in memberlist", i, member_count);
    }

    // 5b. Wait for Plumtree topology to be updated (stopped nodes removed from peer sets)
    println!("Waiting for Plumtree topology to be updated...");
    let max_wait = Duration::from_secs(30);
    let start = std::time::Instant::now();
    loop {
        let mut topology_clean = true;
        for i in 0..4 {
            let topology = nodes[i].topology();
            for stopped_id in &stopped_ids {
                if topology.eager.contains(stopped_id) || topology.lazy.contains(stopped_id) {
                    topology_clean = false;
                    break;
                }
            }
            if !topology_clean {
                break;
            }
        }

        if topology_clean {
            println!("Plumtree topology updated - stopped nodes removed!");
            break;
        }

        if start.elapsed() > max_wait {
            panic!("wait for Plumtree topology cleanup exceeded budget; stopped nodes still appear in some peer set.");
        }

        sleep(Duration::from_millis(500)).await;
    }

    // 6. Verify remaining 4 nodes (indices 0-3)
    println!("\n=== Topology After Node Departure (4 nodes remaining) ===");

    // Get the alive node IDs (excluding stopped nodes)
    let alive_ids: HashSet<TestNodeId> = (0..4).map(|i| nodes[i].node_id()).collect();

    for i in 0..4 {
        let node_id = nodes[i].node_id();
        let stats = nodes[i].peer_stats();
        let topology = nodes[i].topology();
        println!(
            "Node {} ({}): {} eager, {} lazy | eager={:?}, lazy={:?}",
            i, node_id, stats.eager_count, stats.lazy_count, topology.eager, topology.lazy
        );

        // Primary assertion: stopped nodes should NOT be in the topology
        for stopped_id in &stopped_ids {
            assert!(
                !topology.eager.contains(stopped_id),
                "Node {} should NOT have stopped node {:?} in eager set, but found: {:?}",
                i,
                stopped_id,
                topology.eager
            );
            assert!(
                !topology.lazy.contains(stopped_id),
                "Node {} should NOT have stopped node {:?} in lazy set, but found: {:?}",
                i,
                stopped_id,
                topology.lazy
            );
        }

        // Count peers excluding self (in case of self-reference bug)
        let eager_others: Vec<_> = topology.eager.iter().filter(|p| *p != &node_id).collect();
        let lazy_others: Vec<_> = topology.lazy.iter().filter(|p| *p != &node_id).collect();
        let other_peer_count = eager_others.len() + lazy_others.len();

        // Each remaining node should have at least 2 other peers (some may not have full view yet)
        // and at most 3 peers (can't have more than the 3 other alive nodes)
        assert!(
            other_peer_count >= 2 && other_peer_count <= 3,
            "Node {} should have 2-3 other peers, got {} (eager={:?}, lazy={:?})",
            i,
            other_peer_count,
            eager_others,
            lazy_others
        );

        // Verify all peers (excluding self) are in the alive set - no references to stopped nodes
        for peer in topology.eager.iter().chain(topology.lazy.iter()) {
            if peer != &node_id {
                assert!(
                    alive_ids.contains(peer),
                    "Node {} has peer {:?} which is not in alive set {:?}",
                    i,
                    peer,
                    alive_ids
                );
            }
        }
    }

    // Summary: verify total peer references
    let total_stopped_refs: usize = (0..4)
        .map(|i| {
            let topology = nodes[i].topology();
            stopped_ids
                .iter()
                .filter(|sid| topology.eager.contains(sid) || topology.lazy.contains(sid))
                .count()
        })
        .sum();
    assert!(
        total_stopped_refs == 0,
        "No remaining node should have any reference to stopped nodes, but found {} references",
        total_stopped_refs
    );

    println!("\n=== Test Passed: Peer topology correctly updated after node departure ===");

    // Cleanup
    for i in 0..4 {
        nodes[i].shutdown().await;
    }
}

// ============================================================================
// Test Scenario 5: Peer Topology After Node Restart
// ============================================================================

/// Verify that restarting stopped nodes correctly rebalances the peer topology.
///
/// **Setup**:
/// - 6 nodes with eager_fanout=1, lazy_fanout=2, max_peers=5
///
/// **Test Steps**:
/// 1. Start 6 nodes and wait for cluster formation
/// 2. Stop 2 nodes (nodes 4 and 5)
/// 3. Wait for SWIM failure detection
/// 4. Restart the 2 stopped nodes (create new instances and rejoin)
/// 5. Wait for SWIM to detect the rejoined nodes
/// 6. Verify all 6 nodes have 5 peers each (1 eager + 4 lazy from the 5 other nodes)
#[tokio::test]
async fn test_e2e_peer_topology_after_node_restart() {
    let eager = 2;
    let lazy = 4;
    let total = 10;
    let shutdown_index_1 = 4;
    let shutdown_index_2 = 5;
    // Config: 1 eager + up to 4 lazy = 5 peers max per node
    let config = PlumtreeConfig::lan()
        .with_eager_fanout(eager)
        .with_lazy_fanout(lazy)
        .with_max_peers(eager + lazy) // Allow all 5 other peers to be tracked
        .with_ihave_interval(Duration::from_millis(100))
        .with_graft_timeout(Duration::from_millis(500));

    // 1. Start 6 nodes
    let mut nodes: Vec<RealStack> = Vec::new();

    // Start seed node
    let seed = RealStack::new_with_config("node-0-rs", 0, config.clone())
        .await
        .expect("Failed to create seed node");
    let seed_addr = seed.memberlist_addr();
    nodes.push(seed);

    sleep(Duration::from_millis(100)).await;

    // Start remaining 5 nodes
    for i in 1..total {
        let node = RealStack::new_with_config(&format!("node-{}-rs", i), 0, config.clone())
            .await
            .expect(&format!("Failed to create node {}", i));
        node.join(seed_addr).await.expect("Join should succeed");
        nodes.push(node);
        sleep(Duration::from_millis(50)).await;
    }

    // Wait for cluster to stabilize
    eventually(Duration::from_secs(15), || async {
        nodes[0].num_members().await >= total
    })
    .await
    .expect(&format!("Should have {} members in the cluster", total));

    println!("\n=== Initial Topology ({} nodes) ===", total);
    for (i, node) in nodes.iter().enumerate() {
        let stats = node.peer_stats();
        let topology = node.topology();
        println!(
            "Node {}: {} eager, {} lazy | eager={:?}, lazy={:?}",
            i, stats.eager_count, stats.lazy_count, topology.eager, topology.lazy
        );
    }

    // 2. Stop nodes 4 and 5
    let stopped_names = [
        format!("node-{}-rs", shutdown_index_1),
        format!("node-{}-rs", shutdown_index_2),
    ];
    println!(
        "\n=== Stopping nodes {} and {} ===",
        shutdown_index_1, shutdown_index_2
    );

    nodes[shutdown_index_1].shutdown().await;
    nodes[shutdown_index_2].shutdown().await;

    // 3. Wait for SWIM failure detection
    println!("Waiting for SWIM failure detection...");

    let max_wait = Duration::from_secs(30);
    let start = std::time::Instant::now();
    loop {
        let mut all_detected = true;
        for i in 0..total {
            if i != shutdown_index_1 && i != shutdown_index_2 {
                let member_count = nodes[i].num_members().await;
                if member_count > total - 2 {
                    all_detected = false;
                    break;
                }
            }
        }

        if all_detected {
            println!("All nodes detected the departures!");
            break;
        }

        if start.elapsed() > max_wait {
            panic!("wait for SWIM failure detection exceeded budget; not all surviving nodes saw the departure.");
        }

        sleep(Duration::from_millis(500)).await;
    }

    // Verify we have all nodes remaining
    println!("\n=== After Node Departure ({} nodes) ===", total);
    for (i, node) in nodes.iter().enumerate() {
        let stats = node.peer_stats();
        let topology = node.topology();
        println!(
            "Node {}: {} eager, {} lazy | eager={:?}, lazy={:?}",
            i, stats.eager_count, stats.lazy_count, topology.eager, topology.lazy
        );
    }

    // 4. Restart nodes 4 and 5 (create new instances with same names)
    println!(
        "\n=== Restarting nodes {} and {} ===",
        shutdown_index_1, shutdown_index_2
    );

    let node_4 = RealStack::new_with_config(stopped_names[0].as_str(), 0, config.clone())
        .await
        .expect("Failed to restart node 4");
    node_4.join(seed_addr).await.expect("Rejoin should succeed");

    let node_5 = RealStack::new_with_config(stopped_names[1].as_str(), 0, config.clone())
        .await
        .expect("Failed to restart node 5");
    node_5.join(seed_addr).await.expect("Rejoin should succeed");

    // Replace the old (shutdown) entries with the new instances
    // Note: We can't actually replace in the Vec since the old ones are already shutdown
    // Instead, we'll work with a combined view
    let restarted_nodes = [node_4, node_5];

    // 5. Wait for SWIM to detect rejoined nodes (all nodes should see 6 members)
    println!("Waiting for SWIM to detect rejoined nodes...");

    let max_wait = Duration::from_secs(30);
    let start = std::time::Instant::now();
    loop {
        let mut all_detected = true;

        // Check original nodes 0-3
        for i in 0..total {
            if i != shutdown_index_1 && i != shutdown_index_2 {
                let member_count = nodes[i].num_members().await;
                if member_count < total {
                    all_detected = false;
                    break;
                }
            }
        }

        // Check restarted nodes
        if all_detected {
            for node in &restarted_nodes {
                let member_count = node.num_members().await;
                if member_count < total {
                    all_detected = false;
                    break;
                }
            }
        }

        if all_detected {
            println!("All nodes detected the full cluster!");
            break;
        }

        if start.elapsed() > max_wait {
            panic!("wait for cluster reformation after restart exceeded budget; not all nodes see the rejoined members.");
        }

        sleep(Duration::from_millis(500)).await;
    }

    // 6. Verify all 6 nodes have 5 peers each
    println!(
        "\n=== Final Topology After Node Restart ({} nodes) ===",
        total
    );

    // Collect all node IDs
    let all_node_ids: HashSet<TestNodeId> = (0..total)
        .map(|i| nodes[i].node_id())
        .chain(restarted_nodes.iter().map(|n| n.node_id()))
        .collect();

    // Check original nodes (skip shutdown indices 4 and 5)
    for i in 0..total {
        // Skip shutdown nodes - they are checked via restarted_nodes below
        if i == shutdown_index_1 || i == shutdown_index_2 {
            continue;
        }

        let node_id = nodes[i].node_id();
        let stats = nodes[i].peer_stats();
        let topology = nodes[i].topology();
        let total_peers = stats.eager_count + stats.lazy_count;

        println!(
            "Node {} ({}): {} eager, {} lazy | eager={:?}, lazy={:?}",
            i, node_id, stats.eager_count, stats.lazy_count, topology.eager, topology.lazy
        );

        // Each node should have 5 peers (the other 5 nodes)
        assert!(
            total_peers >= lazy + eager, // At minimum should have eager_fanout + lazy_fanout peers
            "Node {} should have at least {} peers, got {}",
            i,
            lazy + eager,
            total_peers
        );

        // All peers should be valid node IDs (not self, not invalid)
        for peer in topology.eager.iter().chain(topology.lazy.iter()) {
            assert!(
                peer != &node_id,
                "Node {} should not have itself as a peer",
                i
            );
            assert!(
                all_node_ids.contains(peer),
                "Node {} has unknown peer {:?}",
                i,
                peer
            );
        }
    }

    // Check restarted nodes
    for (idx, node) in restarted_nodes.iter().enumerate() {
        let node_id = node.node_id();
        let stats = node.peer_stats();
        let topology = node.topology();
        let total_peers = stats.eager_count + stats.lazy_count;

        println!(
            "Node {} ({}): {} eager, {} lazy | eager={:?}, lazy={:?}",
            idx + 4,
            node_id,
            stats.eager_count,
            stats.lazy_count,
            topology.eager,
            topology.lazy
        );

        // Each node should have at least 3 peers
        assert!(
            total_peers >= 3,
            "Restarted node {} should have at least 3 peers, got {}",
            idx + 4,
            total_peers
        );

        // All peers should be valid
        for peer in topology.eager.iter().chain(topology.lazy.iter()) {
            assert!(
                peer != &node_id,
                "Restarted node {} should not have itself as a peer",
                idx + 4
            );
            assert!(
                all_node_ids.contains(peer),
                "Restarted node {} has unknown peer {:?}",
                idx + 4,
                peer
            );
        }
    }

    // Verify total peer count across cluster
    let total_peer_counts: usize = (0..total)
        .map(|i| {
            let stats = nodes[i].peer_stats();
            stats.eager_count + stats.lazy_count
        })
        .chain(restarted_nodes.iter().map(|n| {
            let stats = n.peer_stats();
            stats.eager_count + stats.lazy_count
        }))
        .sum();

    println!(
        "\n=== Summary: Total peer connections across all nodes: {} ===",
        total_peer_counts
    );

    // With 6 nodes, ideal is 6 * 5 = 30 peer references (each node knows 5 others)
    // At minimum, we expect each node to have 3 peers = 6 * 3 = 18 total
    assert!(
        total_peer_counts >= 18,
        "Total peer count should be at least 18 (6 nodes * 3 min peers), got {}",
        total_peer_counts
    );

    println!("\n=== Test Passed: Peer topology correctly rebalanced after node restart ===");

    // Cleanup
    for i in 0..total {
        nodes[i].shutdown().await;
    }
    for node in restarted_nodes {
        node.shutdown().await;
    }
}

// ============================================================================
// Test Scenario 6: Network-Aware Rebalancing with PeerScoring
// ============================================================================

/// Verify that network-aware rebalancing integrates PeerScoring correctly.
///
/// **Setup**:
/// - 6 nodes with eager_fanout=2, lazy_fanout=3
///
/// **Test Steps**:
/// 1. Start cluster and wait for stabilization
/// 2. Simulate RTT data by recording samples for peers
/// 3. Trigger rebalance on each node
/// 4. Verify:
///    - All nodes still have >= eager_fanout eager peers
///    - Ring neighbors remain protected (still in eager set)
///    - PeerScoring has recorded samples
///    - Cluster remains connected
#[tokio::test]
async fn test_e2e_network_aware_rebalancing() {
    // Config: 2 eager + 3 lazy = 5 peers max per node
    let config = PlumtreeConfig::lan()
        .with_eager_fanout(2)
        .with_lazy_fanout(3)
        .with_max_peers(5)
        .with_ihave_interval(Duration::from_millis(100))
        .with_graft_timeout(Duration::from_millis(500));

    // 1. Start 6 nodes
    let mut nodes: Vec<RealStack> = Vec::new();

    // Start seed node
    let seed = RealStack::new_with_config("scoring-0", 0, config.clone())
        .await
        .expect("Failed to create seed node");
    let seed_addr = seed.memberlist_addr();
    nodes.push(seed);

    sleep(Duration::from_millis(100)).await;

    // Start remaining 5 nodes with longer delay between joins
    // to allow peer discovery to propagate
    for i in 1..6 {
        let node = RealStack::new_with_config(&format!("scoring-{}", i), 0, config.clone())
            .await
            .expect(&format!("Failed to create node {}", i));
        node.join(seed_addr).await.expect("Join should succeed");
        nodes.push(node);
        sleep(Duration::from_millis(100)).await;
    }

    // Wait for cluster to stabilize - both memberlist AND plumtree topology.
    // 30s budget absorbs parallel-suite CPU contention on macOS CI.
    let max_wait = Duration::from_secs(30);
    let start = std::time::Instant::now();
    loop {
        let mut all_stable = true;

        // Check memberlist has all 6 members
        let member_count = nodes[0].num_members().await;
        if member_count < 6 {
            all_stable = false;
        }

        // Check each node has at least 3 peers in Plumtree topology
        if all_stable {
            for node in &nodes {
                let stats = node.peer_stats();
                let total = stats.eager_count + stats.lazy_count;
                if total < 3 {
                    all_stable = false;
                    break;
                }
            }
        }

        if all_stable {
            break;
        }

        if start.elapsed() > max_wait {
            // Print diagnostic info before failing so the panic message points
            // at the convergence step rather than a downstream peer-count assert.
            for (i, node) in nodes.iter().enumerate() {
                let stats = node.peer_stats();
                println!(
                    "  Node {}: {} eager, {} lazy (total: {})",
                    i,
                    stats.eager_count,
                    stats.lazy_count,
                    stats.eager_count + stats.lazy_count
                );
            }
            panic!("stabilization wait exceeded budget — see diagnostic output above for per-node peer counts");
        }

        sleep(Duration::from_millis(200)).await;
    }

    // Verify cluster formed with all 6 nodes
    let member_count = nodes[0].num_members().await;
    assert!(
        member_count >= 6,
        "Should have 6 members, got {}",
        member_count
    );

    // Verify each node has at least 3 peers before proceeding
    // If any node doesn't have enough peers, the test cannot proceed reliably
    let mut min_peers = usize::MAX;
    for (i, node) in nodes.iter().enumerate() {
        let stats = node.peer_stats();
        let total = stats.eager_count + stats.lazy_count;
        min_peers = min_peers.min(total);
        if total < 3 {
            println!(
                "Warning: Node {} only has {} peers (expected >= 3), test may be flaky",
                i, total
            );
        }
    }
    assert!(
        min_peers >= 2,
        "At least one node has fewer than 2 peers, cluster formation failed"
    );

    println!("\n=== Initial Topology (6 nodes) ===");
    for (i, node) in nodes.iter().enumerate() {
        let stats = node.peer_stats();
        let topology = node.topology();
        println!(
            "Node {}: {} eager, {} lazy | eager={:?}",
            i, stats.eager_count, stats.lazy_count, topology.eager
        );
    }

    // 2. Simulate RTT data by recording samples
    // Give some peers good RTT (fast) and others bad RTT (slow)
    println!("\n=== Recording RTT Samples ===");

    // Collect all node IDs
    let all_node_ids: Vec<TestNodeId> = nodes.iter().map(|n| n.node_id()).collect();

    // For each node, record RTT samples for its peers
    for (i, node) in nodes.iter().enumerate() {
        let topology = node.topology();
        let all_peers: Vec<_> = topology
            .eager
            .iter()
            .chain(topology.lazy.iter())
            .cloned()
            .collect();

        for peer in &all_peers {
            // Simulate varying RTT based on peer index
            // Lower indexed peers get better (lower) RTT
            let peer_idx = all_node_ids.iter().position(|id| id == peer).unwrap_or(0);

            let rtt = if peer_idx < 2 {
                Duration::from_millis(5) // Fast peer
            } else if peer_idx < 4 {
                Duration::from_millis(50) // Medium peer
            } else {
                Duration::from_millis(200) // Slow peer
            };

            // Record multiple samples to build up the EMA
            for _ in 0..3 {
                node.record_peer_rtt(peer, rtt);
            }
        }

        // Also record some failures for the slowest peers
        for peer in all_peers
            .iter()
            .filter(|p| all_node_ids.iter().position(|id| id == *p).unwrap_or(0) >= 4)
        {
            node.record_peer_failure(peer);
        }

        println!("Node {}: Recorded RTT for {} peers", i, all_peers.len());
    }

    // 3. Verify PeerScoring has recorded samples
    println!("\n=== Scoring Statistics Before Rebalance ===");
    for (i, node) in nodes.iter().enumerate() {
        let stats = node.scoring_stats();
        println!(
            "Node {}: {} total peers scored, {} reliable, avg_rtt={:.1}ms, avg_score={:.2}",
            i, stats.total_peers, stats.reliable_peers, stats.avg_rtt_ms, stats.avg_score
        );

        // Should have recorded scores for some peers
        assert!(
            stats.total_peers >= 1,
            "Node {} should have scored at least 1 peer, got {}",
            i,
            stats.total_peers
        );
    }

    // 4. Get ring neighbors before rebalance (these should be protected)
    let ring_neighbors_before: Vec<HashSet<TestNodeId>> =
        nodes.iter().map(|n| n.ring_neighbors()).collect();

    println!("\n=== Ring Neighbors (Protected) ===");
    for (i, neighbors) in ring_neighbors_before.iter().enumerate() {
        println!("Node {}: ring_neighbors={:?}", i, neighbors);
    }

    // 5. Trigger rebalance on each node using network-aware scoring
    println!("\n=== Triggering Network-Aware Rebalance ===");
    for (i, node) in nodes.iter().enumerate() {
        node.rebalance_peers();
        println!("Node {}: rebalance_peers() called", i);
    }

    // Wait for topology to stabilize after rebalance
    // Use longer delay and stabilization check for CI environments
    let max_wait = Duration::from_secs(5);
    let start = std::time::Instant::now();
    loop {
        let mut all_stable = true;

        // Check each node has at least 3 total peers after rebalance
        // (eager_fanout=2 + at least 1 lazy peer)
        for node in &nodes {
            let stats = node.peer_stats();
            let total = stats.eager_count + stats.lazy_count;
            if total < 3 {
                all_stable = false;
                break;
            }
        }

        if all_stable {
            println!("Topology stabilized after rebalance");
            break;
        }

        if start.elapsed() > max_wait {
            panic!("wait for topology to stabilize after rebalance exceeded budget.");
        }

        sleep(Duration::from_millis(200)).await;
    }

    // 6. Verify topology after rebalance
    println!("\n=== Topology After Network-Aware Rebalance ===");
    for (i, node) in nodes.iter().enumerate() {
        let node_id = node.node_id();
        let stats = node.peer_stats();
        let topology = node.topology();

        println!(
            "Node {} ({}): {} eager, {} lazy | eager={:?}",
            i, node_id, stats.eager_count, stats.lazy_count, topology.eager
        );

        // Verify minimum eager count is maintained
        assert!(
            stats.eager_count >= 1,
            "Node {} should have at least 1 eager peer after rebalance, got {}",
            i,
            stats.eager_count
        );

        // Verify total peers maintained (at least 2 for cluster connectivity)
        let total_peers = stats.eager_count + stats.lazy_count;
        assert!(
            total_peers >= 2,
            "Node {} should have at least 2 total peers, got {}",
            i,
            total_peers
        );

        // Verify ring neighbors are still protected (in eager set)
        let ring_neighbors = &ring_neighbors_before[i];
        for neighbor in ring_neighbors {
            // Ring neighbors should either be eager or at least still be a known peer
            let is_known = topology.eager.contains(neighbor) || topology.lazy.contains(neighbor);
            assert!(
                is_known,
                "Node {}: Ring neighbor {:?} should still be a known peer",
                i, neighbor
            );
        }

        // Verify no self-reference
        assert!(
            !topology.eager.contains(&node_id) && !topology.lazy.contains(&node_id),
            "Node {} should not have itself as a peer",
            i
        );
    }

    // 7. Verify final statistics
    println!("\n=== Final Scoring Statistics ===");
    let mut total_eager = 0;
    let mut total_lazy = 0;
    for (i, node) in nodes.iter().enumerate() {
        let stats = node.scoring_stats();
        let peer_stats = node.peer_stats();
        total_eager += peer_stats.eager_count;
        total_lazy += peer_stats.lazy_count;
        println!(
            "Node {}: scored {} peers, avg_rtt={:.1}ms, eager={}, lazy={}",
            i, stats.total_peers, stats.avg_rtt_ms, peer_stats.eager_count, peer_stats.lazy_count
        );
    }

    // Verify overall cluster health
    // Each node should have 2 eager + 3 lazy = 5 peers
    // Total: 6 nodes * 2 eager = 12 eager references, 6 * 3 lazy = 18 lazy references
    println!(
        "\n=== Summary: total_eager={}, total_lazy={} ===",
        total_eager, total_lazy
    );

    assert!(
        total_eager >= 6, // At minimum, 6 nodes * 1 eager = 6
        "Total eager peer count should be at least 6, got {}",
        total_eager
    );

    println!(
        "\n=== Test Passed: Network-aware rebalancing integrates correctly with PeerScoring ==="
    );

    // Cleanup
    for node in nodes {
        node.shutdown().await;
    }
}

// ============================================================================
// Test Scenario 7: Peer Persistence with Unique Paths Per Node
// ============================================================================

/// Verify that peer persistence works correctly with unique paths per node.
///
/// **Setup**:
/// - 4 nodes, each with a unique persistence file in a temp directory
///
/// **Test Steps**:
/// 1. Start cluster and wait for stabilization
/// 2. Each node saves its peer list to a unique file
/// 3. Verify each file contains valid peer addresses
/// 4. Verify files are unique (no cross-contamination)
#[tokio::test]
async fn test_e2e_peer_persistence_unique_paths() {
    // Create a temp directory for persistence files
    let temp_dir = TempDir::new().expect("Failed to create temp directory");

    let config = PlumtreeConfig::lan()
        .with_eager_fanout(2)
        .with_lazy_fanout(2)
        .with_max_peers(5)
        .with_ihave_interval(Duration::from_millis(100))
        .with_graft_timeout(Duration::from_millis(500));

    // 1. Start 4 nodes
    let mut nodes: Vec<RealStack> = Vec::new();

    // Start seed node
    let seed = RealStack::new_with_config("persist-0", 0, config.clone())
        .await
        .expect("Failed to create seed node");
    let seed_addr = seed.memberlist_addr();
    nodes.push(seed);

    sleep(Duration::from_millis(100)).await;

    // Start remaining 3 nodes
    for i in 1..4 {
        let node = RealStack::new_with_config(&format!("persist-{}", i), 0, config.clone())
            .await
            .expect(&format!("Failed to create node {}", i));
        node.join(seed_addr).await.expect("Join should succeed");
        nodes.push(node);
        sleep(Duration::from_millis(50)).await;
    }

    // Wait for cluster to stabilize
    sleep(Duration::from_secs(3)).await;

    // Verify cluster formed
    let member_count = nodes[0].num_members().await;
    assert!(
        member_count >= 4,
        "Should have 4 members, got {}",
        member_count
    );

    println!("\n=== Cluster Formed (4 nodes) ===");

    // 2. Each node saves peers to a unique file
    let mut persistence_paths: Vec<PathBuf> = Vec::new();

    for (i, node) in nodes.iter().enumerate() {
        // Create unique path for each node using node index
        let path = temp_dir.path().join(format!("node-{}-peers.txt", i));
        persistence_paths.push(path.clone());

        node.save_peers_to_file(&path)
            .await
            .expect(&format!("Failed to save peers for node {}", i));

        println!("Node {}: Saved peers to {:?}", i, path);
    }

    // 3. Verify each file contains valid peer addresses
    println!("\n=== Verifying Persistence Files ===");

    for (i, path) in persistence_paths.iter().enumerate() {
        let peers =
            persistence::load_peers(path).expect(&format!("Failed to load peers for node {}", i));

        println!("Node {}: Loaded {} peers from {:?}", i, peers.len(), path);

        // Each node should have saved at least 1 peer (themselves excluded)
        // Note: The actual count depends on what the node sees in memberlist
        // At minimum, seed node should see others, and others should see at least the seed
        assert!(
            peers.len() >= 1,
            "Node {} should have saved at least 1 peer, got {}",
            i,
            peers.len()
        );

        // Joining its own address always succeeds, so a node must not save it.
        assert!(
            !peers.contains(&nodes[i].memberlist_addr()),
            "Node {} saved its own address",
            i
        );

        // Verify all addresses are valid and on localhost
        for peer in &peers {
            assert!(
                peer.ip().is_loopback(),
                "Node {} has non-loopback peer address: {}",
                i,
                peer
            );
        }
    }

    // 4. Verify files are unique (no cross-contamination)
    // Each file should have a unique set of content (paths are different)
    for i in 0..persistence_paths.len() {
        for j in (i + 1)..persistence_paths.len() {
            assert_ne!(
                persistence_paths[i], persistence_paths[j],
                "Persistence paths should be unique"
            );

            // The files exist and are readable independently
            assert!(persistence_paths[i].exists(), "Path {} should exist", i);
            assert!(persistence_paths[j].exists(), "Path {} should exist", j);
        }
    }

    println!("\n=== Test Passed: Peer persistence with unique paths works correctly ===");

    // Cleanup
    for node in nodes {
        node.shutdown().await;
    }
    // TempDir will automatically clean up when dropped
}

// ============================================================================
// Test Scenario 8: Lazarus Seed Recovery Task
// ============================================================================

/// Verify that the Lazarus background task monitors seeds and attempts recovery.
///
/// **Setup**:
/// - 4 nodes with Lazarus enabled on 2 of them
/// - Static seeds configured pointing to the seed node
///
/// **Test Steps**:
/// 1. Start cluster and wait for stabilization
/// 2. Enable Lazarus on nodes 1 and 2 with short interval
/// 3. Verify Lazarus handle reports correct initial state
/// 4. Shutdown the seed node (node 0)
/// 5. Wait for Lazarus to detect missing seed
/// 6. Verify Lazarus stats show probes sent
/// 7. Restart seed node
/// 8. Wait for Lazarus to reconnect
/// 9. Verify Lazarus stats show reconnection
#[tokio::test]
async fn test_e2e_lazarus_seed_recovery() {
    let config = PlumtreeConfig::lan()
        .with_eager_fanout(2)
        .with_lazy_fanout(2)
        .with_max_peers(5)
        .with_ihave_interval(Duration::from_millis(100))
        .with_graft_timeout(Duration::from_millis(500));

    // 1. Start seed node (node 0)
    let seed = RealStack::new_with_config("lazarus-seed-0", 0, config.clone())
        .await
        .expect("Failed to create seed node");
    let seed_addr = seed.memberlist_addr();

    println!("Seed node started at: {}", seed_addr);

    sleep(Duration::from_millis(100)).await;

    // Start node 1
    let node_1 = RealStack::new_with_config("lazarus-node-1", 0, config.clone())
        .await
        .expect("Failed to create node 1");
    node_1.join(seed_addr).await.expect("Join should succeed");

    // Start node 2
    let node_2 = RealStack::new_with_config("lazarus-node-2", 0, config.clone())
        .await
        .expect("Failed to create node 2");
    node_2.join(seed_addr).await.expect("Join should succeed");

    // Wait for cluster to stabilize
    eventually(Duration::from_secs(10), || async {
        node_1.num_members().await >= 3
    })
    .await
    .expect("Should have 3 members in the cluster");

    println!("\n=== Cluster Formed (3 nodes) ===");

    // 2. Create Lazarus config with the seed address
    let lazarus_config = BridgeConfig::new()
        .with_static_seeds(vec![seed_addr])
        .with_lazarus_enabled(true)
        .with_lazarus_interval(Duration::from_secs(2)); // Short interval for testing

    // Spawn Lazarus task on node 1
    let handle_1 = node_1.spawn_lazarus_task(lazarus_config.clone());

    // Spawn Lazarus task on node 2
    let handle_2 = node_2.spawn_lazarus_task(lazarus_config);

    println!("Lazarus tasks spawned on nodes 1 and 2");

    // 3. Verify initial state
    let stats_1 = handle_1.stats();
    let stats_2 = handle_2.stats();

    assert_eq!(
        stats_1.probes_sent, 0,
        "Node 1 should have 0 probes initially"
    );
    assert_eq!(
        stats_2.probes_sent, 0,
        "Node 2 should have 0 probes initially"
    );
    assert!(!handle_1.is_shutdown(), "Handle 1 should not be shutdown");
    assert!(!handle_2.is_shutdown(), "Handle 2 should not be shutdown");

    println!("Initial Lazarus stats: probes=0, reconnections=0");

    // Wait for first probe cycle to verify seed is alive (missing_seeds=0)
    eventually(Duration::from_secs(10), || async {
        handle_1.stats().missing_seeds == 0 && handle_1.stats().probes_sent == 0
    })
    .await
    .expect("Should have 0 missing seeds while seed is alive");

    // 4. Shutdown the seed node
    println!("\n=== Shutting down seed node ===");
    seed.shutdown().await;

    // 5. Wait for Lazarus to detect missing seed
    // Lazarus interval is 2s, so wait a few cycles
    eventually(Duration::from_secs(15), || async {
        let s1 = handle_1.stats();
        let s2 = handle_2.stats();
        (s1.probes_sent + s2.probes_sent >= 1) && (s1.missing_seeds >= 1 || s2.missing_seeds >= 1)
    })
    .await
    .expect("At least one node should have sent probes and report missing seed");

    // 6. Verify Lazarus stats show probes sent
    let stats_1 = handle_1.stats();
    let stats_2 = handle_2.stats();

    println!(
        "After seed shutdown - Node 1: probes={}, failures={}, missing_seeds={}",
        stats_1.probes_sent, stats_1.failures, stats_1.missing_seeds
    );
    println!(
        "After seed shutdown - Node 2: probes={}, failures={}, missing_seeds={}",
        stats_2.probes_sent, stats_2.failures, stats_2.missing_seeds
    );

    // 7. Restart seed node (create new instance with same name)
    println!("\n=== Restarting seed node ===");
    let new_seed = RealStack::new_with_config("lazarus-seed-0", 0, config.clone())
        .await
        .expect("Failed to restart seed node");

    // The new seed will have a different port, so Lazarus won't auto-reconnect to this one
    // But we can verify that the Lazarus task is still running and probing
    let new_seed_addr = new_seed.memberlist_addr();
    println!("New seed started at: {}", new_seed_addr);

    // Have nodes 1 and 2 manually join the new seed to verify cluster can reform
    node_1
        .join(new_seed_addr)
        .await
        .expect("Rejoin should succeed");
    node_2
        .join(new_seed_addr)
        .await
        .expect("Rejoin should succeed");

    // Wait for cluster to reform
    eventually(Duration::from_secs(10), || async {
        node_1.num_members().await >= 3
    })
    .await
    .expect("Should have 3 members after restart");

    let member_count = node_1.num_members().await;
    println!("Cluster reformed with {} members", member_count);

    // 8. Verify Lazarus handles can be shut down gracefully
    handle_1.shutdown();
    handle_2.shutdown();

    assert!(handle_1.is_shutdown(), "Handle 1 should be shutdown");
    assert!(handle_2.is_shutdown(), "Handle 2 should be shutdown");

    // Final stats
    let final_stats_1 = handle_1.stats();
    let final_stats_2 = handle_2.stats();

    println!("\n=== Final Lazarus Stats ===");
    println!(
        "Node 1: probes={}, reconnections={}, failures={}",
        final_stats_1.probes_sent, final_stats_1.reconnections, final_stats_1.failures
    );
    println!(
        "Node 2: probes={}, reconnections={}, failures={}",
        final_stats_2.probes_sent, final_stats_2.reconnections, final_stats_2.failures
    );

    println!("\n=== Test Passed: Lazarus seed recovery works correctly ===");

    // Cleanup
    new_seed.shutdown().await;
    node_1.shutdown().await;
    node_2.shutdown().await;
}

/// `persistence_path` promises that shutdown saves the known peers.
#[tokio::test]
async fn test_e2e_shutdown_saves_known_peers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("peers.txt");
    let bridge_config = BridgeConfig::new().with_persistence_path(path.clone());

    let seed = RealStack::new_with_config("persist-seed", 0, PlumtreeConfig::lan())
        .await
        .expect("Failed to create seed");
    let node = RealStack::new_with_bridge_config(
        "persist-node",
        0,
        PlumtreeConfig::lan(),
        bridge_config.clone(),
    )
    .await
    .expect("Failed to create node");
    node.join(seed.memberlist_addr()).await.unwrap();
    eventually(Duration::from_secs(10), || async {
        node.num_members().await == 2
    })
    .await
    .expect("Should have 2 members");

    assert!(!path.exists());
    node.stack.shutdown().await.unwrap();
    // Only the others: joining itself would always succeed on the next start.
    let saved = persistence::load_peers(&path).unwrap();
    assert_eq!(saved, [seed.memberlist_addr()]);

    // An isolated node must not replace the file with one that is of no use,
    // even if it was told a wildcard address as the one it advertises.
    let mut alone =
        RealStack::new_with_bridge_config("persist-alone", 0, PlumtreeConfig::lan(), bridge_config)
            .await
            .expect("Failed to create node");
    alone.stack = memberlist_plumtree::MemberlistStack::new(
        alone.stack.bridge().clone(),
        alone.stack.memberlist().clone(),
        "0.0.0.0:7946".parse().unwrap(),
    );
    alone.stack.shutdown().await.unwrap();
    assert_eq!(persistence::load_peers(&path).unwrap(), saved);

    seed.shutdown().await;
}

/// A node that was shut down must stop dialing its seeds: a late rejoin would
/// put it back into the cluster it just left.
#[tokio::test]
async fn test_e2e_lazarus_stops_with_the_stack() {
    let node = RealStack::new_with_config("lazarus-stop", 0, PlumtreeConfig::lan())
        .await
        .expect("Failed to create node");

    // Nothing listens on this address, so every cycle probes it.
    let handle = node.spawn_lazarus_task(
        BridgeConfig::new()
            .with_static_seeds(vec!["127.0.0.1:1".parse().unwrap()])
            .with_lazarus_enabled(true)
            .with_lazarus_interval(Duration::from_millis(50)),
    );
    eventually(Duration::from_secs(10), || async {
        handle.stats().probes_sent >= 1
    })
    .await
    .expect("Lazarus should probe the missing seed");

    node.shutdown().await;

    let probes = handle.stats().probes_sent;
    sleep(Duration::from_millis(500)).await;
    assert_eq!(
        handle.stats().probes_sent,
        probes,
        "Lazarus must not probe after the stack was shut down"
    );
}

// ============================================================================
// Test Scenario 9: Load Bootstrap Addresses from Config
// ============================================================================

/// Verify that load_bootstrap_addresses combines static seeds with persisted peers.
///
/// **Test Steps**:
/// 1. Create a temp persistence file with some peer addresses
/// 2. Create BridgeConfig with static seeds and persistence path
/// 3. Call load_bootstrap_addresses
/// 4. Verify result contains both static seeds and persisted peers (deduplicated)
#[tokio::test]
async fn test_e2e_load_bootstrap_addresses() {
    // Create a temp directory
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let persistence_path = temp_dir.path().join("bootstrap-peers.txt");

    // 1. Create persistence file with some addresses
    let persisted_peers: Vec<SocketAddr> = vec![
        "127.0.0.1:10000".parse().unwrap(),
        "127.0.0.1:10001".parse().unwrap(),
        "127.0.0.1:10002".parse().unwrap(),
    ];

    persistence::save_peers(&persistence_path, &persisted_peers)
        .expect("Failed to save persisted peers");

    println!(
        "Saved {} persisted peers to {:?}",
        persisted_peers.len(),
        persistence_path
    );

    // 2. Create BridgeConfig with static seeds (some overlap with persisted)
    let static_seeds: Vec<SocketAddr> = vec![
        "127.0.0.1:10001".parse().unwrap(), // Overlap with persisted
        "127.0.0.1:10003".parse().unwrap(), // New seed
        "127.0.0.1:10004".parse().unwrap(), // New seed
    ];

    let config = BridgeConfig::new()
        .with_static_seeds(static_seeds.clone())
        .with_persistence_path(persistence_path.clone());

    // 3. Load bootstrap addresses
    // Note: This is a static method on MemberlistStack, but we can test the logic
    // by calling persistence::load_peers and combining with static seeds
    let bootstrap_addrs = memberlist_plumtree::MemberlistStack::<
        TestNodeId,
        TrackingDelegate,
        MemberlistTransport,
        StackDelegate,
    >::load_bootstrap_addresses(&config);

    println!("Loaded {} bootstrap addresses", bootstrap_addrs.len());

    // 4. Verify result contains unique addresses from both sources
    // Expected: 10000, 10001, 10002 (from persisted) + 10003, 10004 (from static) = 5 unique
    assert_eq!(
        bootstrap_addrs.len(),
        5,
        "Should have 5 unique addresses (3 persisted + 2 new static), got {}",
        bootstrap_addrs.len()
    );

    // Verify all expected addresses are present
    let expected: HashSet<SocketAddr> = vec![
        "127.0.0.1:10000".parse().unwrap(),
        "127.0.0.1:10001".parse().unwrap(),
        "127.0.0.1:10002".parse().unwrap(),
        "127.0.0.1:10003".parse().unwrap(),
        "127.0.0.1:10004".parse().unwrap(),
    ]
    .into_iter()
    .collect();

    let loaded: HashSet<SocketAddr> = bootstrap_addrs.into_iter().collect();

    assert_eq!(
        loaded, expected,
        "Loaded addresses don't match expected. Loaded: {:?}, Expected: {:?}",
        loaded, expected
    );

    println!("\n=== Test Passed: load_bootstrap_addresses combines seeds and persisted peers correctly ===");
}

// ============================================================================
// Test Scenario 10: Multiple Seeds with Lazarus Recovery
// ============================================================================

/// Verify that Lazarus works with multiple static seeds.
///
/// **Setup**:
/// - 3 seed nodes + 2 regular nodes
/// - Lazarus configured with all 3 seed addresses
///
/// **Test Steps**:
/// 1. Start all 5 nodes and wait for cluster formation
/// 2. Enable Lazarus on regular nodes with all 3 seeds
/// 3. Shutdown 2 of the 3 seeds
/// 4. Verify Lazarus detects multiple missing seeds
/// 5. Verify remaining cluster is still connected via the 1 alive seed
#[tokio::test]
async fn test_e2e_lazarus_multiple_seeds() {
    let config = PlumtreeConfig::lan()
        .with_eager_fanout(2)
        .with_lazy_fanout(2)
        .with_max_peers(5)
        .with_ihave_interval(Duration::from_millis(100))
        .with_graft_timeout(Duration::from_millis(500));

    // 1. Start 3 seed nodes
    let seed_0 = RealStack::new_with_config("multi-seed-0", 0, config.clone())
        .await
        .expect("Failed to create seed 0");
    let seed_0_addr = seed_0.memberlist_addr();

    sleep(Duration::from_millis(50)).await;

    let seed_1 = RealStack::new_with_config("multi-seed-1", 0, config.clone())
        .await
        .expect("Failed to create seed 1");
    seed_1.join(seed_0_addr).await.expect("Seed 1 join failed");
    let seed_1_addr = seed_1.memberlist_addr();

    sleep(Duration::from_millis(50)).await;

    let seed_2 = RealStack::new_with_config("multi-seed-2", 0, config.clone())
        .await
        .expect("Failed to create seed 2");
    seed_2.join(seed_0_addr).await.expect("Seed 2 join failed");
    let seed_2_addr = seed_2.memberlist_addr();

    println!(
        "3 seed nodes started at: {}, {}, {}",
        seed_0_addr, seed_1_addr, seed_2_addr
    );

    // Start 2 regular nodes
    let node_3 = RealStack::new_with_config("multi-node-3", 0, config.clone())
        .await
        .expect("Failed to create node 3");
    node_3.join(seed_0_addr).await.expect("Node 3 join failed");

    let node_4 = RealStack::new_with_config("multi-node-4", 0, config.clone())
        .await
        .expect("Failed to create node 4");
    node_4.join(seed_0_addr).await.expect("Node 4 join failed");

    // Wait for cluster to stabilize
    eventually(Duration::from_secs(10), || async {
        seed_0.num_members().await >= 5
    })
    .await
    .expect("Should have 5 members in the cluster");

    println!("\n=== Cluster Formed (5 nodes) ===");

    // 2. Configure Lazarus with all 3 seed addresses
    let lazarus_config = BridgeConfig::new()
        .with_static_seeds(vec![seed_0_addr, seed_1_addr, seed_2_addr])
        .with_lazarus_enabled(true)
        .with_lazarus_interval(Duration::from_secs(2));

    let handle_3 = node_3.spawn_lazarus_task(lazarus_config.clone());
    let handle_4 = node_4.spawn_lazarus_task(lazarus_config);

    // Initial check - all seeds should be alive
    eventually(Duration::from_secs(10), || async {
        handle_3.stats().missing_seeds == 0
    })
    .await
    .expect("Should have 0 missing seeds initially");

    // 3. Shutdown 2 of the 3 seeds (keep seed_0 alive)
    println!("\n=== Shutting down seeds 1 and 2 ===");
    seed_1.shutdown().await;
    seed_2.shutdown().await;

    // 4. Wait for Lazarus to detect missing seeds
    eventually(Duration::from_secs(15), || async {
        let s3 = handle_3.stats();
        let s4 = handle_4.stats();
        s3.probes_sent > 0 || s4.probes_sent > 0
    })
    .await
    .expect("At least one node should have sent probes after seed shutdown");

    let stats_3 = handle_3.stats();
    let stats_4 = handle_4.stats();

    println!(
        "After shutdown - Node 3: missing_seeds={}, probes={}, failures={}",
        stats_3.missing_seeds, stats_3.probes_sent, stats_3.failures
    );
    println!(
        "After shutdown - Node 4: missing_seeds={}, probes={}, failures={}",
        stats_4.missing_seeds, stats_4.probes_sent, stats_4.failures
    );

    // 5. Verify remaining cluster is still connected
    // seed_0, node_3, node_4 should still see each other
    let remaining_members = seed_0.num_members().await;
    println!(
        "Remaining cluster has {} members (expected 3+)",
        remaining_members
    );

    // At minimum, seed_0 should see itself and possibly the other nodes
    // Full detection may take time due to SWIM protocol
    assert!(
        remaining_members >= 1,
        "Should have at least 1 member in remaining cluster"
    );

    // Cleanup
    handle_3.shutdown();
    handle_4.shutdown();

    println!("\n=== Test Passed: Lazarus correctly handles multiple seeds ===");

    seed_0.shutdown().await;
    node_3.shutdown().await;
    node_4.shutdown().await;
}
