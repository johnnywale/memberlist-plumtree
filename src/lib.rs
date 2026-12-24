//! # memberlist-plumtree
//!
//! Plumtree (Epidemic Broadcast Trees) implementation built on top of memberlist.
//!
//! Plumtree combines the efficiency of tree-based broadcast (O(n) messages) with
//! the reliability of gossip protocols through a hybrid push/lazy-push approach.
//!
//! ## Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                        Application                               │
//! │                   (PlumtreeDelegate)                             │
//! └────────────────────────────┬────────────────────────────────────┘
//!                              │ on_deliver()
//! ┌────────────────────────────▼────────────────────────────────────┐
//! │                     MemberlistStack                              │
//! │  (Full integration - Plumtree + Memberlist + auto peer sync)     │
//! ├─────────────────────────────────────────────────────────────────┤
//! │                    PlumtreeDiscovery                             │
//! │  (Integration layer - combines Plumtree with Memberlist)         │
//! ├─────────────────────────────────────────────────────────────────┤
//! │                        Plumtree                                  │
//! │  (Core protocol - eager/lazy push, tree repair)                  │
//! ├──────────────┬──────────────┬──────────────┬────────────────────┤
//! │  PeerState   │ MessageCache │  Scheduler   │     GraftTimer     │
//! │ (Eager/Lazy) │   (TTL)      │  (IHave)     │  (Retry/Backoff)   │
//! └──────────────┴──────────────┴──────────────┴────────────────────┘
//! ```
//!
//! ## API Entry Points
//!
//! | API | Use Case |
//! |-----|----------|
//! | [`MemberlistStack`] | Production - full Plumtree + Memberlist with SWIM peer discovery |
//! | [`PlumtreeDiscovery`] | Manual peer management, custom integration |
//! | [`Plumtree`] | Core protocol only, bring your own transport |
//!
//! ## How Plumtree Works
//!
//! - **Eager Push**: Full messages are sent along spanning tree edges (eager peers)
//! - **Lazy Push**: Message announcements (IHave) are sent to non-tree peers (lazy peers)
//! - **Self-Healing**: When a node receives an IHave for a missing message, it grafts
//!   the sender into its eager set, automatically repairing the tree
//!
//! ## Example
//!
//! ```no_run
//! use memberlist_plumtree::{Plumtree, PlumtreeConfig, PlumtreeDelegate, MessageId};
//! use bytes::Bytes;
//!
//! // Define a delegate to receive messages
//! struct MyDelegate;
//! impl PlumtreeDelegate<u64> for MyDelegate {
//!     fn on_deliver(&self, msg_id: MessageId, payload: Bytes) {
//!         println!("Received message: {:?}", payload);
//!     }
//! }
//!
//! # async fn example() -> memberlist_plumtree::Result<()> {
//! // Create Plumtree instance
//! let (plumtree, handle) = Plumtree::new(
//!     1u64,
//!     PlumtreeConfig::lan(),
//!     MyDelegate,
//! );
//!
//! // Add peers (from memberlist membership)
//! plumtree.add_peer(2u64);
//!
//! // Broadcast a message to all nodes
//! let msg_id = plumtree.broadcast(&b"hello world"[..]).await?;
//! # Ok(())
//! # }
//! ```

#![cfg_attr(docsrs, feature(doc_cfg))]
#![deny(missing_docs)]
#![allow(clippy::type_complexity)]

mod adaptive_batcher;
mod bridge;
mod cleanup_tuner;
mod compression;
mod config;
mod error;
mod health;
mod integration;
mod message;
mod peer_scoring;
mod peer_state;
mod priority;

/// Chaos engineering module for testing resilience.
///
/// Provides trait-based chaos injection:
/// - [`chaos::NoopChaosPolicy`] - Production (zero overhead, compiles to nothing)
/// - [`chaos::ConfigurableChaosPolicy`] - Dev/Test (full chaos support)
#[cfg(feature = "testing")]
#[cfg_attr(docsrs, doc(cfg(feature = "testing")))]
pub mod chaos;

// See the note on `testing` below: kept available for the crate's own tests.
#[cfg(all(test, not(feature = "testing")))]
mod chaos;

pub mod discovery;
mod plumtree;
mod pooled_transport;
mod rate_limiter;
mod runner;
mod scheduler;
mod stack;
pub mod storage;
#[cfg_attr(docsrs, doc(cfg(feature = "sync")))]
pub mod sync;
#[cfg(feature = "testing")]
#[cfg_attr(docsrs, doc(cfg(feature = "testing")))]
pub mod testing;

// The crate's own unit tests use these helpers, so keep the module available
// internally even when the public `testing` feature is off.
#[cfg(all(test, not(feature = "testing")))]
mod testing;
mod transport;

#[cfg(feature = "metrics")]
#[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
pub mod metrics;

#[cfg(test)]
mod peer_state_test;

// Re-export adaptive batcher types
pub use adaptive_batcher::{AdaptiveBatcher, BatcherConfig, BatcherStats};

// Re-export cleanup tuner types
pub use cleanup_tuner::{
    BackpressureHint, CleanupConfig, CleanupParameters, CleanupReason, CleanupStats, CleanupTuner,
    EfficiencyTrend, PressureTrend,
};

// Re-export compression types
#[cfg(feature = "compression")]
#[cfg_attr(docsrs, doc(cfg(feature = "compression")))]
pub use compression::{compress, decompress};
pub use compression::{
    CompressionAlgorithm, CompressionConfig, CompressionError, CompressionStats,
};

// Re-export config types
pub use config::{PlumtreeConfig, StorageConfig, SyncConfig};

// Re-export error types
pub use error::{Error, ErrorKind, Result};

// Re-export health types
pub use health::{
    CacheHealth, DeliveryHealth, HealthConfig, HealthReport, HealthReportBuilder, HealthStatus,
    PeerHealth,
};

// Re-export message types
pub use message::{
    CacheStats, MessageCache, MessageId, MessageTag, PlumtreeMessage, PlumtreeMessageRef,
    SyncMessage,
};
// Wire-format limits. Encoders must respect these: a message exceeding one is
// rejected as malformed by every receiver's decoder, silently, so exceeding
// them disables the affected mechanism cluster-wide rather than erroring.
pub use message::{MAX_IHAVE_BATCH, MAX_SYNC_BATCH, MAX_SYNC_PUSH_MESSAGES};

// Re-export peer state types
pub use peer_state::{
    AddPeerResult, PeerState, PeerStateBuilder, PeerStats, PeerTopology, RebalanceResult,
    RemovePeerResult,
};

// Re-export priority types
pub use priority::{
    MessagePriority, PriorityConfig, PriorityQueue, PriorityQueueStats, PriorityQueueStatsSnapshot,
};

// Re-export chaos types
#[cfg(feature = "testing")]
#[cfg_attr(docsrs, doc(cfg(feature = "testing")))]
pub use chaos::{
    ChaosConfig, ChaosDecision, ChaosPolicy, ChaosStatsSnapshot, ConfigurableChaosPolicy,
    MessageType as ChaosMessageType, NoopChaosPolicy, SharedChaosPolicy,
};

// Re-export peer scoring types
pub use peer_scoring::{PeerScore, PeerScoring, ScoringConfig, ScoringStats};

// Re-export core plumtree types
pub use plumtree::{
    IncomingMessage, NoopDelegate, OutgoingMessage, Plumtree, PlumtreeDelegate, PlumtreeHandle,
    SeenMapStats, GRAFT_TOPOLOGY_ONLY,
};

// Re-export runner types
pub use runner::{create_plumtree_with_channels, PlumtreeRunnerWithTransport};

// Re-export deprecated runner for backwards compatibility
#[allow(deprecated)]
pub use runner::{PlumtreeRunner, PlumtreeRunnerBuilder};

// Re-export integration types
pub use integration::{
    decode_plumtree_envelope, decode_plumtree_envelope_capped, decode_plumtree_message,
    encode_plumtree_envelope, encode_plumtree_envelope_into,
    encode_plumtree_envelope_with_compression, encode_plumtree_message, envelope_encoded_len,
    is_plumtree_message, BroadcastEnvelope, IdCodec, MessagePage, PlumtreeDiscovery,
    PlumtreeEventHandler, DEFAULT_MAX_DECOMPRESSED_ENVELOPE, ENVELOPE_OVERHEAD,
};

// Re-export memberlist-specific integration types (requires memberlist feature)
#[cfg(feature = "memberlist")]
#[cfg_attr(docsrs, doc(cfg(feature = "memberlist")))]
pub use discovery::{DemotionCallback, PlumtreeNodeDelegate, PromotionCallback};

// Re-export scheduler types
pub use scheduler::{ExpiredGraft, GraftTimer, IHaveQueue, IHaveScheduler, PendingIHave};

// Re-export rate limiter types
pub use rate_limiter::{GlobalRateLimiter, RateLimiter};

// Re-export transport types
pub use transport::{ChannelTransport, ChannelTransportError, NoopTransport, Transport};

// Re-export QUIC transport types (requires "quic" feature)
#[cfg(feature = "quic")]
#[cfg_attr(docsrs, doc(cfg(feature = "quic")))]
pub use transport::quic::{
    // mTLS peer verification utilities
    extract_peer_id_from_der,
    generate_self_signed_with_peer_id,
    generate_self_signed_with_peer_id_async,
    CongestionConfig,
    CongestionController,
    ConnectionConfig,
    // Connection migration events
    ConnectionEvent,
    ConnectionStats,
    DatagramConfig,
    DisconnectReason,
    IncomingConfig,
    IncomingHandle,
    IncomingStats,
    // Session caching for 0-RTT
    LruSessionCache,
    MapPeerResolver,
    MessagePriorities,
    MigrationConfig,
    NoopSessionCache,
    PeerIdVerifier,
    PeerResolver,
    PlumtreeQuicConfig,
    QuicConfig,
    QuicError,
    QuicStats,
    QuicTransport,
    SenderAuth,
    SessionTicketStore,
    StreamConfig,
    TlsConfig,
    ZeroRttConfig,
    PEER_ID_SAN_PREFIX,
};

// Re-export pooled transport types
pub use pooled_transport::{PoolConfig, PoolStats, PooledTransport, PooledTransportError};

// Re-export standalone stack types
pub use stack::PlumtreeStackConfig;

// Re-export PlumtreeStack (requires "quic" feature)
#[cfg(feature = "quic")]
#[cfg_attr(docsrs, doc(cfg(feature = "quic")))]
pub use stack::PlumtreeStack;

// Re-export scheduler failure types
pub use scheduler::FailedGraft;

// Re-export bridge types (memberlist-independent)
pub use bridge::{BridgeConfig, BridgeRouter, LazarusHandle, LazarusStats, PlumtreeBridge};

// Re-export BridgeTaskHandle (requires tokio feature)
#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub use bridge::BridgeTaskHandle;

// Re-export persistence module for peer state recovery
pub use bridge::persistence;

// Re-export memberlist-specific bridge types (requires memberlist feature)
#[cfg(feature = "memberlist")]
#[cfg_attr(docsrs, doc(cfg(feature = "memberlist")))]
pub use bridge::AddressExtractor;

// Re-export memberlist integration types from discovery module (requires memberlist feature)
#[cfg(feature = "memberlist")]
#[cfg_attr(docsrs, doc(cfg(feature = "memberlist")))]
pub use discovery::{
    BridgeEventDelegate, MemberlistDiscovery, MemberlistDiscoveryConfig, MemberlistDiscoveryHandle,
    MemberlistStack, MemberlistStackError, PlumtreeStackBuilder,
};

/// Re-export memberlist-core types for convenience (requires memberlist feature)
#[cfg(feature = "memberlist")]
#[cfg_attr(docsrs, doc(cfg(feature = "memberlist")))]
pub mod memberlist {
    pub use memberlist_core::*;
}
