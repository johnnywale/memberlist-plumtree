//! Transport abstraction for Plumtree message delivery.
//!
//! This module provides the `Transport` trait that must be implemented
//! to enable proper unicast message delivery for Plumtree protocol messages.
//!
//! # Important
//!
//! Plumtree requires **unicast** (point-to-point) message delivery for correct operation:
//! - **Gossip**: Must be sent to specific eager peers
//! - **IHave**: Must be sent to specific lazy peers
//! - **Graft**: Must be sent to the peer that announced the message
//! - **Prune**: Must be sent to the peer being demoted
//!
//! Using broadcast for these messages will break the protocol.
//!
//! # Available Transports
//!
//! - [`ChannelTransport`]: Channel-based transport for testing
//! - [`NoopTransport`]: No-op transport that discards messages
//! - [`QuicTransport`](quic::QuicTransport): QUIC-based transport (requires `quic` feature)

use bytes::Bytes;
use futures::{
    stream::{FuturesUnordered, Stream},
    StreamExt,
};
use std::collections::{HashMap, VecDeque};
use std::fmt::Debug;
use std::future::Future;
use std::hash::Hash;

#[cfg(feature = "quic")]
pub mod quic;

/// Transport trait for sending Plumtree messages.
///
/// Implementations must provide unicast message delivery to specific peers.
///
/// # Example
///
/// ```ignore
/// use memberlist_plumtree::Transport;
///
/// struct MyTransport {
///     memberlist: Memberlist,
/// }
///
/// impl<I: Clone + Send + Sync> Transport<I> for MyTransport {
///     async fn send_to(&self, target: &I, data: Bytes) -> Result<(), TransportError> {
///         // Send via memberlist's reliable/best-effort unicast
///         self.memberlist.send_reliable(target, data).await
///     }
/// }
/// ```
#[auto_impl::auto_impl(Box, Arc)]
pub trait Transport<I>: Send + Sync + 'static
where
    I: Clone + Eq + Hash + Debug + Send + Sync + 'static,
{
    /// Error type for transport operations.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Send a message to a specific peer (unicast).
    ///
    /// This MUST deliver the message to the specified target peer only.
    /// Broadcasting to multiple peers or random nodes will break Plumtree.
    fn send_to(
        &self,
        target: &I,
        data: Bytes,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// Messages held for one peer while an earlier send to it is in progress.
///
/// Reached only by a peer that has stopped accepting data; its newest messages
/// are dropped from then on, and IHave/Graft or sync recovers them.
const MAX_BACKLOG_PER_PEER: usize = 1024;

/// Send each `(target, message)` pair, giving every peer its own ordered lane.
///
/// At most one send per peer is in flight, so messages to a peer keep their
/// order, while a peer whose sends hang (a dead host takes the transport's full
/// connect timeout and retries) holds up nobody else.
///
/// `encode` runs only when a message is about to be sent. Waiting messages thus
/// share the payload they were created from. Encoded, each would hold a copy of
/// its own, and a few peers that stop reading could exhaust memory.
///
/// Returns once `messages` ends and the accepted messages have been sent.
pub(crate) async fn send_per_peer<I, M, T, S, E>(transport: &T, messages: S, encode: E)
where
    I: Clone + Eq + Hash + Debug + Send + Sync + 'static,
    T: Transport<I>,
    S: Stream<Item = (I, M)>,
    E: Fn(M) -> Bytes,
{
    // A peer has a lane exactly while a send to it is in flight.
    let mut lanes: HashMap<I, VecDeque<M>> = HashMap::new();
    let mut in_flight = FuturesUnordered::new();

    let start_send = |target: I, data: Bytes| async move {
        let result = transport.send_to(&target, data).await;
        if let Err(ref e) = result {
            tracing::warn!("failed to send unicast message to {:?}: {}", target, e);
        }
        (target, result.is_ok())
    };
    let send = |target: I, message: M| start_send(target, encode(message));

    let messages = messages.fuse();
    futures::pin_mut!(messages);

    loop {
        futures::select! {
            next = messages.next() => {
                let Some((target, message)) = next else { break };
                match lanes.get_mut(&target) {
                    None => {
                        lanes.insert(target.clone(), VecDeque::new());
                        in_flight.push(send(target, message));
                    }
                    Some(lane) if lane.len() < MAX_BACKLOG_PER_PEER => lane.push_back(message),
                    Some(_) => {
                        tracing::warn!(?target, "peer is not accepting data; dropping message");
                    }
                }
            }
            (target, _) = in_flight.select_next_some() => {
                match lanes.get_mut(&target).and_then(VecDeque::pop_front) {
                    Some(message) => in_flight.push(send(target, message)),
                    None => {
                        lanes.remove(&target);
                    }
                }
            }
        }
    }

    // No more input: finish what was already accepted, but give up on a peer at
    // its first failure so a dead one cannot hold up shutdown message by message.
    while let Some((target, sent)) = in_flight.next().await {
        if !sent {
            continue;
        }
        if let Some(message) = lanes.get_mut(&target).and_then(VecDeque::pop_front) {
            in_flight.push(send(target, message));
        }
    }
}

/// A simple channel-based transport that outputs (target, data) pairs.
///
/// Useful for testing or when you want to handle delivery externally.
#[derive(Debug, Clone)]
pub struct ChannelTransport<I> {
    tx: async_channel::Sender<(I, Bytes)>,
}

impl<I> ChannelTransport<I> {
    /// Create a new channel transport.
    pub fn new(tx: async_channel::Sender<(I, Bytes)>) -> Self {
        Self { tx }
    }

    /// Create a channel transport with a new bounded channel.
    ///
    /// Returns the transport and the receiver for (target, data) pairs.
    pub fn bounded(capacity: usize) -> (Self, async_channel::Receiver<(I, Bytes)>) {
        let (tx, rx) = async_channel::bounded(capacity);
        (Self { tx }, rx)
    }
}

/// Error type for channel transport.
#[derive(Debug, Clone)]
pub struct ChannelTransportError(pub String);

impl std::fmt::Display for ChannelTransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "channel transport error: {}", self.0)
    }
}

impl std::error::Error for ChannelTransportError {}

impl<I> Transport<I> for ChannelTransport<I>
where
    I: Clone + Eq + Hash + Debug + Send + Sync + 'static,
{
    type Error = ChannelTransportError;

    async fn send_to(&self, target: &I, data: Bytes) -> Result<(), Self::Error> {
        self.tx
            .send((target.clone(), data))
            .await
            .map_err(|e| ChannelTransportError(e.to_string()))
    }
}

/// A no-op transport that discards all messages.
///
/// Useful for testing scenarios where message delivery doesn't matter.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopTransport;

impl<I> Transport<I> for NoopTransport
where
    I: Clone + Eq + Hash + Debug + Send + Sync + 'static,
{
    type Error = std::convert::Infallible;

    async fn send_to(&self, _target: &I, _data: Bytes) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_channel_transport() {
        let (transport, rx) = ChannelTransport::<u64>::bounded(16);

        transport
            .send_to(&42u64, Bytes::from("hello"))
            .await
            .unwrap();

        let (target, data) = rx.recv().await.unwrap();
        assert_eq!(target, 42);
        assert_eq!(data, Bytes::from("hello"));
    }

    /// Messages waiting for a stalled peer must not each hold an encoded copy.
    #[tokio::test]
    async fn test_waiting_messages_are_not_encoded() {
        /// Never completes a send to peer 1.
        struct Stalled;
        impl Transport<u64> for Stalled {
            type Error = std::convert::Infallible;
            async fn send_to(&self, target: &u64, _data: Bytes) -> Result<(), Self::Error> {
                if *target == 1 {
                    std::future::pending::<()>().await;
                }
                Ok(())
            }
        }

        let (tx, rx) = async_channel::unbounded();
        for _ in 0..100 {
            tx.try_send((1u64, 1u64)).unwrap();
        }
        tx.try_send((2, 2)).unwrap();

        let encoded = std::cell::RefCell::new(Vec::new());
        let run = send_per_peer(&Stalled, rx, |message| {
            encoded.borrow_mut().push(message);
            Bytes::new()
        });
        let _ = tokio::time::timeout(std::time::Duration::from_millis(100), run).await;
        assert_eq!(encoded.into_inner(), [1, 2]);
    }

    #[tokio::test]
    async fn test_noop_transport() {
        let transport = NoopTransport;
        transport
            .send_to(&42u64, Bytes::from("hello"))
            .await
            .unwrap();
    }
}
