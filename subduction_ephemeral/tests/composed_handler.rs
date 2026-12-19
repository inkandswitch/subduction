//! Unit tests for [`ComposedHandler`].
//!
//! Uses lightweight mock handlers to verify dispatch,
//! `try_as_batch_sync_response` extraction, and `on_peer_disconnect`
//! fan-out.

#![allow(clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use future_form::Sendable;
use nonempty::NonEmpty;
use std::collections::BTreeSet;

use sedimentree_core::{
    codec::{
        decode::Decode,
        encode::Encode,
        error::{DecodeError, UnknownSchema},
    },
    crypto::fingerprint::FingerprintSeed,
    id::SedimentreeId,
    sedimentree::FingerprintSummary,
};
use subduction_core::{
    authenticated::{Authenticated, Direction},
    connection::{
        message::{
            BatchSyncRequest, BatchSyncResponse, RequestId, SyncMessage, SyncResult,
            TryAsBatchSyncResponse, TryAsSubscribeRequest,
        },
        test_utils::ChannelMockConnection,
    },
    handler::Handler,
    peer::id::PeerId,
    remote_heads::RemoteHeads,
    timestamp::TimestampSeconds,
};
use subduction_crypto::{signed::Signed, signer::memory::MemorySigner};
use subduction_ephemeral::{
    composed::{ComposedHandler, Dispatched, WireEnvelope},
    message::{EphemeralMessage, EphemeralPayload},
    topic::Topic,
};
use testresult::TestResult;

// ── Test wire message ───────────────────────────────────────────────────

/// Minimal wire envelope that wraps sync and ephemeral messages.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TestWireMessage {
    Sync(Box<SyncMessage>),
    Ephemeral(EphemeralMessage),
}

impl From<SyncMessage> for TestWireMessage {
    fn from(msg: SyncMessage) -> Self {
        Self::Sync(Box::new(msg))
    }
}

impl From<EphemeralMessage> for TestWireMessage {
    fn from(msg: EphemeralMessage) -> Self {
        Self::Ephemeral(msg)
    }
}

/// Schema header for test wire messages — reuses the sync schema for the
/// Sync variant and ephemeral schema for the Ephemeral variant.
impl Encode for TestWireMessage {
    fn encode(&self) -> Vec<u8> {
        match self {
            Self::Sync(msg) => Encode::encode(msg.as_ref()),
            Self::Ephemeral(msg) => msg.encode(),
        }
    }

    fn encoded_size(&self) -> usize {
        match self {
            Self::Sync(msg) => msg.encoded_size(),
            Self::Ephemeral(msg) => msg.encoded_size(),
        }
    }
}

impl Decode for TestWireMessage {
    const MIN_SIZE: usize = 8;

    fn try_decode(buf: &[u8]) -> Result<Self, DecodeError> {
        if buf.len() < 4 {
            return Err(DecodeError::MessageTooShort {
                type_name: "TestWireMessage schema",
                need: 4,
                have: buf.len(),
            });
        }

        let schema: [u8; 4] = buf[0..4].try_into().expect("4 bytes");

        match schema {
            subduction_core::connection::message::MESSAGE_SCHEMA => {
                SyncMessage::try_decode(buf).map(|m| TestWireMessage::Sync(Box::new(m)))
            }
            subduction_ephemeral::message::EPHEMERAL_SCHEMA => {
                EphemeralMessage::try_decode(buf).map(TestWireMessage::Ephemeral)
            }
            _ => Err(UnknownSchema {
                got: schema,
                accepted: &[
                    subduction_core::connection::message::MESSAGE_SCHEMA,
                    subduction_ephemeral::message::EPHEMERAL_SCHEMA,
                ],
            }
            .into()),
        }
    }
}

impl TryAsBatchSyncResponse for TestWireMessage {
    fn try_as_batch_sync_response(&self) -> Option<&BatchSyncResponse> {
        match self {
            Self::Sync(msg) => msg.try_as_batch_sync_response(),
            Self::Ephemeral(_) => None,
        }
    }
}

impl TryAsSubscribeRequest for TestWireMessage {
    fn try_as_subscribe_request(&self) -> Option<SedimentreeId> {
        match self {
            Self::Sync(msg) => msg.try_as_subscribe_request(),
            Self::Ephemeral(_) => None,
        }
    }
}

impl WireEnvelope for TestWireMessage {
    fn dispatch(self) -> Dispatched {
        match self {
            Self::Sync(msg) => Dispatched::Sync(msg),
            Self::Ephemeral(msg) => Dispatched::Ephemeral(msg),
        }
    }
}

// ── Mock handlers ───────────────────────────────────────────────────────

type TestConn = ChannelMockConnection<TestWireMessage>;

/// A handler that tracks dispatched sync messages and disconnect calls.
#[derive(Debug)]
struct TrackingSyncHandler {
    dispatched: async_channel::Sender<SyncMessage>,
    disconnected: async_channel::Sender<PeerId>,
}

impl Handler<Sendable, TestConn> for TrackingSyncHandler {
    type Message = SyncMessage;
    type HandlerError = std::convert::Infallible;

    fn handle<'a>(
        &'a self,
        _conn: &'a Authenticated<TestConn, Sendable>,
        message: SyncMessage,
    ) -> futures::future::BoxFuture<'a, Result<(), Self::HandlerError>> {
        Box::pin(async move {
            self.dispatched
                .send(message)
                .await
                .expect("tracking channel open");
            Ok(())
        })
    }

    fn on_peer_connect(&self, _peer: PeerId) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn on_peer_disconnect(&self, peer: PeerId) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            self.disconnected
                .send(peer)
                .await
                .expect("tracking channel open");
        })
    }
}

/// A handler that tracks dispatched ephemeral messages and disconnect calls.
#[derive(Debug)]
struct TrackingEphemeralHandler {
    dispatched: async_channel::Sender<EphemeralMessage>,
    disconnected: async_channel::Sender<PeerId>,
}

impl Handler<Sendable, TestConn> for TrackingEphemeralHandler {
    type Message = EphemeralMessage;
    type HandlerError = std::convert::Infallible;

    fn handle<'a>(
        &'a self,
        _conn: &'a Authenticated<TestConn, Sendable>,
        message: EphemeralMessage,
    ) -> futures::future::BoxFuture<'a, Result<(), Self::HandlerError>> {
        Box::pin(async move {
            self.dispatched
                .send(message)
                .await
                .expect("tracking channel open");
            Ok(())
        })
    }

    fn on_peer_connect(&self, _peer: PeerId) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn on_peer_disconnect(&self, peer: PeerId) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            self.disconnected
                .send(peer)
                .await
                .expect("tracking channel open");
        })
    }
}

// ── Helpers ─────────────────────────────────────────────────────────────

const fn peer(n: u8) -> PeerId {
    PeerId::new([n; 32])
}

#[allow(clippy::type_complexity)]
fn make_handler() -> (
    ComposedHandler<TrackingSyncHandler, TrackingEphemeralHandler, TestWireMessage>,
    async_channel::Receiver<SyncMessage>,
    async_channel::Receiver<EphemeralMessage>,
    async_channel::Receiver<PeerId>,
    async_channel::Receiver<PeerId>,
) {
    let (sync_tx, sync_rx) = async_channel::unbounded();
    let (sync_disc_tx, sync_disc_rx) = async_channel::unbounded();
    let (eph_tx, eph_rx) = async_channel::unbounded();
    let (eph_disc_tx, eph_disc_rx) = async_channel::unbounded();

    let sync_handler = TrackingSyncHandler {
        dispatched: sync_tx,
        disconnected: sync_disc_tx,
    };
    let eph_handler = TrackingEphemeralHandler {
        dispatched: eph_tx,
        disconnected: eph_disc_tx,
    };

    let composed = ComposedHandler::new(sync_handler, eph_handler);
    (composed, sync_rx, eph_rx, sync_disc_rx, eph_disc_rx)
}

fn make_auth_conn(peer_id: PeerId) -> Authenticated<TestConn, Sendable> {
    let (conn, _handle) = ChannelMockConnection::new_with_handle(peer_id);
    Authenticated::new_for_test(conn, peer_id, Direction::Dialed)
}

const fn test_request_id() -> RequestId {
    RequestId {
        requestor: peer(1),
        nonce: 42,
    }
}

// ── Tests ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn dispatch_sync_message_to_sync_handler() -> TestResult {
    let (composed, sync_rx, eph_rx, _, _) = make_handler();
    let auth = make_auth_conn(peer(1));

    let sync_msg = SyncMessage::HeadsUpdate {
        id: SedimentreeId::new([0xAA; 32]),
        heads: RemoteHeads::default(),
    };
    let wire: TestWireMessage = sync_msg.clone().into();

    Handler::<Sendable, TestConn>::handle(&composed, &auth, wire).await?;

    let received = sync_rx.try_recv().expect("sync handler should receive");
    assert_eq!(received, sync_msg);
    assert!(
        eph_rx.try_recv().is_err(),
        "ephemeral handler should not receive"
    );

    Ok(())
}

#[tokio::test]
async fn dispatch_ephemeral_message_to_ephemeral_handler() -> TestResult {
    let (composed, sync_rx, eph_rx, _, _) = make_handler();
    let auth = make_auth_conn(peer(1));

    let signer = MemorySigner::generate();
    let ep = EphemeralPayload {
        id: Topic::new([0xBB; 32]),
        nonce: 42,
        timestamp: TimestampSeconds::new(1_700_000_000),
        payload: vec![1, 2, 3],
    };
    let verified = Signed::seal::<Sendable, _>(&signer, ep).await;
    let eph_msg = EphemeralMessage::Ephemeral(Box::new(verified.into_signed()));
    let wire: TestWireMessage = eph_msg.clone().into();

    Handler::<Sendable, TestConn>::handle(&composed, &auth, wire).await?;

    let received = eph_rx.try_recv().expect("ephemeral handler should receive");
    assert_eq!(received, eph_msg);
    assert!(
        sync_rx.try_recv().is_err(),
        "sync handler should not receive"
    );

    Ok(())
}

#[test]
fn try_as_batch_sync_response_extracts_from_sync() {
    let req_id = test_request_id();
    let resp = BatchSyncResponse {
        req_id,
        id: SedimentreeId::new([1; 32]),
        result: SyncResult::Unauthorized,
        responder_heads: RemoteHeads::default(),
    };

    let wire = TestWireMessage::Sync(Box::new(SyncMessage::BatchSyncResponse(resp.clone())));
    assert_eq!(wire.try_as_batch_sync_response(), Some(&resp));
}

#[test]
fn try_as_batch_sync_response_returns_none_for_other_sync() {
    let wire = TestWireMessage::Sync(Box::new(SyncMessage::HeadsUpdate {
        id: SedimentreeId::new([0xCC; 32]),
        heads: RemoteHeads::default(),
    }));

    assert_eq!(wire.try_as_batch_sync_response(), None);
}

#[test]
fn try_as_batch_sync_response_returns_none_for_ephemeral() {
    let wire = TestWireMessage::Ephemeral(EphemeralMessage::Subscribe {
        topics: NonEmpty::new(Topic::new([0xDD; 32])),
    });

    assert_eq!(wire.try_as_batch_sync_response(), None);
}

/// The composed wire envelope delegates [`TryAsSubscribeRequest`] to its
/// inner [`SyncMessage`], so a subscribing [`BatchSyncRequest`] still
/// reaches upstream propagation under a [`ComposedHandler`].
#[test]
fn try_as_subscribe_request_extracts_from_sync_when_subscribe_true() {
    let sed_id = SedimentreeId::new([0xEE; 32]);
    let req = BatchSyncRequest {
        id: sed_id,
        req_id: test_request_id(),
        fingerprint_summary: FingerprintSummary::new(
            FingerprintSeed::new(0, 0),
            BTreeSet::new(),
            BTreeSet::new(),
        ),
        subscribe: true,
    };

    let wire = TestWireMessage::Sync(Box::new(SyncMessage::BatchSyncRequest(req)));
    assert_eq!(wire.try_as_subscribe_request(), Some(sed_id));
}

#[test]
fn try_as_subscribe_request_returns_none_for_non_subscribe_sync() {
    // A `BatchSyncRequest { subscribe: false }` is a pull-only sync;
    // the listen loop must NOT propagate.
    let req = BatchSyncRequest {
        id: SedimentreeId::new([0xEF; 32]),
        req_id: test_request_id(),
        fingerprint_summary: FingerprintSummary::new(
            FingerprintSeed::new(0, 0),
            BTreeSet::new(),
            BTreeSet::new(),
        ),
        subscribe: false,
    };

    let wire = TestWireMessage::Sync(Box::new(SyncMessage::BatchSyncRequest(req)));
    assert_eq!(wire.try_as_subscribe_request(), None);

    // Any other sync variant must also return None.
    let other = TestWireMessage::Sync(Box::new(SyncMessage::HeadsUpdate {
        id: SedimentreeId::new([0xCC; 32]),
        heads: RemoteHeads::default(),
    }));
    assert_eq!(other.try_as_subscribe_request(), None);
}

#[test]
fn try_as_subscribe_request_returns_none_for_ephemeral() {
    let wire = TestWireMessage::Ephemeral(EphemeralMessage::Subscribe {
        topics: NonEmpty::new(Topic::new([0xDD; 32])),
    });

    assert_eq!(wire.try_as_subscribe_request(), None);
}

#[tokio::test]
async fn on_peer_disconnect_calls_both_handlers() {
    let (composed, _, _, sync_disc_rx, eph_disc_rx) = make_handler();
    let peer_id = peer(7);

    Handler::<Sendable, TestConn>::on_peer_disconnect(&composed, peer_id).await;

    let sync_peer = sync_disc_rx
        .try_recv()
        .expect("sync handler should receive disconnect");
    let eph_peer = eph_disc_rx
        .try_recv()
        .expect("ephemeral handler should receive disconnect");

    assert_eq!(sync_peer, peer_id);
    assert_eq!(eph_peer, peer_id);
}
