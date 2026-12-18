//! A node draws its random bytes from the source it was built with.
//!
//! That a node draws from nowhere else is checked statically: CI builds
//! `subduction_core` without its `getrandom` feature, and `getrandom` is then
//! not in its dependency tree at all.

use std::{sync::Arc, time::Duration};

use future_form::Sendable;
use sedimentree_core::{crypto::fingerprint::FingerprintSeed, id::SedimentreeId};
use subduction_core::{
    connection::{
        message::SyncMessage,
        test_utils::{ChannelMockConnection, InstantTimeout, TokioSpawn},
    },
    peer::id::PeerId,
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::builder::SubductionBuilder,
    timeout::call::CallTimeout,
};
use subduction_crypto::{
    entropy::{DeterministicEntropy, Entropy},
    signer::memory::MemorySigner,
};
use testresult::TestResult;

type Node = Arc<
    subduction_core::subduction::Subduction<
        'static,
        Sendable,
        subduction_core::effects::config::Config<
            MemoryStorage,
            OpenPolicy,
            MemorySigner,
            InstantTimeout,
            TokioSpawn,
            subduction_core::minimized_tree_store::memory::MemoryMinimizedTreeStore,
            DeterministicEntropy,
        >,
        ChannelMockConnection<SyncMessage>,
        subduction_core::handler::sync::SyncHandler<
            Sendable,
            subduction_core::effects::config::Config<
                MemoryStorage,
                OpenPolicy,
                MemorySigner,
                InstantTimeout,
                TokioSpawn,
                subduction_core::minimized_tree_store::memory::MemoryMinimizedTreeStore,
                DeterministicEntropy,
            >,
            ChannelMockConnection<SyncMessage>,
            sedimentree_core::depth::CountLeadingZeroBytes,
        >,
    >,
>;

fn node(seed: [u8; 32]) -> Node {
    let (node, _handler, listener, manager) = SubductionBuilder::new()
        .signer(MemorySigner::from_bytes(&[1; 32]))
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .entropy(DeterministicEntropy::new(seed))
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();
    tokio::spawn(listener);
    tokio::spawn(manager);
    node
}

/// `.entropy(…)` replaces the platform default. Building draws from the
/// source (the default tree store's key), so compare nodes rather than a
/// fresh stream: the same seed gives the same bytes, another seed doesn't.
#[tokio::test]
async fn the_builder_threads_the_entropy_it_was_given() {
    let (a, b, other) = (node([3; 32]), node([3; 32]), node([4; 32]));
    let drawn = a.entropy().bytes::<64>();
    assert_eq!(drawn, b.entropy().bytes::<64>());
    assert_ne!(drawn, other.entropy().bytes::<64>());
}

/// The random parts of the first sync request `node` sends a peer: its
/// request id (counted from the link's first request id, drawn at admission)
/// and the round's fingerprint seed.
async fn first_request(node: &Node) -> TestResult<(u64, FingerprintSeed)> {
    let peer = PeerId::new([9; 32]);
    let (conn, handle) = ChannelMockConnection::new_with_handle(peer);
    node.add_connection(conn.authenticated()).await?;

    // The mock never answers, so the call is cut off once its request is out.
    let sync = tokio::spawn({
        let node = Arc::clone(node);
        async move {
            node.sync_with_peer(
                &peer,
                SedimentreeId::new([5; 32]),
                false,
                CallTimeout::Default,
            )
            .await
        }
    });
    let sent = tokio::time::timeout(Duration::from_secs(5), handle.outbound_rx.recv()).await??;
    sync.abort();

    let SyncMessage::BatchSyncRequest(request) = sent else {
        return Err(format!("expected a sync request, got {sent:?}").into());
    };
    Ok((request.req_id.nonce, *request.fingerprint_summary.seed()))
}

/// Every random value a node puts on the wire comes from its entropy: built
/// from the same seed and driven the same way, two nodes send identical
/// requests, and a different seed changes them.
#[tokio::test]
async fn nodes_with_the_same_seed_send_the_same_random_values() -> TestResult {
    let first = first_request(&node([3; 32])).await?;
    assert_eq!(first, first_request(&node([3; 32])).await?);

    let (nonce, seed) = first_request(&node([4; 32])).await?;
    assert_ne!(nonce, first.0, "request ids");
    assert_ne!(seed, first.1, "fingerprint seeds");
    Ok(())
}
