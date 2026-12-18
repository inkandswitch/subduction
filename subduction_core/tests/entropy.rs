//! A node draws its random bytes from the source it was built with.

use std::sync::Arc;

use future_form::Sendable;
use subduction_core::{
    connection::{
        message::SyncMessage,
        test_utils::{ChannelMockConnection, InstantTimeout, TokioSpawn},
    },
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::builder::SubductionBuilder,
};
use subduction_crypto::{
    entropy::{DeterministicEntropy, Entropy},
    signer::memory::MemorySigner,
};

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
    let (node, _handler, _listener, _manager) = SubductionBuilder::new()
        .signer(MemorySigner::from_bytes(&[1; 32]))
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .entropy(DeterministicEntropy::new(seed))
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();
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
