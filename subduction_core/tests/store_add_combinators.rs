//! The unified local write API keeps persistence and forwarding independent.

use std::collections::BTreeSet;

use sedimentree_core::{
    blob::Blob,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{
    connection::test_utils::new_test_subduction,
    subduction::batch::{AddError, AddOptions, Batch, WriteSync},
};
use testresult::TestResult;

const TREE: SedimentreeId = SedimentreeId::new([7; 32]);

fn commit(
    tree: SedimentreeId,
    head: u8,
) -> Result<(LooseCommit, Blob), sedimentree_core::loose_commit::InvalidLooseCommit> {
    let blob = Blob::new(vec![head]);
    Ok((
        LooseCommit::new(
            tree,
            CommitId::new([head; 32]),
            BTreeSet::new(),
            blob.meta(),
        )?,
        blob,
    ))
}

#[tokio::test]
async fn empty_batch_is_a_noop_but_cannot_create_a_tree() -> TestResult {
    let (node, _, _) = new_test_subduction();
    node.add(TREE, Batch::default(), AddOptions::default())
        .await?;
    assert!(matches!(
        node.add(
            TREE,
            Batch::default(),
            AddOptions {
                if_absent: true,
                sync: WriteSync::Forward
            }
        )
        .await,
        Err(AddError::EmptyBatch)
    ));
    assert!(node.get_blobs(TREE).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn conditional_adds_share_an_exclusive_lane() -> TestResult {
    let (node, _, _) = new_test_subduction();
    let options = AddOptions {
        if_absent: true,
        sync: WriteSync::Forward,
    };
    let first = node.add(TREE, commit(TREE, 1)?, options);
    let second = node.add(TREE, commit(TREE, 2)?, options);
    let barrier = node.mutation_barrier(Some(&[TREE]));
    first.await?;
    assert!(matches!(second.await, Err(AddError::AlreadyExists)));
    assert!(barrier.wait().await.is_empty());
    assert_eq!(
        node.get_blobs(TREE).await?,
        Some(nonempty::NonEmpty::singleton(Blob::new(vec![1])))
    );
    Ok(())
}

#[tokio::test]
async fn validates_the_target_tree_before_writing_any_records() -> TestResult {
    let (node, _, _) = new_test_subduction();
    let other = SedimentreeId::new([8; 32]);
    let mixed = vec![commit(TREE, 1)?, commit(other, 2)?];
    assert!(matches!(
        node.add(TREE, mixed, AddOptions::default()).await,
        Err(AddError::WrongTree)
    ));
    assert!(node.get_blobs(TREE).await?.is_none());
    assert!(node.get_blobs(other).await?.is_none());
    Ok(())
}
