//! Tests for adding, reading, and removing trees.

use sedimentree_core::{
    blob::Blob,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{connection::test_utils::new_test_subduction, subduction::batch::AddOptions};
use testresult::TestResult;

const ID: SedimentreeId = SedimentreeId::new([1; 32]);

#[tokio::test]
async fn add_and_remove_update_registered_ids() -> TestResult {
    let (node, _, _) = new_test_subduction();
    let blob = Blob::new(vec![1]);
    let commit = LooseCommit::new(
        ID,
        CommitId::new([2; 32]),
        std::collections::BTreeSet::new(),
        blob.meta(),
    )?;
    assert!(node.get_commits(ID).await.is_none());
    assert!(node.get_fragments(ID).await.is_none());
    node.add(ID, (commit.clone(), blob), AddOptions::default())
        .await?;
    assert_eq!(node.sedimentree_ids().await.len(), 1);
    assert_eq!(node.get_commits(ID).await, Some(vec![commit]));
    assert_eq!(node.get_fragments(ID).await, Some(vec![]));
    node.remove_sedimentree(ID).await?;
    assert!(node.sedimentree_ids().await.is_empty());
    Ok(())
}

#[tokio::test]
async fn fragment_only_tree_has_no_loose_commits() -> TestResult {
    let (node, _, _) = new_test_subduction();
    let blob = Blob::new(vec![1]);
    let fragment = Fragment::new(
        ID,
        CommitId::new([2; 32]),
        std::collections::BTreeSet::new(),
        &[],
        blob.meta(),
    )?;
    node.add(ID, (fragment.clone(), blob), AddOptions::default())
        .await?;
    assert_eq!(node.get_commits(ID).await, Some(vec![]));
    assert_eq!(node.get_fragments(ID).await, Some(vec![fragment]));
    Ok(())
}
