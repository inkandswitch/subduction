//! End-to-end: keyhive-enabled Subduction nodes over real connections.
//!
//! Every node runs the keyhive protocol over its Subduction connections and
//! gates sync with membership in its own Keyhive. Membership moves only in
//! `SUK` frames, so these tests check that what one node grants or revokes
//! reaches the others and changes what they serve and store.
//!
//! The usual topology is a server that relays a document for its members:
//!
//! ```text
//!   alice ──┐                 alice owns the document and makes the
//!           ├── server        server a relay; bob only ever talks to
//!   bob ────┘                 the server
//! ```

use std::{collections::BTreeSet, sync::Arc};

use future_form::Sendable;
use futures::FutureExt as _;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use nonempty::nonempty;
use sedimentree_core::{
    blob::Blob, depth::CountLeadingZeroBytes, id::SedimentreeId, loose_commit::id::CommitId,
};
use subduction_core::{
    authenticated::{Authenticated, Direction},
    connection::test_utils::{ChannelTransport, TokioSpawn},
    effects::config::Config,
    handler::sync::SyncHandler,
    peer::id::PeerId,
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::{
        Subduction,
        batch::{AddOptions, WriteSync},
        builder::SubductionBuilder,
        error::AddConnectionError,
        per_peer_sync::SyncOutcome,
    },
    test_utils::commit_record,
    timeout::call::CallTimeout,
    transport::{Transport, message::MessageTransport},
};
use subduction_crypto::signer::memory::MemorySigner;
use subduction_keyhive::{
    KeyhivePeerId, RoundStart, Standing, SyncMode,
    change_id::ChangeId,
    protocol::is_known_agent,
    refresh::{RefreshOnIngest, RefreshSchedule, refresh_loop},
    test_utils::node::{CONVERGENCE_TIMEOUT, Node, SETTLE_WINDOW, TokioTimeout, eventually, stays},
};
use testresult::TestResult;

type TestNode = Node<ChannelTransport>;

type OpenConn = MessageTransport<ChannelTransport>;

type OpenEffects = Config<MemoryStorage, OpenPolicy, MemorySigner, TokioTimeout, TokioSpawn>;

/// A client without keyhive: in-memory storage and an open policy.
///
/// A keyhive node's own policy refuses to sync a document with a peer it
/// doesn't know relays it, so a non-member's request never reaches the
/// server. An outsider sends whatever it is asked to, so what comes back is
/// the server's decision alone.
type Outsider = Arc<
    Subduction<
        'static,
        Sendable,
        OpenEffects,
        OpenConn,
        SyncHandler<Sendable, OpenEffects, OpenConn, CountLeadingZeroBytes>,
        CountLeadingZeroBytes,
    >,
>;

const SYNC_TIMEOUT: CallTimeout = CallTimeout::TimeoutMillis(5_000);

/// How long to let a keyhive sync round settle before checking its effect.
const SETTLE: std::time::Duration = std::time::Duration::from_millis(100);

/// Membership travels in `SUK` frames over the same connection as sync,
/// contact cards included: nothing is handed over out of band.
#[tokio::test]
async fn membership_travels_over_the_subduction_connection() -> TestResult {
    let alice = TestNode::new(1).await?;
    let bob = TestNode::new(2).await?;
    alice.connect(&bob).await?;

    alice.sync_keyhive().await?;
    eventually("alice learns bob", CONVERGENCE_TIMEOUT, knows(&alice, &bob)).await?;
    eventually("bob learns alice", CONVERGENCE_TIMEOUT, knows(&bob, &alice)).await?;

    let group = alice.keyhive.generate_group(vec![]).await?;
    alice
        .keyhive
        .add_member(bob.identifier(), group, Power::Read)
        .await?;
    let doc = alice
        .keyhive
        .generate_doc(vec![group.into()], nonempty![change(1)])
        .await?;

    alice.sync_keyhive().await?;
    let reader = &bob;
    eventually(
        "bob can read the document",
        CONVERGENCE_TIMEOUT,
        move || async move {
            reader
                .keyhive
                .reachable_docs()
                .await
                .is_ok_and(|docs| docs.get(&doc) == Some(&Power::Read))
        },
    )
    .await?;
    assert!(
        bob.keyhive.has_document(doc).await,
        "bob holds its CGKA state"
    );
    Ok(())
}

/// The server learns Alice's document, and later Bob's membership, only over
/// `SUK`; until then it neither stores nor serves the document, and it never
/// does for a non-member.
#[tokio::test]
async fn the_server_admits_what_alice_grants() -> TestResult {
    let scene = Scene::new().await?;
    let Scene {
        server,
        alice,
        bob,
        doc,
    } = &scene;
    let id = tree(*doc);

    alice.commit(id, 1).await?;
    let outcome = alice.sync_tree(server, id).await?;
    assert_eq!(
        outcome,
        SyncOutcome::Unauthorized,
        "the server has not heard of the document yet"
    );
    stays(
        "the server stores nothing of a document it hasn't heard of",
        SETTLE_WINDOW,
        count_is(server, id, 0),
    )
    .await?;

    scene.alice_publishes().await?;

    let mallory = outsider(13, server).await?;
    let outcome = outsider_syncs(&mallory, server, id, 7).await?;
    assert_eq!(
        outcome,
        SyncOutcome::Unauthorized,
        "a non-member is refused"
    );
    assert_eq!(
        mallory.get_commits(id).await.map_or(0, |c| c.len()),
        1,
        "a non-member is not served"
    );
    stays(
        "a non-member's commit is not stored",
        SETTLE_WINDOW,
        count_is(server, id, 1),
    )
    .await?;

    scene.alice_admits_bob().await?;

    bob.commit(id, 2).await?;
    bob.sync_tree(server, id).await?;
    eventually("bob is served", CONVERGENCE_TIMEOUT, count_is(bob, id, 2)).await?;
    eventually(
        "bob's commit is stored",
        CONVERGENCE_TIMEOUT,
        count_is(server, id, 2),
    )
    .await?;
    Ok(())
}

/// Once Alice's revocation reaches the server over `SUK`, Bob is neither
/// served nor stored again.
#[tokio::test]
async fn the_server_refuses_bob_once_alice_revokes_him() -> TestResult {
    let scene = Scene::new().await?;
    let Scene {
        server,
        alice,
        bob,
        doc,
    } = &scene;
    let id = tree(*doc);

    scene.alice_publishes().await?;
    scene.alice_admits_bob().await?;
    bob.sync_tree(server, id).await?;
    eventually("bob is served", CONVERGENCE_TIMEOUT, count_is(bob, id, 1)).await?;

    alice
        .keyhive
        .revoke_member(bob.identifier(), true, *doc)
        .await?;
    alice.sync_keyhive().await?;
    eventually(
        "the server sees the revocation",
        CONVERGENCE_TIMEOUT,
        access_is(server, bob, *doc, None),
    )
    .await?;

    alice.commit(id, 3).await?;
    alice.sync_tree(server, id).await?;
    eventually(
        "alice still publishes",
        CONVERGENCE_TIMEOUT,
        count_is(server, id, 2),
    )
    .await?;

    bob.commit(id, 4).await?;
    let outcome = bob.sync_tree(server, id).await?;
    assert_eq!(
        outcome,
        SyncOutcome::Unauthorized,
        "the server refuses bob once revoked"
    );
    assert_eq!(
        bob.commit_count(id).await,
        2,
        "bob misses alice's new commit"
    );
    stays(
        "bob's commit is not stored",
        SETTLE_WINDOW,
        count_is(server, id, 2),
    )
    .await?;
    Ok(())
}

/// A reader who only talks to a relay gets the document's CGKA state through
/// it, and decrypts. The relay carries the ops but still can't decrypt.
#[tokio::test]
async fn readers_get_cgka_state_through_a_relay() -> TestResult {
    const PLAINTEXT: &[u8] = b"for readers only";

    let scene = Scene::new().await?;
    scene.alice_publishes().await?;
    scene.alice_admits_bob().await?;
    let Scene {
        server, alice, bob, ..
    } = &scene;
    let doc = scene.doc;

    // Encrypting may update the key; that op travels like the others.
    let sealed = alice
        .keyhive
        .try_encrypt_content(doc, &change(9), &[], PLAINTEXT)
        .await?;
    alice.sync_keyhive().await?;

    let sealed = sealed.encrypted_content();
    eventually("bob decrypts", CONVERGENCE_TIMEOUT, move || {
        Box::pin(async move {
            drop(bob.sync_keyhive().await);
            tokio::time::sleep(SETTLE).await;
            bob.keyhive
                .try_decrypt_content(doc, sealed)
                .await
                .is_ok_and(|opened| opened.plaintext == PLAINTEXT)
        }) as BoolFuture<'_>
    })
    .await?;

    assert!(
        server
            .keyhive
            .try_decrypt_content(doc, sealed)
            .await
            .is_err(),
        "the relay can't decrypt"
    );
    Ok(())
}

/// A refresh schedule whose tick never comes within a test.
const AN_HOUR: Option<RefreshSchedule> = RefreshSchedule::new(
    std::time::Duration::from_secs(3600),
    std::time::Duration::ZERO,
);

/// A relay running `refresh_loop` starts the round that brings a grant to
/// its grantee, so Bob decrypts without ever syncing himself. The loop's tick
/// is an hour away, it does not rebuild at startup, and the wake left over
/// from setup is consumed first, so only the grant's own ingest can have
/// woken it.
#[tokio::test]
async fn a_relay_brings_a_grant_to_its_grantee_unasked() -> TestResult {
    const PLAINTEXT: &[u8] = b"no need to ask";

    let scene = Scene::new().await?;
    scene.alice_publishes().await?;
    let Scene {
        server, alice, bob, ..
    } = &scene;
    let doc = scene.doc;
    tokio::time::sleep(SETTLE).await;
    let _setup_wake = server.refresh_on_ingest.woken().now_or_never();
    let refresh = tokio::spawn(refresh_loop(
        Arc::clone(server.keyhive_handler.protocol()),
        AN_HOUR.ok_or("an hour is non-zero")?,
        server.refresh_on_ingest.clone(),
    ));

    alice
        .keyhive
        .add_member(bob.identifier(), doc, Power::Read)
        .await?;
    let sealed = alice
        .keyhive
        .try_encrypt_content(doc, &change(9), &[], PLAINTEXT)
        .await?;
    alice.sync_keyhive().await?;

    let sealed = sealed.encrypted_content();
    let reader = bob;
    let decrypted = eventually(
        "bob decrypts without syncing",
        CONVERGENCE_TIMEOUT,
        move || async move {
            reader
                .keyhive
                .try_decrypt_content(doc, sealed)
                .await
                .is_ok_and(|opened| opened.plaintext == PLAINTEXT)
        },
    )
    .await;
    refresh.abort();
    decrypted?;
    Ok(())
}

/// The control for the test above: a relay whose loop no ingest wakes
/// holds a grant it has ingested until something wakes the loop.
#[tokio::test]
async fn a_relay_holds_a_grant_until_its_loop_is_woken() -> TestResult {
    const PLAINTEXT: &[u8] = b"wait for it";

    let scene = Scene::new().await?;
    scene.alice_publishes().await?;
    let Scene {
        server, alice, bob, ..
    } = &scene;
    let doc = scene.doc;
    let unwired = RefreshOnIngest::new();
    let refresh = tokio::spawn(refresh_loop(
        Arc::clone(server.keyhive_handler.protocol()),
        AN_HOUR.ok_or("an hour is non-zero")?,
        unwired.clone(),
    ));

    alice
        .keyhive
        .add_member(bob.identifier(), doc, Power::Read)
        .await?;
    let sealed = alice
        .keyhive
        .try_encrypt_content(doc, &change(9), &[], PLAINTEXT)
        .await?;
    alice.sync_keyhive().await?;
    let bob_id = bob.identifier();
    eventually(
        "the server ingests the grant",
        CONVERGENCE_TIMEOUT,
        move || async move {
            server
                .keyhive
                .docs_reachable_by_agent(bob_id)
                .await
                .is_ok_and(|docs| docs.contains_key(&doc))
        },
    )
    .await?;

    let sealed = sealed.encrypted_content();
    let reader = bob;
    let bob_decrypts = move || async move {
        reader
            .keyhive
            .try_decrypt_content(doc, sealed)
            .await
            .is_ok_and(|opened| opened.plaintext == PLAINTEXT)
    };
    let held = stays(
        "bob cannot decrypt yet",
        SETTLE_WINDOW,
        move || async move { !bob_decrypts().await },
    )
    .await;

    unwired.wake();
    let decrypted = eventually("bob decrypts once woken", CONVERGENCE_TIMEOUT, bob_decrypts).await;
    refresh.abort();
    held?;
    decrypted?;
    Ok(())
}

/// Anyone with a valid identity may connect, even a stranger to the server's
/// Keyhive. Knowing them grants nothing: a document the server is not a
/// member of stays refused after a keyhive sync.
#[tokio::test]
async fn strangers_connect_but_unrelayed_documents_stay_refused() -> TestResult {
    let server = TestNode::new(20).await?;
    let carol = TestNode::new(21).await?;
    assert!(!knows(&server, &carol)().await, "carol is a stranger");
    carol.connect(&server).await?;

    let doc = carol
        .keyhive
        .generate_doc(vec![], nonempty![change(1)])
        .await?;
    carol.sync_keyhive().await?;
    eventually(
        "server learns carol",
        CONVERGENCE_TIMEOUT,
        knows(&server, &carol),
    )
    .await?;

    // Carol's own policy won't send the document to a non-member, so she
    // pushes it without keyhive, under the same key.
    let id = tree(doc);
    let carol_unchecked = outsider(21, &server).await?;
    let outcome = outsider_syncs(&carol_unchecked, &server, id, 1).await?;
    assert_eq!(outcome, SyncOutcome::Unauthorized);
    assert_eq!(server.commit_count(id).await, 0);
    assert!(!server.keyhive.has_document(doc).await);
    Ok(())
}

/// A peer ID that is not a usable Keyhive identity is turned away at connect.
#[tokio::test]
async fn invalid_identities_are_refused_at_connect() -> TestResult {
    const SMALL_ORDER_POINT: [u8; 32] = {
        let mut bytes = [0; 32];
        bytes[0] = 1;
        bytes
    };

    let server = TestNode::new(30).await?;
    let (transport, _other_end) = ChannelTransport::pair();
    let refused = server
        .attach(Authenticated::new_for_test(
            MessageTransport::new(transport),
            PeerId::new(SMALL_ORDER_POINT),
            Direction::Accepted,
        ))
        .await;
    assert!(matches!(
        refused,
        Err(AddConnectionError::ConnectionDisallowed(_))
    ));
    Ok(())
}

/// Alice owns a document and has made the server a relay for it. Alice and
/// Bob are each connected to the server only, and know it over `SUK`. Bob's
/// contact card reached Alice out of band, as an invite would.
///
/// The server has not yet heard of the document.
struct Scene {
    server: TestNode,
    alice: TestNode,
    bob: TestNode,
    doc: DocumentId,
}

impl Scene {
    async fn new() -> TestResult<Self> {
        let server = TestNode::new(10).await?;
        let alice = TestNode::new(11).await?;
        let bob = TestNode::new(12).await?;

        for client in [&alice, &bob] {
            client.connect(&server).await?;
            client.sync_keyhive().await?;
            eventually(
                "client learns server",
                CONVERGENCE_TIMEOUT,
                knows(client, &server),
            )
            .await?;
            eventually(
                "server learns client",
                CONVERGENCE_TIMEOUT,
                knows(&server, client),
            )
            .await?;
        }

        let card = bob.keyhive.generate_contact_card().await?;
        alice.keyhive.receive_contact_card(&card).await?;

        let doc = alice
            .keyhive
            .generate_doc(vec![], nonempty![change(1)])
            .await?;
        alice
            .keyhive
            .add_member(server.identifier(), doc, Power::Relay)
            .await?;

        Ok(Self {
            server,
            alice,
            bob,
            doc,
        })
    }

    /// Alice syncs keyhive so the server learns the document, then pushes her
    /// commits to it.
    async fn alice_publishes(&self) -> TestResult {
        let id = tree(self.doc);
        let before = self.alice.commit_count(id).await;
        if before == 0 {
            self.alice.commit(id, 1).await?;
        }

        self.alice.sync_keyhive().await?;
        eventually(
            "the server learns alice owns the document",
            CONVERGENCE_TIMEOUT,
            access_is(&self.server, &self.alice, self.doc, Some(Power::Admin)),
        )
        .await?;

        self.alice.sync_tree(&self.server, id).await?;
        let expected = self.alice.commit_count(id).await;
        eventually(
            "the server stores alice's commits",
            CONVERGENCE_TIMEOUT,
            count_is(&self.server, id, expected),
        )
        .await?;
        Ok(())
    }

    /// Alice makes Bob a reader and syncs keyhive until the server knows.
    /// Bob then learns the membership from the server.
    ///
    /// Bob needs it too: his own policy only accepts the document's commits
    /// from a peer he knows relays it.
    async fn alice_admits_bob(&self) -> TestResult {
        self.alice
            .keyhive
            .add_member(self.bob.identifier(), self.doc, Power::Read)
            .await?;
        self.alice.sync_keyhive().await?;
        eventually(
            "the server learns bob can read",
            CONVERGENCE_TIMEOUT,
            access_is(&self.server, &self.bob, self.doc, Some(Power::Read)),
        )
        .await?;

        self.bob.sync_keyhive().await?;
        eventually(
            "bob learns the server relays the document",
            CONVERGENCE_TIMEOUT,
            access_is(&self.bob, &self.server, self.doc, Some(Power::Relay)),
        )
        .await?;
        Ok(())
    }
}

trait TestNodeExt {
    async fn commit(&self, id: SedimentreeId, seed: u8) -> TestResult;
    async fn sync_tree(&self, peer: &TestNode, id: SedimentreeId) -> TestResult<SyncOutcome>;
    async fn commit_count(&self, id: SedimentreeId) -> usize;
}

impl TestNodeExt for TestNode {
    /// Author a commit locally.
    async fn commit(&self, id: SedimentreeId, seed: u8) -> TestResult {
        self.subduction
            .add(
                id,
                commit_record(
                    id,
                    CommitId::new([seed; 32]),
                    BTreeSet::new(),
                    Blob::new(vec![seed; 8]),
                )?,
                AddOptions {
                    sync: WriteSync::Forward,
                },
            )
            .await?;
        Ok(())
    }

    /// Sync one tree with `peer`, both ways.
    async fn sync_tree(&self, peer: &TestNode, id: SedimentreeId) -> TestResult<SyncOutcome> {
        let (outcome, _stats, _errors) = self
            .subduction
            .sync_with_peer(&peer.peer_id(), id, false, SYNC_TIMEOUT)
            .await?;
        Ok(outcome)
    }

    async fn commit_count(&self, id: SedimentreeId) -> usize {
        self.subduction.get_commits(id).await.map_or(0, |c| c.len())
    }
}

/// Dialing opens Keyhive sync: the two sides learn each other with no
/// explicit round, and the acceptor, having heard the dialer, counts it as
/// speaking, so its own rounds reach the dialer too.
#[tokio::test]
async fn dialing_opens_keyhive_sync_without_an_explicit_round() -> TestResult {
    let alice = TestNode::new(1).await?;
    let bob = TestNode::new(2).await?;
    alice.connect(&bob).await?;

    eventually("alice learns bob", CONVERGENCE_TIMEOUT, knows(&alice, &bob)).await?;
    eventually("bob learns alice", CONVERGENCE_TIMEOUT, knows(&bob, &alice)).await?;

    let acceptor = bob.keyhive_handler.protocol();
    assert_eq!(
        acceptor.standing(&keyhive_id(&alice)).await,
        Some(Standing::Speaking)
    );
    assert_eq!(
        acceptor
            .sync_with_peer(&keyhive_id(&alice), SyncMode::Check)
            .await?,
        RoundStart::Started
    );
    Ok(())
}

/// The Patchwork outage, the other way round: a relay that ingests Keyhive
/// changes and starts rounds must send nothing to a client without Keyhive.
///
/// The client is reduced to its end of the wire, so the test counts what the
/// relay sends rather than how the client copes with it: a client that skips
/// undecodable frames would stay connected either way.
#[tokio::test]
async fn a_relay_sends_no_keyhive_frames_to_a_client_without_keyhive() -> TestResult {
    let server = TestNode::new(0x5e).await?;
    let client = PeerId::from(MemorySigner::from_bytes(&[0x0c; 32]).verifying_key());
    let (wire, theirs) = ChannelTransport::pair();
    server
        .attach(Authenticated::new_for_test(
            MessageTransport::new(theirs),
            client,
            Direction::Accepted,
        ))
        .await?;
    let alice = TestNode::new(1).await?;
    alice.connect(&server).await?;

    // Keyhive traffic the server ingests and answers.
    eventually(
        "alice learns the server",
        CONVERGENCE_TIMEOUT,
        knows(&alice, &server),
    )
    .await?;
    let group = alice.keyhive.generate_group(vec![]).await?;
    alice
        .keyhive
        .add_member(server.identifier(), group, Power::Read)
        .await?;
    alice.sync_keyhive().await?;
    eventually(
        "the server learns alice",
        CONVERGENCE_TIMEOUT,
        knows(&server, &alice),
    )
    .await?;
    // Every way the relay starts rounds on its own, each awaited until its
    // frames are on the wire: a round with every speaking peer, and the
    // changed-peer rounds `refresh_loop` starts after an ingest.
    let relay = server.keyhive_handler.protocol();
    server.sync_keyhive().await?;
    relay.rebuild_cache().await?;
    relay.sync_changed_peers().await;

    let keyhive_frames = std::iter::from_fn(|| {
        Transport::<Sendable>::recv_bytes(&wire)
            .now_or_never()?
            .ok()
    })
    .filter(|frame| frame.starts_with(b"SUK"))
    .count();
    assert_eq!(keyhive_frames, 0, "Keyhive frames sent to the client");

    let silent = KeyhivePeerId::from_bytes(*client.as_bytes());
    assert_eq!(relay.standing(&silent).await, Some(Standing::Silent));
    assert_eq!(
        relay.sync_with_peer(&silent, SyncMode::Full).await?,
        RoundStart::PeerSilent
    );
    Ok(())
}

fn keyhive_id(node: &TestNode) -> KeyhivePeerId {
    KeyhivePeerId::from_bytes(*node.peer_id().as_bytes())
}

/// Connect an [`Outsider`] with signing key `[seed; 32]` to `server`.
async fn outsider(seed: u8, server: &TestNode) -> TestResult<Outsider> {
    let (client, _handler, listener, manager) = SubductionBuilder::new()
        .signer(MemorySigner::from_bytes(&[seed; 32]))
        .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(TokioTimeout)
        .build::<Sendable, OpenConn>();
    tokio::spawn(listener);
    tokio::spawn(manager);

    let (ours, theirs) = ChannelTransport::pair();
    client
        .add_connection(Authenticated::new_for_test(
            MessageTransport::new(ours),
            server.peer_id(),
            Direction::Dialed,
        ))
        .await?;
    server
        .attach(Authenticated::new_for_test(
            MessageTransport::new(theirs),
            client.peer_id(),
            Direction::Accepted,
        ))
        .await?;
    Ok(client)
}

/// Author a commit of `id` on `client` and sync the tree with `server`.
async fn outsider_syncs(
    client: &Outsider,
    server: &TestNode,
    id: SedimentreeId,
    seed: u8,
) -> TestResult<SyncOutcome> {
    client
        .add(
            id,
            commit_record(
                id,
                CommitId::new([seed; 32]),
                BTreeSet::new(),
                Blob::new(vec![seed; 8]),
            )?,
            AddOptions {
                sync: WriteSync::Forward,
            },
        )
        .await?;
    let (outcome, _, _) = client
        .sync_with_peer(&server.peer_id(), id, false, SYNC_TIMEOUT)
        .await?;
    Ok(outcome)
}

const fn change(seed: u8) -> ChangeId {
    ChangeId::new(CommitId::new([seed; 32]))
}

fn tree(doc: DocumentId) -> SedimentreeId {
    SedimentreeId::new(Identifier::from(doc).to_bytes())
}

/// Whether `who` is a known agent in `node`'s Keyhive.
fn knows<'a>(node: &'a TestNode, who: &'a TestNode) -> impl FnMut() -> BoolFuture<'a> + 'a {
    move || {
        Box::pin(async move {
            is_known_agent(&node.keyhive, who.identifier())
                .await
                .unwrap_or(false)
        })
    }
}

/// Whether `node` holds exactly `n` commits of `id`.
fn count_is<'a>(
    node: &'a TestNode,
    id: SedimentreeId,
    n: usize,
) -> impl FnMut() -> BoolFuture<'a> + 'a {
    move || Box::pin(async move { node.commit_count(id).await == n })
}

/// Whether `node` sees `who` with exactly `power` over `doc`.
fn access_is<'a>(
    node: &'a TestNode,
    who: &'a TestNode,
    doc: DocumentId,
    power: Option<Power>,
) -> impl FnMut() -> BoolFuture<'a> + 'a {
    move || {
        Box::pin(async move {
            node.keyhive
                .access_for_doc(who.identifier(), doc)
                .await
                .is_ok_and(|p| p == power)
        })
    }
}

type BoolFuture<'a> = std::pin::Pin<Box<dyn Future<Output = bool> + 'a>>;
