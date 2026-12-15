//! End-to-end grant latency: Alice grants Bob a document through a relay.
//!
//! Run with:
//!
//! ```text
//! cargo bench -p subduction_keyhive --features test-utils,runtime --bench grant_latency -- \
//!     --accounts 0,100 --trials 10 --mode baseline,ingest
//! ```
//!
//! Each `--mode` includes the ones before it:
//!
//! - `baseline`: the server rebuilds its cache on a 2 s tick only.
//! - `ingest`: it also rebuilds as soon as a frame changes keyhive.
//! - `sync`: after a rebuild it also starts a round with each peer whose
//!   pair set changed (`refresh_loop`, as the CLI runs it).
//! - `eager`: a client also starts a round as soon as it changes keyhive
//!   itself, as `KeyhiveSync` would if `LocalKeyhive`'s events started a
//!   tick. Simulated: the trial wakes Alice's driver after granting.
//!
//! ```text
//!   alice ──┐                alice owns each document and makes the server
//!           ├── server       a relay; bob only talks to the server
//!   bob ────┘
//! ```
//!
//! Three whole Subduction nodes with keyhive over in-memory connections (no
//! network delay), on a multi-threaded runtime. The drivers mirror
//! production: each client ticks every 2 s like automerge-repo's
//! `KeyhiveSync` (refresh its cache, then check each peer), and the server
//! refreshes its cache every 2 s like `subduction_cli`. The server carries a
//! background of `--accounts` Patchwork-shaped accounts so its rebuilds cost
//! what they would on a shared relay.
//!
//! Per trial, Alice creates a document, makes the server its relay, and
//! waits for the server to learn it. After a staggered pause (so trials land
//! at different points of the 2 s ticks) she grants Bob Read and encrypts
//! content. Reported per trial: when the server's keyhive first lets Bob read
//! the document, and when Bob first decrypts the content.

#![allow(
    missing_docs,
    unreachable_pub,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::print_stderr,
    clippy::too_many_lines
)]

use std::{
    pin::pin,
    sync::Arc,
    time::{Duration, Instant},
};

use futures::future::{Either, select};
use keyhive_core::principal::{document::id::DocumentId, group::id::GroupId};
use keyhive_crypto::{identifier::Identifier, signer::memory::MemorySigner};
use keyline::power::Power;
use nonempty::nonempty;
use rand::{rand_core::UnwrapErr, rngs::SysRng};
use sedimentree_core::loose_commit::id::CommitId;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_keyhive::{
    SyncMode,
    change_id::ChangeId,
    protocol::is_known_agent,
    refresh::{RefreshSchedule, refresh_loop},
    runtime::{SendableRuntimeKeyhive, init_sendable_keyhive},
    test_utils::node::Node,
};
use tokio::{sync::Notify, task::JoinHandle, time};

type TestNode = Node<ChannelTransport>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Mode {
    Baseline,
    Ingest,
    Sync,
    Eager,
}

impl Mode {
    fn parse(s: &str) -> Self {
        match s {
            "baseline" => Self::Baseline,
            "ingest" => Self::Ingest,
            "sync" => Self::Sync,
            "eager" => Self::Eager,
            other => panic!("unknown mode {other}"),
        }
    }
}

const TICK: Duration = Duration::from_secs(2);
/// The relay's minimum gap between rebuilds, as the CLI sets it.
const MIN_GAP: Duration = Duration::from_millis(50);
const POLL: Duration = Duration::from_millis(10);
const TRIAL_TIMEOUT: Duration = Duration::from_secs(60);
const DOCS_PER_ACCOUNT: usize = 6;
const TEAM_SIZE: usize = 5;
const DOCS_PER_TEAM_FOLDER: usize = 10;

fn change(n: u32, tag: u8) -> ChangeId {
    let mut bytes = [tag; 32];
    bytes[..4].copy_from_slice(&n.to_le_bytes());
    ChangeId::new(CommitId::new(bytes))
}

/// Give `kh` `accounts` Patchwork-shaped accounts of its own.
async fn add_background(kh: &SendableRuntimeKeyhive, accounts: usize) {
    let mut n = 0u32;
    let mut next = || {
        n += 1;
        change(n, 0xB0)
    };
    let mut persons: Vec<GroupId> = Vec::with_capacity(accounts);
    for _ in 0..accounts {
        let signer = MemorySigner::generate(&mut UnwrapErr(SysRng));
        let (p, _, card) = init_sendable_keyhive(signer).await.expect("peer");
        kh.receive_contact_card(&card).await.expect("cc");
        let pid: Identifier = p.id().into();
        let person = kh.generate_group(vec![]).await.expect("group");
        kh.add_member(pid, person, Power::Admin).await.expect("add");
        for _ in 0..DOCS_PER_ACCOUNT {
            let doc = kh
                .generate_doc(vec![], nonempty![next()])
                .await
                .expect("doc");
            kh.add_member(Identifier::from(person), doc, Power::Edit)
                .await
                .expect("add");
        }
        persons.push(person);
    }
    for team in persons.chunks(TEAM_SIZE) {
        let group = kh.generate_group(vec![]).await.expect("team");
        for person in team {
            kh.add_member(Identifier::from(*person), group, Power::Edit)
                .await
                .expect("add");
        }
        for _ in 0..DOCS_PER_TEAM_FOLDER {
            let doc = kh
                .generate_doc(vec![], nonempty![next()])
                .await
                .expect("doc");
            kh.add_member(Identifier::from(group), doc, Power::Edit)
                .await
                .expect("add");
        }
    }
}

/// automerge-repo's `KeyhiveSync`: every tick, and whenever `local_change`
/// is woken, refresh the cache, then start a round with each connected peer.
fn client_driver(
    node: &Arc<TestNode>,
    phase: Duration,
    local_change: &Arc<Notify>,
) -> JoinHandle<()> {
    let (node, local_change) = (Arc::clone(node), Arc::clone(local_change));
    tokio::spawn(async move {
        let mut tick = time::interval_at(time::Instant::now() + phase, TICK);
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
        loop {
            let _: Either<_, _> = select(pin!(tick.tick()), pin!(local_change.notified())).await;
            let protocol = node.keyhive_handler.protocol();
            drop(protocol.refresh_cache().await);
            for peer in protocol.peer_ids().await {
                drop(protocol.sync_with_peer(&peer, SyncMode::Check).await);
            }
        }
    })
}

/// The server's refresh task, as `mode` says.
fn server_driver(node: &Arc<TestNode>, mode: Mode) -> JoinHandle<()> {
    let node = Arc::clone(node);
    tokio::spawn(async move {
        let protocol = node.keyhive_handler.protocol();
        if mode >= Mode::Sync {
            let schedule = RefreshSchedule::new(TICK, MIN_GAP).expect("non-zero tick");
            refresh_loop(
                Arc::clone(protocol),
                schedule,
                node.refresh_on_ingest.clone(),
            )
            .await;
            return;
        }
        let mut tick = time::interval(TICK);
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
        loop {
            if mode >= Mode::Ingest {
                let _: Either<_, _> =
                    select(pin!(tick.tick()), pin!(node.refresh_on_ingest.woken())).await;
            } else {
                tick.tick().await;
            }
            drop(protocol.refresh_cache().await);
        }
    })
}

async fn until<F: FnMut() -> Fut, Fut: Future<Output = bool>>(what: &str, mut check: F) {
    let deadline = Instant::now() + TRIAL_TIMEOUT;
    while !check().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        time::sleep(POLL).await;
    }
}

struct Trial {
    server_ms: f64,
    bob_ms: f64,
}

async fn trial(
    alice: &TestNode,
    alice_changed: Option<&Notify>,
    server: &TestNode,
    bob: &TestNode,
    i: u32,
) -> Trial {
    let doc: DocumentId = alice
        .keyhive
        .generate_doc(vec![], nonempty![change(i, 0xA0)])
        .await
        .expect("doc");
    alice
        .keyhive
        .add_member(server.identifier(), doc, Power::Relay)
        .await
        .expect("relay");
    until("the server to learn the document", || async {
        is_known_agent(&server.keyhive, doc.into())
            .await
            .expect("query")
    })
    .await;

    // Stagger across the tick so trials sample every phase.
    time::sleep(Duration::from_millis(u64::from(i) * 677 % 2000)).await;

    let start = Instant::now();
    alice
        .keyhive
        .add_member(bob.identifier(), doc, Power::Read)
        .await
        .expect("grant");
    let sealed = alice
        .keyhive
        .try_encrypt_content(doc, &change(i, 0xA1), &[], b"for bob")
        .await
        .expect("encrypt");
    if let Some(changed) = alice_changed {
        changed.notify_one();
    }

    let bob_id = bob.identifier();
    let mut server_ms = None;
    loop {
        if server_ms.is_none()
            && server
                .keyhive
                .docs_reachable_by_agent(bob_id)
                .await
                .expect("query")
                .contains_key(&doc)
        {
            server_ms = Some(start.elapsed().as_secs_f64() * 1e3);
        }
        if bob
            .keyhive
            .try_decrypt_content(doc, sealed.encrypted_content())
            .await
            .is_ok()
        {
            let bob_ms = start.elapsed().as_secs_f64() * 1e3;
            return Trial {
                server_ms: server_ms.unwrap_or(bob_ms),
                bob_ms,
            };
        }
        assert!(start.elapsed() < TRIAL_TIMEOUT, "trial {i} timed out");
        time::sleep(POLL).await;
    }
}

fn summary(label: &str, mut xs: Vec<f64>) -> String {
    xs.sort_by(f64::total_cmp);
    let p = |q: f64| xs[((xs.len() as f64 - 1.0) * q).round() as usize];
    format!(
        "{label}: p50 {:7.0} ms  p90 {:7.0} ms  max {:7.0} ms",
        p(0.5),
        p(0.9),
        xs[xs.len() - 1]
    )
}

async fn run(mode: Mode, accounts: usize, trials: u32) {
    let server = Arc::new(TestNode::new(10).await.expect("server"));
    let alice = Arc::new(TestNode::new(11).await.expect("alice"));
    let bob = Arc::new(TestNode::new(12).await.expect("bob"));
    let build = Instant::now();
    add_background(&server.keyhive, accounts).await;
    let build = build.elapsed();

    alice.connect(&server).await.expect("connect alice");
    bob.connect(&server).await.expect("connect bob");
    let card = bob.keyhive.generate_contact_card().await.expect("card");
    alice
        .keyhive
        .receive_contact_card(&card)
        .await
        .expect("card");

    let alice_changed = Arc::new(Notify::new());
    let drivers = [
        server_driver(&server, mode),
        client_driver(&alice, Duration::from_millis(300), &alice_changed),
        client_driver(&bob, Duration::from_millis(1300), &Arc::default()),
    ];
    for (who, client) in [("alice", &alice), ("bob", &bob)] {
        let (client, server) = (Arc::clone(client), Arc::clone(&server));
        until(who, move || {
            let (client, server) = (Arc::clone(&client), Arc::clone(&server));
            async move {
                is_known_agent(&server.keyhive, client.identifier())
                    .await
                    .expect("query")
                    && is_known_agent(&client.keyhive, server.identifier())
                        .await
                        .expect("query")
            }
        })
        .await;
    }

    let mut results = Vec::with_capacity(trials as usize);
    for i in 1..=trials {
        let eager = (mode >= Mode::Eager).then_some(&*alice_changed);
        results.push(trial(&alice, eager, &server, &bob, i).await);
    }
    for d in drivers {
        d.abort();
    }

    eprintln!(
        "{mode:?}, accounts {accounts} (background built in {:.0} s), {trials} trials",
        build.as_secs_f64()
    );
    eprintln!(
        "  {}",
        summary(
            "server sees grant",
            results.iter().map(|t| t.server_ms).collect()
        )
    );
    eprintln!(
        "  {}",
        summary(
            "bob decrypts     ",
            results.iter().map(|t| t.bob_ms).collect()
        )
    );
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let flag = |name: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let accounts: Vec<usize> = flag("--accounts")
        .unwrap_or_else(|| "0,100".into())
        .split(',')
        .map(|s| s.parse().expect("--accounts"))
        .collect();
    let trials: u32 = flag("--trials").map_or(10, |s| s.parse().expect("--trials"));
    let modes: Vec<Mode> = flag("--mode")
        .unwrap_or_else(|| "baseline".into())
        .split(',')
        .map(Mode::parse)
        .collect();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    for &n in &accounts {
        for &mode in &modes {
            runtime.block_on(run(mode, n, trials));
        }
    }
}
