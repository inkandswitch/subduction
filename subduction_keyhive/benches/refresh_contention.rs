//! How long sync frames wait while the server refreshes its event cache.
//!
//! Run with:
//!
//! ```text
//! cargo bench -p subduction_keyhive --features test-utils,runtime --bench refresh_contention -- 100 200
//! ```
//!
//! A busy relay ingests keyhive events all the time, so every refresh tick
//! rebuilds. This runs that worst case on two threads, as a multi-threaded
//! server would: one thread issues a grant and refreshes the cache, back to
//! back; the other starts a sync round with a peer every 10 ms and times it.
//! Each round start reads the cache, as every inbound keyhive frame does.
//!
//! The server is shaped like Patchwork's use: per account one individual, one
//! person group and six documents; accounts in teams of five sharing a folder
//! of ten documents.

#![allow(
    missing_docs,
    unreachable_pub,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::print_stderr
)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use async_lock::Mutex;
use future_form::Sendable;
use futures::{FutureExt, executor::block_on, future::BoxFuture};
use keyhive_core::principal::group::id::GroupId;
use keyhive_crypto::{identifier::Identifier, signer::memory::MemorySigner};
use keyline::power::Power;
use nonempty::nonempty;
use rand::{rand_core::UnwrapErr, rngs::SysRng};
use sedimentree_core::loose_commit::id::CommitId;
use subduction_keyhive::{
    KeyhiveConnection, KeyhivePeerId, KeyhiveProtocol, MemoryKeyhiveStorage, SignedMessage,
    change_id::ChangeId,
    runtime::{SendableRuntimeKeyhive, init_sendable_keyhive},
};

const DOCS_PER_ACCOUNT: usize = 6;
const TEAM_SIZE: usize = 5;
const DOCS_PER_TEAM_FOLDER: usize = 10;
const FRAME_EVERY: Duration = Duration::from_millis(10);
const RUN_FOR: Duration = Duration::from_secs(10);

/// Drops what it sends: only the time to start a round matters here.
#[derive(Debug, Clone)]
struct Sink(KeyhivePeerId);

#[derive(Debug, thiserror::Error)]
#[error("unreachable")]
struct Never;

impl KeyhiveConnection<Sendable> for Sink {
    type SendError = Never;

    fn peer_id(&self) -> KeyhivePeerId {
        self.0.clone()
    }

    fn send(&self, _message: SignedMessage) -> BoxFuture<'_, Result<(), Never>> {
        async { Ok(()) }.boxed()
    }
}

type Proto = KeyhiveProtocol<SendableRuntimeKeyhive, Sink, MemoryKeyhiveStorage, Sendable>;

fn head(n: u32) -> ChangeId {
    let mut bytes = [0u8; 32];
    bytes[..4].copy_from_slice(&n.to_le_bytes());
    ChangeId::new(CommitId::new(bytes))
}

async fn keyhive() -> SendableRuntimeKeyhive {
    let signer = MemorySigner::generate(&mut UnwrapErr(SysRng));
    init_sendable_keyhive(signer).await.expect("keyhive").0
}

async fn build(
    accounts: usize,
) -> (
    Arc<Proto>,
    SendableRuntimeKeyhive,
    Vec<KeyhivePeerId>,
    Vec<GroupId>,
) {
    let signer = MemorySigner::generate(&mut UnwrapErr(SysRng));
    let (kh, server_id, card) = init_sendable_keyhive(signer).await.expect("server");
    let mut peers = Vec::with_capacity(accounts);
    let mut persons = Vec::with_capacity(accounts);
    let mut n = 0u32;
    let mut next = || {
        n += 1;
        head(n)
    };

    for _ in 0..accounts {
        let p = keyhive().await;
        kh.receive_contact_card(&p.generate_contact_card().await.expect("cc"))
            .await
            .expect("receive cc");
        let pid: Identifier = p.id().into();
        peers.push(KeyhivePeerId::from_bytes(pid.to_bytes()));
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

    let proto = Arc::new(KeyhiveProtocol::new(
        Arc::new(Mutex::new(kh.clone())),
        MemoryKeyhiveStorage::new(),
        server_id,
        card.to_bytes(),
    ));
    (proto, kh, peers, persons)
}

fn pct(sorted: &[Duration], p: f64) -> f64 {
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i].as_secs_f64() * 1e3
}

fn probe(accounts: usize) {
    let (proto, kh, peers, persons) = block_on(build(accounts));
    let peer = peers[accounts / 2].clone();
    block_on(proto.add_peer(peer.clone(), Sink(peer.clone())));
    block_on(proto.refresh_cache()).expect("warm refresh");

    let stop = Arc::new(AtomicBool::new(false));
    let refresher = {
        let (proto, stop) = (Arc::clone(&proto), Arc::clone(&stop));
        thread::spawn(move || {
            let mut times = Vec::new();
            let mut n = 1_000_000u32;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                block_on(async {
                    let doc = kh
                        .generate_doc(vec![], nonempty![head(n)])
                        .await
                        .expect("doc");
                    kh.add_member(
                        Identifier::from(persons[n as usize % persons.len()]),
                        doc,
                        Power::Read,
                    )
                    .await
                    .expect("grant");
                });
                let start = Instant::now();
                block_on(proto.refresh_cache()).expect("refresh");
                times.push(start.elapsed());
            }
            times
        })
    };

    let mut frames = Vec::new();
    let end = Instant::now() + RUN_FOR;
    while Instant::now() < end {
        let start = Instant::now();
        block_on(proto.sync_keyhive(Some(&peer))).expect("round start");
        frames.push(start.elapsed());
        thread::sleep(FRAME_EVERY);
    }
    stop.store(true, Ordering::Relaxed);
    let rebuilds = refresher.join().expect("refresher");

    frames.sort();
    let refresh_ms =
        rebuilds.iter().map(Duration::as_secs_f64).sum::<f64>() * 1e3 / rebuilds.len() as f64;
    eprintln!(
        "{accounts:5} | {:9} | {:10.1} | {:6} | {:8.2} | {:8.2} | {:8.2} | {:8.2}",
        rebuilds.len(),
        refresh_ms,
        frames.len(),
        pct(&frames, 0.5),
        pct(&frames, 0.95),
        pct(&frames, 0.99),
        frames.last().map_or(0.0, |d| d.as_secs_f64() * 1e3),
    );
}

fn main() {
    let sizes: Vec<usize> = std::env::args()
        .skip(1)
        .filter_map(|a| a.parse().ok())
        .collect();
    let sizes = if sizes.is_empty() {
        vec![50, 100, 200]
    } else {
        sizes
    };
    eprintln!("accts | refreshes | refresh ms | frames | p50 ms   | p95 ms   | p99 ms   | max ms");
    for n in sizes {
        probe(n);
    }
}
