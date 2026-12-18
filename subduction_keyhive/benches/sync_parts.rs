//! Timing probe: where a keyhive grant spends its time on a relay server.
//!
//! Run with:
//!
//! ```text
//! cargo bench -p subduction_keyhive --features test-utils --bench sync_parts
//! ```
//!
//! Builds a server keyhive shaped like Patchwork's use (per account: one
//! individual, one person group, six documents; accounts grouped into teams
//! that share a folder of documents) and times each server-side step a grant
//! passes through. Plain wall-clock averages, not criterion: the point is the
//! relative size of the parts, at sizes too large for criterion's sampling.

#![allow(
    missing_docs,
    unreachable_pub,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::print_stderr
)]

use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};

use futures::executor::block_on;
use keyhive_core::principal::group::id::GroupId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use nonempty::nonempty;
use subduction_keyhive::{
    KeyhivePeerId, RoundStart, SyncMode,
    test_utils::{
        SimpleKeyhive, TestProtocol, create_channel_pair, keyhive_peer_id, make_keyhive,
        make_protocol_with_shared_keyhive,
    },
};

const DOCS_PER_ACCOUNT: usize = 6;
const TEAM_SIZE: usize = 5;
const DOCS_PER_TEAM_FOLDER: usize = 10;

struct Server {
    proto: TestProtocol,
    kh: SimpleKeyhive,
    peers: Vec<KeyhivePeerId>,
    person_groups: Vec<GroupId>,
}

async fn build(accounts: usize) -> Server {
    let kh = make_keyhive().await;
    let mut peers = Vec::with_capacity(accounts);
    let mut person_groups = Vec::with_capacity(accounts);
    let mut fill: u8 = 0;
    let mut next_head = || {
        fill = fill.wrapping_add(1);
        [fill; 32]
    };

    for _ in 0..accounts {
        let p = make_keyhive().await;
        kh.receive_contact_card(&p.generate_contact_card().await.expect("cc"))
            .await
            .expect("receive cc");
        let pid: Identifier = p.id().into();
        peers.push(keyhive_peer_id(&p));

        let person = kh.generate_group(vec![]).await.expect("group");
        kh.add_member(pid, person, Power::Admin)
            .await
            .expect("add to person");
        for _ in 0..DOCS_PER_ACCOUNT {
            let doc = kh
                .generate_doc(vec![], nonempty![next_head()])
                .await
                .expect("doc");
            kh.add_member(Identifier::from(person), doc, Power::Edit)
                .await
                .expect("add person to doc");
        }
        person_groups.push(person);
    }

    for team in person_groups.chunks(TEAM_SIZE) {
        let team_group = kh.generate_group(vec![]).await.expect("team");
        for person in team {
            kh.add_member(Identifier::from(*person), team_group, Power::Edit)
                .await
                .expect("add person to team");
        }
        for _ in 0..DOCS_PER_TEAM_FOLDER {
            let doc = kh
                .generate_doc(vec![], nonempty![next_head()])
                .await
                .expect("folder doc");
            kh.add_member(Identifier::from(team_group), doc, Power::Edit)
                .await
                .expect("add team to doc");
        }
    }

    let (proto, _shared, _storage) = make_protocol_with_shared_keyhive(kh.clone()).await;
    Server {
        proto,
        kh,
        peers,
        person_groups,
    }
}

fn avg<F: FnMut()>(runs: u32, mut f: F) -> Duration {
    let start = Instant::now();
    for _ in 0..runs {
        f();
    }
    start.elapsed() / runs
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

fn probe(accounts: usize) {
    let build_start = Instant::now();
    let server = block_on(build(accounts));
    let build_time = build_start.elapsed();
    let proto = &server.proto;

    let snapshot = block_on(proto.all_agent_events(&BTreeSet::new())).expect("snapshot");
    let entries: usize = snapshot.agent_hashes.values().map(BTreeSet::len).sum();

    let t_total_ops = avg(20, || {
        block_on(proto.total_ops()).expect("total_ops");
    });
    let t_rebuild = avg(3, || {
        block_on(proto.all_agent_events(&BTreeSet::new())).expect("rebuild");
    });

    // Steady state: the cache already holds every event's bytes, one grant
    // arrives, and the refresh tick rebuilds.
    block_on(proto.refresh_cache()).expect("first refresh");
    let new_doc = block_on(server.kh.generate_doc(vec![], nonempty![[0xEE; 32]])).expect("doc");
    block_on(server.kh.add_member(
        Identifier::from(server.person_groups[0]),
        new_doc,
        Power::Read,
    ))
    .expect("grant");
    let start = Instant::now();
    block_on(proto.refresh_cache()).expect("refresh after grant");
    let t_refresh_after_grant = start.elapsed();

    // One peer's round start, served from the warm cache vs. computed live
    // (a cache miss: a peer the last refresh did not know, or an empty pair).
    let peer = &server.peers[accounts / 2];
    let (to_peer, from_server) = create_channel_pair(proto.peer_id(), peer);
    block_on(proto.add_peer(peer.clone(), to_peer.clone()));
    block_on(proto.mark_speaking_for_test(peer));
    let t_round_cached = avg(20, || {
        let started = block_on(proto.sync_with_peer(peer, SyncMode::Full)).expect("sync cached");
        assert_eq!(started, RoundStart::Started);
        from_server.inbound_rx.try_recv().expect("request sent");
    });
    let (cold, _shared, _storage) = block_on(make_protocol_with_shared_keyhive(server.kh.clone()));
    block_on(cold.add_peer(peer.clone(), to_peer.clone()));
    block_on(cold.mark_speaking_for_test(peer));
    let t_round_live = avg(5, || {
        let started = block_on(cold.sync_with_peer(peer, SyncMode::Full)).expect("sync live");
        assert_eq!(started, RoundStart::Started);
        from_server.inbound_rx.try_recv().expect("request sent");
    });

    // A frame handled on the same thread as a refresh waits for all of it,
    // since the rebuild never yields: what a single-threaded (Wasm) peer sees.
    // Rounds on other threads no longer wait; see `refresh_contention`.
    let new_doc2 = block_on(server.kh.generate_doc(vec![], nonempty![[0xEF; 32]])).expect("doc");
    block_on(server.kh.add_member(
        Identifier::from(server.person_groups[1]),
        new_doc2,
        Power::Read,
    ))
    .expect("grant");
    let start = Instant::now();
    let frame_done = block_on(async {
        let (refreshed, frame) = futures::join!(proto.refresh_cache(), async {
            let started = proto
                .sync_with_peer(peer, SyncMode::Full)
                .await
                .expect("sync");
            assert_eq!(started, RoundStart::Started);
            start.elapsed()
        });
        refreshed.expect("refresh");
        frame
    });
    from_server.inbound_rx.try_recv().expect("request sent");

    eprintln!(
        "{accounts:5} | {:5} | {:7} | {:7} | {:6.0} | {:8.3} | {:8.1} | {:8.1} | {:7.3} | {:7.1} | {:7.1}",
        snapshot.agent_count(),
        snapshot.event_count(),
        entries,
        build_time.as_secs_f64(),
        ms(t_total_ops),
        ms(t_rebuild),
        ms(t_refresh_after_grant),
        ms(t_round_cached),
        ms(t_round_live),
        ms(frame_done),
    );
}

fn main() {
    let sizes: Vec<usize> = std::env::args()
        .skip(1)
        .filter_map(|a| a.parse().ok())
        .collect();
    let sizes = if sizes.is_empty() {
        vec![25, 50, 100, 200]
    } else {
        sizes
    };
    eprintln!(
        "accts | agents|  events | entries | build s| total_ops| rebuild  | refresh  | round   | round   | frame"
    );
    eprintln!(
        "      |       |         |         |        |  ms      | ms       | +1 grant | cached  | live    | waits ms"
    );
    for n in sizes {
        probe(n);
    }
}
