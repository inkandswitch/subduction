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

use std::time::{Duration, Instant};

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

    let all = block_on(server.kh.all_agent_events()).expect("all agent events");
    let (agents, events) = (all.agents().len(), all.event_count());

    let t_total_ops = avg(20, || {
        block_on(proto.total_ops()).expect("total_ops");
    });

    // One peer's round start while keyhive is unchanged, so its events come
    // from keyhive's cache.
    let peer = &server.peers[accounts / 2];
    let (to_peer, from_server) = create_channel_pair(proto.peer_id(), peer);
    block_on(proto.add_peer(peer.clone(), to_peer));
    block_on(proto.mark_speaking_for_test(peer));
    let t_round = avg(20, || {
        let started = block_on(proto.sync_with_peer(peer, SyncMode::Full)).expect("sync");
        assert_eq!(started, RoundStart::Started);
        from_server.inbound_rx.try_recv().expect("request sent");
    });

    // The first round start after a grant, which recomputes keyhive's cache.
    let new_doc = block_on(server.kh.generate_doc(vec![], nonempty![[0xEE; 32]])).expect("doc");
    block_on(server.kh.add_member(
        Identifier::from(server.person_groups[0]),
        new_doc,
        Power::Read,
    ))
    .expect("grant");
    let start = Instant::now();
    let started = block_on(proto.sync_with_peer(peer, SyncMode::Full)).expect("sync after grant");
    assert_eq!(started, RoundStart::Started);
    let t_round_after_grant = start.elapsed();
    from_server.inbound_rx.try_recv().expect("request sent");

    eprintln!(
        "{accounts:5} | {agents:6} | {events:7} | {:6.0} | {:8.3} | {:8.3} | {:8.1}",
        build_time.as_secs_f64(),
        ms(t_total_ops),
        ms(t_round),
        ms(t_round_after_grant),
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
    eprintln!("accts | agents |  events | build s| total_ops| round    | round");
    eprintln!("      |        |         |        |  ms      | ms       | +1 grant ms");
    for n in sizes {
        probe(n);
    }
}
