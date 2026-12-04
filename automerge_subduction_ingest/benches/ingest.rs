//! Benchmark for the Automerge-document ingestion hot path.
//!
//! Mirrors the automerge work done by `ingest_automerge` in `src/main.rs`:
//! decomposing a document into sedimentree fragments via
//! [`Automerge::fragments`] and re-encoding them via
//! [`Automerge::bundle_fragments`]. These two calls are the only part of the
//! ingest path that touches automerge, and they exercise the storage /
//! change-column / bundle-builder code that differs between automerge
//! versions.
//!
//! The document under test is built by replaying the canonical
//! `edit-trace` (`benches/edits.json`, ~260k single-character edits),
//! committing periodically so the change graph has many changes across
//! several fragment levels (a single transaction would collapse to one
//! change and make `fragments(..)` trivial).

use std::time::Duration;

use automerge::{Automerge, ObjType, ROOT, transaction::Transactable};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

/// One editing-trace command: `(position, delete_count, inserted_text)`.
type Command = (usize, isize, String);

/// Parse the edit trace shipped alongside this benchmark.
fn load_trace() -> Vec<Command> {
    let contents = include_str!("edits.json");
    let edits: serde_json::Value =
        serde_json::from_str(contents).expect("edits.json is valid JSON");
    let arr = edits.as_array().expect("edits.json is an array");
    let mut commands = Vec::with_capacity(arr.len());
    for edit in arr {
        let e = edit.as_array().expect("each edit is an array");
        let pos = e[0].as_u64().expect("pos is u64") as usize;
        let del = e[1].as_i64().expect("del is i64") as isize;
        let mut vals = String::new();
        for v in &e[2..] {
            vals.push_str(v.as_str().expect("value is a string"));
        }
        commands.push((pos, del, vals));
    }
    commands
}

/// Replay `commands`, committing once every `batch` edits, so the resulting
/// document has roughly `commands.len() / batch` changes.
fn build_doc(commands: &[Command], batch: usize) -> Automerge {
    let mut doc = Automerge::new();
    let text = {
        let mut tx = doc.transaction();
        let text = tx.put_object(ROOT, "text", ObjType::Text).unwrap();
        tx.commit();
        text
    };

    let mut tx = doc.transaction();
    for (i, (pos, del, vals)) in commands.iter().enumerate() {
        tx.splice_text(&text, *pos, *del, vals).unwrap();
        if (i + 1) % batch == 0 {
            tx.commit();
            tx = doc.transaction();
        }
    }
    tx.commit();
    doc
}

fn bench_ingest(c: &mut Criterion) {
    let commands = load_trace();

    // Target change counts. `batch` is chosen so the document ends up with
    // roughly this many changes; more changes => deeper/wider fragment trees.
    let targets = [2_000usize, 20_000usize];

    let mut group = c.benchmark_group("ingest");
    group
        .sample_size(50)
        .measurement_time(Duration::from_secs(15));

    for &target in &targets {
        let batch = (commands.len() / target).max(1);
        let doc = build_doc(&commands, batch);
        let change_count = doc.get_changes_meta(&[]).len();

        group.throughput(Throughput::Elements(change_count as u64));

        // Decompose into fragments (levels 1+ = "cached", level 0 = "loose").
        group.bench_with_input(
            BenchmarkId::new("fragments_cached", change_count),
            &doc,
            |b, doc| b.iter(|| doc.fragments(1..)),
        );
        group.bench_with_input(
            BenchmarkId::new("fragments_loose", change_count),
            &doc,
            |b, doc| b.iter(|| doc.fragments(0..=0)),
        );

        // Re-encode the fragments into wire bytes (the bundle-builder path).
        let cached = doc.fragments(1..);
        let loose = doc.fragments(0..=0);
        group.bench_with_input(
            BenchmarkId::new("bundle_cached", change_count),
            &doc,
            |b, doc| b.iter(|| doc.bundle_fragments(cached.iter().cloned())),
        );
        group.bench_with_input(
            BenchmarkId::new("bundle_loose", change_count),
            &doc,
            |b, doc| b.iter(|| doc.bundle_fragments(loose.iter().cloned())),
        );

        // The full automerge portion of `ingest_automerge`: both decompose
        // calls plus both bundle calls.
        group.bench_with_input(
            BenchmarkId::new("ingest_full", change_count),
            &doc,
            |b, doc| {
                b.iter(|| {
                    let cached = doc.fragments(1..);
                    let loose = doc.fragments(0..=0);
                    let cached_bytes = doc.bundle_fragments(cached.iter().cloned());
                    let loose_bytes = doc.bundle_fragments(loose.iter().cloned());
                    (cached_bytes, loose_bytes)
                })
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_ingest);
criterion_main!(benches);
