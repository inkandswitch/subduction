//! Load time for a document kept as a snapshot plus Subduction's records.
//!
//! For each `.am` file in `--dir`, three ways to rebuild the document:
//!
//! * `save`: `Automerge::load(save)`.
//! * `save+blobs`: `load(save)`, then `load_incremental` of every blob
//!   Subduction holds. Every change is a duplicate, so this is the cost of
//!   letting automerge throw them out.
//! * `blobs`: one `load` of every blob Subduction holds, no snapshot.
//!
//! "Every blob Subduction holds" is the pruned tree: the fragments that
//! survive minimization and the loose commits no fragment covers.
//!
//! Prints one JSON line per document, times in milliseconds (median).
//!
//! ```sh
//! cargo run --release -p automerge_subduction_ingest --example load_bench -- \
//!     --dir ../automerge/rust/benchmark-battery/egwalker-paper --iters 15
//! ```

use std::{collections::HashSet, path::PathBuf, time::Instant};

use automerge::next::Automerge;
use automerge_subduction_ingest::ingest_automerge;
use eyre::{Result, WrapErr, eyre};
use sedimentree_core::{
    blob::{Blob, BlobMeta, has_meta::HasBlobMeta},
    depth::CountLeadingZeroBytes,
    id::SedimentreeId,
};

fn median_ms(mut samples: Vec<f64>) -> f64 {
    samples.sort_by(f64::total_cmp);
    samples.get(samples.len() / 2).copied().unwrap_or(f64::NAN)
}

fn time<T>(iters: usize, mut run: impl FnMut() -> Result<T>) -> Result<(f64, T)> {
    let mut samples = Vec::with_capacity(iters);
    let mut last = None;
    for _ in 0..iters {
        let start = Instant::now();
        let out = run()?;
        samples.push(start.elapsed().as_secs_f64() * 1000.0);
        last = Some(out);
    }
    let out = last.ok_or_else(|| eyre!("--iters must be at least 1"))?;
    Ok((median_ms(samples), out))
}

fn main() -> Result<()> {
    let mut dir = None;
    let mut iters = 15usize;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" => dir = args.next().map(PathBuf::from),
            "--iters" => {
                iters = args
                    .next()
                    .ok_or_else(|| eyre!("--iters needs a value"))?
                    .parse()?;
            }
            other => return Err(eyre!("unknown argument {other}")),
        }
    }
    let dir = dir.ok_or_else(|| eyre!("--dir is required"))?;

    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "am"))
        .collect();
    files.sort();

    for path in files {
        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("?")
            .to_owned();
        let bytes = std::fs::read(&path).wrap_err_with(|| format!("reading {}", path.display()))?;
        let doc = Automerge::load(&bytes).wrap_err("failed to parse automerge document")?;
        let changes = doc.num_changes();
        let heads = doc.get_heads();
        let save = doc.save();

        // What a pruned Subduction tree holds for this document.
        let ingested = ingest_automerge(&doc, SedimentreeId::new([7; 32]))?;
        let minimal = ingested.sedimentree.minimize(&CountLeadingZeroBytes);
        let kept: HashSet<_> = minimal
            .fragments()
            .map(|f| f.blob_meta().digest())
            .chain(minimal.loose_commits().map(|c| c.blob_meta().digest()))
            .collect();
        let blobs: Vec<&Blob> = ingested
            .blobs
            .iter()
            .filter(|b| kept.contains(&BlobMeta::new(b).digest()))
            .collect();
        let all: Vec<u8> = blobs.iter().flat_map(|b| b.as_slice()).copied().collect();

        let (save_ms, _) = time(iters, || Ok(Automerge::load(&save)?))?;
        let (both_ms, both) = time(iters, || {
            let mut doc = Automerge::load(&save)?;
            doc.load_incremental(&all)?;
            Ok(doc)
        })?;
        let (blobs_ms, alone) = time(iters, || Ok(Automerge::load(&all)?))?;

        // The save as the opening bytes, the blobs after it, in one call.
        let mut joined = save.clone();
        joined.extend_from_slice(&all);
        let (joined_ms, one_call) = time(iters, || {
            let mut doc = Automerge::new();
            doc.load_incremental(&joined)?;
            Ok(doc)
        })?;
        if one_call.num_changes() != changes || one_call.get_heads() != heads {
            return Err(eyre!("{name}: save++blobs did not rebuild the document"));
        }

        for (what, rebuilt) in [("save+blobs", &both), ("blobs", &alone)] {
            if rebuilt.num_changes() != changes || rebuilt.get_heads() != heads {
                return Err(eyre!("{name}: {what} did not rebuild the document"));
            }
        }

        println!(
            "{{\"doc\":\"{name}\",\"changes\":{changes},\"save_bytes\":{},\"blob_bytes\":{},\
             \"fragments\":{},\"loose\":{},\"save_ms\":{save_ms:.2},\"save_plus_blobs_ms\":{both_ms:.2},\
             \"blobs_ms\":{blobs_ms:.2},\"joined_ms\":{joined_ms:.2}}}",
            save.len(),
            all.len(),
            minimal.fragments().count(),
            minimal.loose_commits().count(),
        );
    }
    Ok(())
}
