#!/usr/bin/env bash
#
# Subduction sync time for each egwalker document, between two local nodes,
# with and without the automerge hashless changes:
#   BASELINE = subduction 60ec719 (the commit before the move to
#              automerge::next), which builds against released automerge 0.11.0
#   HASHLESS = this checkout, which builds against ../automerge (automerge::next)
#
# Subduction itself is the same code in both; only the automerge version and
# the ingestion that goes with it differ. Ingestion is not timed.
#
# The two binaries run interleaved (base, hashless, base, ...) so load drift on
# the machine hits both equally.
#
#   bash run_sync_bench.sh
#
set -euo pipefail

REPO="$(cd "$(dirname "$0")" && pwd)"
BASE_COMMIT="${BASE_COMMIT:-60ec719}"
BASE_DIR="${BASE_DIR:-$REPO/../subduction-sync-bench-baseline}"
DOCS_DIR="${DOCS_DIR:-$REPO/../automerge/rust/benchmark-battery/egwalker-paper}"
OUT="${OUT:-$REPO/target/sync-bench-results}"
ROUNDS="${ROUNDS:-3}"     # runs of each binary
ITERS="${ITERS:-10}"      # measured syncs per document per run
EX="automerge_subduction_ingest/examples/sync_bench"

mkdir -p "$OUT"

echo "== [1/4] Baseline worktree at $BASE_COMMIT =="
if [ ! -d "$BASE_DIR" ]; then
  git -C "$REPO" worktree add --detach "$BASE_DIR" "$BASE_COMMIT"
fi
mkdir -p "$BASE_DIR/$EX"
cp "$REPO/$EX/main.rs" "$BASE_DIR/$EX/main.rs"
cp "$REPO/$EX/am_automerge_0_11.rs" "$BASE_DIR/$EX/am.rs"
if ! grep -q tokio_server "$BASE_DIR/automerge_subduction_ingest/Cargo.toml"; then
  python3 - "$BASE_DIR/automerge_subduction_ingest/Cargo.toml" <<'PY'
import pathlib, sys
p = pathlib.Path(sys.argv[1]); s = p.read_text()
old = "[dev-dependencies]\n"
assert old in s
p.write_text(s.replace(old, old + 'subduction_websocket = { workspace = true, features = ["tokio_client", "tokio_server"] }\n', 1))
PY
fi

echo "== [2/4] Building both binaries (release) =="
(cd "$BASE_DIR" && cargo build --release -q -p automerge_subduction_ingest --example sync_bench)
(cd "$REPO" && cargo build --release -q -p automerge_subduction_ingest --example sync_bench)
cp "$BASE_DIR/target/release/examples/sync_bench" "$OUT/sync_bench-baseline"
cp "$REPO/target/release/examples/sync_bench" "$OUT/sync_bench-hashless"

echo "== [3/4] Running interleaved ($ROUNDS rounds x $ITERS syncs per document) =="
rm -f "$OUT"/baseline_*.jsonl "$OUT"/hashless_*.jsonl
for r in $(seq 1 "$ROUNDS"); do
  for v in baseline hashless; do
    echo "   round $r: $v"
    "$OUT/sync_bench-$v" --dir "$DOCS_DIR" --iters "$ITERS" > "$OUT/${v}_$r.jsonl"
  done
done

echo "== [4/4] Summary (median over all measured syncs) =="
OUT="$OUT" python3 <<'PY'
import glob, json, os, statistics
OUT = os.environ["OUT"]
def collect(label):
    docs = {}
    for fp in sorted(glob.glob(f"{OUT}/{label}_*.jsonl")):
        for line in open(fp):
            o = json.loads(line)
            d = docs.setdefault(o["doc"], {"sync": [], "load": [], "meta": o})
            d["sync"] += o["sync_ms"]; d["load"] += o["load_ms"]
    return docs
base, hl = collect("baseline"), collect("hashless")
med = statistics.median
def spread(xs): return (max(xs) - min(xs)) / med(xs) * 100
print(f"\n{'doc':4} {'changes':>8} | {'blobs b/h':>13} {'KB b/h':>13} | {'sync base':>10} {'sync hashl':>10} {'delta':>7} {'spread b/h':>11} | {'load base':>10} {'load hashl':>10}")
print("-" * 118)
for doc in base:
    if doc not in hl: continue
    b, h = base[doc], hl[doc]
    bm, hm = b["meta"], h["meta"]
    bs, hs = med(b["sync"]), med(h["sync"])
    print(f"{doc:4} {bm['changes']:>8} | "
          f"{bm['fragments']+bm['loose']:>6}/{hm['fragments']+hm['loose']:<6} "
          f"{bm['blob_bytes']/1024:>6.0f}/{hm['blob_bytes']/1024:<6.0f} | "
          f"{bs:>8.2f}ms {hs:>8.2f}ms {(hs-bs)/bs*100:>+6.1f}% "
          f"{spread(b['sync']):>4.0f}%/{spread(h['sync']):<4.0f}% | "
          f"{med(b['load']):>8.2f}ms {med(h['load']):>8.2f}ms")
print("\nsync = node B pulling the document from node A over a localhost WebSocket.")
print("load = rebuilding the Automerge document from the pulled blobs (not part of sync).")
print("Trust a delta only when it is larger than both spreads.")
print(f"Raw results: {OUT}/*.jsonl")
PY
