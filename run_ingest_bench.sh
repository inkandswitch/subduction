#!/usr/bin/env bash
#
# Compare automerge-document ingestion performance:
#   CURRENT  = the automerge the workspace pins (git "fragments" branch)
#   LOCAL    = the branch checked out at ~/automerge (rust/automerge)
#
# Builds a benchmark binary for each version, then runs them INTERLEAVED
# (cur, loc, cur, loc, ...) with a discarded warmup pass so any thermal/load
# drift hits both versions equally and cancels in the comparison.
#
# Self-contained: run once, approve once.
#   bash run_ingest_bench.sh
#
set -uo pipefail

REPO="/Users/orion/subduction"
LOCAL_AM="/Users/orion/automerge/rust/automerge"
OUT="/tmp/ingest-bench-results"
RUNS=3                # measured runs per version (plus 1 discarded warmup)

GIT_DEP='automerge = { git = "https://github.com/automerge/automerge", branch = "fragments" }'
PATH_DEP="automerge = { path = \"${LOCAL_AM}\" }"

cd "$REPO" || exit 1
mkdir -p "$OUT"

# Always restore the pristine dependency on exit, even on error/Ctrl-C.
trap 'git -C "$REPO" checkout Cargo.toml Cargo.lock >/dev/null 2>&1 || true' EXIT

# Extract the built bench executable path from cargo's JSON output.
bench_bin() {
  cargo bench -p automerge_subduction_ingest --bench ingest --no-run \
      --message-format=json 2>/dev/null \
  | python3 -c "import sys,json
for l in sys.stdin:
    try: o=json.loads(l)
    except: continue
    if o.get('reason')=='compiler-artifact' and o.get('target',{}).get('name')=='ingest' and o.get('executable'):
        print(o['executable'])"
}

echo '== [1/4] Building CURRENT (git fragments) bench binary =='
git checkout Cargo.toml Cargo.lock >/dev/null 2>&1 || true
CUR_BIN="$(bench_bin)"
[ -x "$CUR_BIN" ] || { echo "FAILED to build current bench binary"; exit 1; }
cp "$CUR_BIN" "$OUT/ingest-cur"
echo "   -> $OUT/ingest-cur"

echo "== [2/4] Building LOCAL ($LOCAL_AM) bench binary =="
# Repoint the automerge dependency to the local checkout.
python3 - "$GIT_DEP" "$PATH_DEP" <<'PY'
import sys, pathlib
old, new = sys.argv[1], sys.argv[2]
p = pathlib.Path("Cargo.toml")
s = p.read_text()
assert old in s, "could not find the git automerge dependency line to swap"
p.write_text(s.replace(old, new))
PY
LOC_BIN="$(bench_bin)"
if [ ! -x "$LOC_BIN" ]; then
  echo "FAILED to build local bench binary (API incompatible?)"; exit 1
fi
cp "$LOC_BIN" "$OUT/ingest-loc"
echo "   -> $OUT/ingest-loc"
git checkout Cargo.toml Cargo.lock >/dev/null 2>&1 || true

echo "== [3/4] Running interleaved benchmarks (1 warmup + $RUNS measured each) =="
ARGS="--bench --noplot"
for r in w $(seq 1 "$RUNS"); do
  label="$r"; [ "$r" = w ] && label="warmup(discarded)"
  echo "   run $label: current ..."
  "$OUT/ingest-cur" $ARGS --save-baseline "cur_$r" > "$OUT/cur_$r.txt" 2>&1
  echo "   run $label: local   ..."
  "$OUT/ingest-loc" $ARGS --save-baseline "loc_$r" > "$OUT/loc_$r.txt" 2>&1
done

echo '== [4/4] Summary (median of measured runs; warmup excluded) =='
RUNS="$RUNS" OUT="$OUT" python3 <<'PY'
import re, statistics, os, glob
OUT=os.environ["OUT"]; RUNS=int(os.environ["RUNS"])
unit_us={'ns':1e-3,'µs':1.0,'us':1.0,'ms':1e3,'s':1e6}
def parse(fp):
    # Result blocks look like either:
    #   ingest/bundle_cached/2015
    #                       time:   [lo med hi]
    # or, on a single line:
    #   ingest/ingest_full/2015 time:   [lo med hi]
    # "Benchmarking ingest/...: Analyzing" progress lines do NOT start with
    # "ingest/", so they are ignored. With a fresh --save-baseline there is no
    # "change:" block, so each bench prints exactly one median we keep.
    res={}; cur=None
    for line in open(fp, encoding='utf-8', errors='replace'):
        m=re.match(r'ingest/(\S+)', line)
        if m: cur=m.group(1)
        mt=re.search(r'time:\s*\[\s*([\d.]+)\s*(\w?s)\s+([\d.]+)\s*(\w?s)\s+([\d.]+)\s*(\w?s)', line)
        if mt and cur and cur not in res:
            res[cur]=float(mt.group(3))*unit_us[mt.group(4)]
    return res
def collect(prefix):
    agg={}
    for r in range(1, RUNS+1):
        fp=f"{OUT}/{prefix}_{r}.txt"
        if not os.path.exists(fp): continue
        for k,v in parse(fp).items(): agg.setdefault(k,[]).append(v)
    return agg
cur=collect("cur"); loc=collect("loc")
order=['fragments_cached/2015','fragments_loose/2015','bundle_cached/2015','bundle_loose/2015','ingest_full/2015',
       'fragments_cached/21650','fragments_loose/21650','bundle_cached/21650','bundle_loose/21650','ingest_full/21650']
def fmt(us): return f"{us:.1f}us" if us<1000 else (f"{us/1e3:.2f}ms" if us<1e6 else f"{us/1e6:.3f}s")
keys=[k for k in order if k in cur or k in loc] or sorted(set(cur)|set(loc))
print(f"\n{'bench':24} {'current med':>12} {'local med':>12} {'Δ':>8}  spread(cur/loc)")
print("-"*74)
for k in keys:
    c=cur.get(k,[]); l=loc.get(k,[])
    if not c or not l:
        print(f"{k:24}  (missing data)"); continue
    cm=statistics.median(c); lm=statistics.median(l)
    d=(lm-cm)/cm*100
    cspr=(max(c)-min(c))/cm*100 if len(c)>1 else 0
    lspr=(max(l)-min(l))/lm*100 if len(l)>1 else 0
    print(f"{k:24} {fmt(cm):>12} {fmt(lm):>12} {d:>+7.1f}%  ±{cspr:.0f}%/±{lspr:.0f}%")
print("\nRule of thumb: trust a Δ only when it is larger than both spreads.")
print("The two heaviest, lowest-variance rows (bundle_cached/21650, ingest_full/21650)")
print("are the most reliable end-to-end signal.")
print(f"\nRaw criterion logs: {OUT}/cur_*.txt and {OUT}/loc_*.txt")
PY

echo
echo "Done. Dependency restored to git 'fragments' (see: git status)."
