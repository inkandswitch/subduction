# Project-specific commands not covered by nix-command-utils built-in modules
{
  pkgs,
  system,
  cmd,
  wasm-bodge,
}: let
  cargo = "${pkgs.cargo}/bin/cargo";
  grep = "${pkgs.gnugrep}/bin/grep";
  # Grafana 13 replaced the `grafana-server` binary with a `server`
  # subcommand on the unified `grafana` binary.
  grafana-bin = "${pkgs.grafana}/bin/grafana";
  grafana-homepath = "${pkgs.grafana}/share/grafana";
  pnpm = "${pkgs.pnpm}/bin/pnpm";
  playwright = "${pnpm} --dir=./subduction_wasm exec playwright";
  loki = "${pkgs.grafana-loki}/bin/loki";
  prometheus = "${pkgs.prometheus}/bin/prometheus";
  wasm-bodge-bin = "${wasm-bodge}/bin/wasm-bodge";
  wasm-pack = "${pkgs.wasm-pack}/bin/wasm-pack";

  # Multi-crate wasm builds (project-specific)
  # Build each crate individually with -p to avoid pulling in unrelated features.
  release = {
    "release:wasm:all" = cmd "Build all JS-wrapped wasm libraries for release"
      ''
        set -e

        echo "===> Building sedimentree_wasm..."
        ${cargo} build --release -p sedimentree_wasm --target wasm32-unknown-unknown
        cd "$WORKSPACE_ROOT/sedimentree_wasm"
        ${pnpm} build

        echo "===> Building subduction_wasm..."
        ${cargo} build --release -p subduction_wasm --target wasm32-unknown-unknown
        cd "$WORKSPACE_ROOT/subduction_wasm"
        ${pnpm} build

        echo "===> Building automerge_subduction_wasm..."
        ${cargo} build --release -p automerge_subduction_wasm --target wasm32-unknown-unknown
        cd "$WORKSPACE_ROOT/automerge_subduction_wasm"
        ${pnpm} build

        echo ""
        echo "✓ All wasm packages built"

        wasm:sizes
      '';
  };

  build = {
    "build:wasm:all" = cmd "Build all JS-wrapped Wasm libraries"
      ''
        set -e

        echo "===> Building sedimentree_wasm..."
        ${cargo} build -p sedimentree_wasm --target wasm32-unknown-unknown
        cd "$WORKSPACE_ROOT/sedimentree_wasm"
        ${pnpm} build

        echo "===> Building subduction_wasm..."
        ${cargo} build -p subduction_wasm --target wasm32-unknown-unknown
        cd "$WORKSPACE_ROOT/subduction_wasm"
        ${pnpm} build

        echo "===> Building automerge_subduction_wasm..."
        ${cargo} build -p automerge_subduction_wasm --target wasm32-unknown-unknown
        cd "$WORKSPACE_ROOT/automerge_subduction_wasm"
        ${pnpm} build

        echo ""
        echo "✓ All wasm packages built"
      '';
  };

  bench = {
    "bench" = cmd "Run all benchmarks (core + e2e)" ''
      set -e

      echo "===> Running sedimentree_core benchmarks..."
      ${cargo} bench --package sedimentree_core --features std --bench sedimentree

      echo ""
      echo "===> Running subduction_core benchmarks..."
      ${cargo} bench --package subduction_core --features std --bench subduction

      echo ""
      echo "===> Running e2e WebSocket benchmarks..."
      ${cargo} bench --package subduction_websocket --features tokio_client,tokio_server --bench e2e

      echo ""
      echo "✓ All benchmarks complete — results in target/criterion/"
    '';

    "bench:core" = cmd "Run sedimentree + subduction core benchmarks" ''
      set -e

      echo "===> Running sedimentree_core benchmarks..."
      ${cargo} bench --package sedimentree_core --features std --bench sedimentree

      echo ""
      echo "===> Running subduction_core benchmarks..."
      ${cargo} bench --package subduction_core --features std --bench subduction

      echo ""
      echo "✓ Core benchmarks complete"
    '';

    "bench:e2e" = cmd "Run e2e WebSocket sync benchmarks" ''
      set -e

      echo "===> Running e2e WebSocket benchmarks..."
      ${cargo} bench --package subduction_websocket --features tokio_client,tokio_server --bench e2e

      echo ""
      echo "✓ E2E benchmarks complete — results in target/criterion/"
    '';

    "bench:flame" = cmd "Profile a benchmark and open its flamegraph" ''
      set -e

      usage() {
        echo "Usage: bench:flame <package> [filter] [seconds]"
        echo ""
        echo "  package  Crate to bench (sedimentree_core, subduction_core,"
        echo "           subduction_websocket)"
        echo "  filter   Benchmark name filter (default: all)"
        echo "  seconds  Profile duration per benchmark (default: 10)"
        echo ""
        echo "Examples:"
        echo "  bench:flame sedimentree_core minimize"
        echo "  bench:flame subduction_core batch_sync 15"
        echo "  bench:flame subduction_websocket handshake"
      }

      if [ -z "''${1:-}" ]; then
        usage
        exit 1
      fi

      PACKAGE="$1"
      FILTER="''${2:-}"
      SECONDS="''${3:-10}"

      # Map package to bench target and required features
      case "$PACKAGE" in
        sedimentree_core)
          BENCH="sedimentree"
          FEATURES="--features std"
          ;;
        subduction_core)
          BENCH="subduction"
          FEATURES="--features std"
          ;;
        subduction_websocket)
          BENCH="e2e"
          FEATURES="--features tokio_client,tokio_server"
          ;;
        *)
          echo "Unknown package: $PACKAGE"
          echo ""
          usage
          exit 1
          ;;
      esac

      FILTER_ARGS=""
      if [ -n "$FILTER" ]; then
        FILTER_ARGS="$FILTER"
      fi

      echo "===> Profiling $PACKAGE::$BENCH (filter: ''${FILTER:-all}, ''${SECONDS}s per benchmark)..."
      ${pkgs.coreutils}/bin/mkdir -p target/criterion
      ${pkgs.coreutils}/bin/touch target/criterion/.bench-marker
      ${cargo} bench --package "$PACKAGE" $FEATURES --bench "$BENCH" -- $FILTER_ARGS --profile-time "$SECONDS"

      # Find the most recent flamegraph by mtime (prefer ones newer than marker)
      LATEST=$(${pkgs.findutils}/bin/find target/criterion -name "flamegraph.svg" -newer target/criterion/.bench-marker -printf '%T@ %p\n' 2>/dev/null | ${pkgs.coreutils}/bin/sort -nr | ${pkgs.coreutils}/bin/head -1 | ${pkgs.coreutils}/bin/cut -d' ' -f2- || true)

      if [ -z "$LATEST" ]; then
        # Marker exists but nothing newer — fall back to newest by mtime
        LATEST=$(${pkgs.findutils}/bin/find target/criterion -name "flamegraph.svg" -type f -printf '%T@ %p\n' 2>/dev/null | ${pkgs.coreutils}/bin/sort -nr | ${pkgs.coreutils}/bin/head -1 | ${pkgs.coreutils}/bin/cut -d' ' -f2- || true)
      fi

      if [ -n "$LATEST" ]; then
        echo ""
        echo "Flamegraphs generated. Opening: $LATEST"
        ${pkgs.xdg-utils}/bin/xdg-open "$LATEST"
        echo ""
        echo "All flamegraphs:"
        ${pkgs.findutils}/bin/find target/criterion -name "flamegraph.svg" | ${pkgs.coreutils}/bin/sort
      else
        echo ""
        echo "No flamegraphs found. Did the profiling complete?"
      fi
    '';

    "bench:flame:open" = cmd "List and open an existing flamegraph" ''
      set -e

      # Sort by mtime (newest last) so the list reads chronologically
      SVGS=$(${pkgs.findutils}/bin/find target/criterion -name "flamegraph.svg" -type f -printf '%T@ %p\n' 2>/dev/null | ${pkgs.coreutils}/bin/sort -n | ${pkgs.coreutils}/bin/cut -d' ' -f2-)

      if [ -z "$SVGS" ]; then
        echo "No flamegraphs found in target/criterion/"
        echo "Run 'bench:flame <package> [filter]' to generate one."
        exit 1
      fi

      echo "Available flamegraphs:"
      echo ""
      i=1
      while IFS= read -r svg; do
        # Strip target/criterion/ prefix and /profile/flamegraph.svg suffix
        name=$(echo "$svg" | ${pkgs.gnused}/bin/sed 's|target/criterion/||; s|/profile/flamegraph.svg||')
        printf "  [%d] %s\n" "$i" "$name"
        i=$((i + 1))
      done <<< "$SVGS"

      echo ""
      printf "Open [number or Enter for latest]: "
      read -r choice

      if [ -z "$choice" ]; then
        # Latest = last line = newest by mtime
        SELECTED=$(echo "$SVGS" | ${pkgs.coreutils}/bin/tail -1)
      else
        SELECTED=$(echo "$SVGS" | ${pkgs.gnused}/bin/sed -n "''${choice}p")
      fi

      if [ -z "$SELECTED" ]; then
        echo "Invalid selection."
        exit 1
      fi

      echo "Opening: $SELECTED"
      ${pkgs.xdg-utils}/bin/xdg-open "$SELECTED"
    '';

    "bench:heap" = cmd "Run heap allocation profiling" ''
      ${cargo} test --package sedimentree_core --test heap_profile -- --nocapture
      ${pkgs.jq}/bin/jq '.' sedimentree_core/dhat-heap.json | ${pkgs.moreutils}/bin/sponge sedimentree_core/dhat-heap.json
      echo ""
      echo "Heap profile saved to sedimentree_core/dhat-heap.json"
    '';
  };

  fmt = {
    "fmt" = cmd "Format all Rust code" ''
      ${cargo} fmt
      echo "✓ Formatted"
    '';
  };

  test = {
    "test:host" = cmd "Run workspace tests with arbitrary feature" ''
      set -e

      echo "===> Running workspace tests..."
      ${cargo} test --features arbitrary

      echo ""
      echo "===> Running doc tests..."
      ${cargo} test --doc --workspace

      echo ""
      echo "✓ All host tests passed"
    '';

    "test:no_std" = cmd "Test no_std compatibility (core crates only)" ''
      set -e

      echo "===> Testing sedimentree_core with no_std (base)..."
      ${cargo} check --package sedimentree_core --no-default-features -v

      echo ""
      echo "===> Testing subduction_core with no_std (base)..."
      ${cargo} check --package subduction_core --no-default-features -v

      echo ""
      echo "===> Testing sedimentree_wasm (no_std with alloc by default)..."
      ${cargo} check --package sedimentree_wasm --target wasm32-unknown-unknown -v

      echo ""
      echo "===> Testing subduction_wasm (no_std with alloc by default)..."
      ${cargo} check --package subduction_wasm --target wasm32-unknown-unknown -v

      echo ""
      echo "===> Testing automerge_subduction_wasm (no_std with alloc by default)..."
      ${cargo} check --package automerge_subduction_wasm --target wasm32-unknown-unknown -v

      echo ""
      echo "✓ All no_std checks passed"
    '';

    "test:std" = cmd "Test std feature enablement explicitly" ''
      set -e

      echo "===> Testing sedimentree_core with std..."
      ${cargo} test --package sedimentree_core --features std,arbitrary -- --nocapture

      echo ""
      echo "===> Testing subduction_core with std..."
      ${cargo} test --package subduction_core --features std -- --nocapture

      echo ""
      echo "===> Testing subduction_websocket with std (default)..."
      ${cargo} test --package subduction_websocket --lib -- --nocapture

      echo ""
      echo "===> Testing subduction_websocket with tokio features..."
      ${cargo} test --package subduction_websocket --features tokio_client,tokio_server -- --nocapture

      echo ""
      echo "✓ All std tests passed"
    '';

    "test:websocket:tokio" = cmd "Run all WebSocket tokio tests" ''
      set -e

      echo "===> Running tokio WebSocket tests..."
      ${cargo} test --package subduction_websocket --features tokio_client,tokio_server -- --nocapture --test-threads=1

      echo ""
      echo "✓ All tokio WebSocket tests passed"
    '';

    "test:ts:web" = cmd "Run subduction_wasm Typescript tests in Playwright" ''
      set -e

      cd ./subduction_wasm
      ${pnpm} exec playwright install --with-deps
      cd ..

      ${pkgs.http-server}/bin/http-server --silent &
      bg_pid=$!

      cleanup() {
        echo "Killing background process $bg_pid"
        kill "$bg_pid" 2>/dev/null || true
      }
      trap cleanup EXIT INT TERM

      build:wasm:all
      ${playwright} test ./subduction_wasm
    '';

    "test:ts:web:report:latest" = cmd "Open the latest Playwright report"
      "${playwright} show-report";

    "test:props" = cmd "Run proptests with many iterations" ''
      set -e
      echo "Running property tests with 100,000 iterations each..."
      echo ""
      export BOLERO_RANDOM_ITERATIONS=100000
      ${cargo} test --all-features proptests -- --nocapture
      echo ""
      echo "✓ All property tests passed"
    '';

    "test:props:quick" = cmd "Run proptests with default iterations"
      "${cargo} test --all-features proptests -- --nocapture";

    "test:props:intense" = cmd "Run proptests with 1M iterations" ''
      set -e
      echo "Running property tests with 1,000,000 iterations each..."
      echo ""
      export BOLERO_RANDOM_ITERATIONS=1000000
      ${cargo} test --all-features proptests -- --nocapture
      echo ""
      echo "✓ All property tests passed"
    '';

    "test:mutants" = cmd "Run cargo-mutants against the current working diff (vs main)" ''
      set -e

      # Default base: origin/main if present, else local main. Override
      # with `test:mutants <base-ref>`.
      BASE="''${1:-}"
      if [ -z "$BASE" ]; then
        if ${pkgs.git}/bin/git rev-parse --verify --quiet origin/main >/dev/null; then
          BASE="origin/main"
        else
          BASE="main"
        fi
      fi

      DIFF_FILE=$(${pkgs.coreutils}/bin/mktemp -t subduction-mutants-diff.XXXXXX.patch)
      cleanup() { ${pkgs.coreutils}/bin/rm -f "$DIFF_FILE"; }
      trap cleanup EXIT INT TERM

      echo "===> Computing diff vs $BASE..."
      ${pkgs.git}/bin/git diff "$BASE...HEAD" --no-color --binary > "$DIFF_FILE"

      if [ ! -s "$DIFF_FILE" ]; then
        echo "No diff vs $BASE. Skipping mutation run."
        exit 0
      fi

      echo "===> Running cargo-mutants on changed lines only..."
      ${pkgs.cargo-mutants}/bin/cargo-mutants mutants \
        --in-diff "$DIFF_FILE" \
        --no-shuffle \
        --jobs 4

      echo ""
      echo "✓ Mutation testing on diff passed (no survivors in changed code)"
    '';

    "test:mutants:full" = cmd "Run cargo-mutants across the entire workspace (slow; hours)" ''
      set -e

      echo "===> Running cargo-mutants on the full workspace..."
      echo "    This is slow — expect hours, not minutes."
      echo "    Use 'test:mutants' for a quick diff-only check."
      echo ""

      ${pkgs.cargo-mutants}/bin/cargo-mutants mutants \
        --no-shuffle \
        --jobs 4

      echo ""
      echo "✓ Full-workspace mutation testing passed"
    '';

    "test:mutants:crate" = cmd "Run cargo-mutants on a single crate" ''
      set -e

      if [ -z "''${1:-}" ]; then
        echo "Usage: test:mutants:crate <crate-name>"
        echo ""
        echo "Examples:"
        echo "  test:mutants:crate sedimentree_core"
        echo "  test:mutants:crate subduction_core"
        echo "  test:mutants:crate subduction_crypto"
        echo "  test:mutants:crate subduction_ephemeral"
        echo "  test:mutants:crate subduction_keyhive"
        exit 1
      fi

      CRATE="$1"

      if [ ! -d "$WORKSPACE_ROOT/$CRATE" ]; then
        echo "Error: crate directory not found: $CRATE"
        exit 1
      fi

      echo "===> Running cargo-mutants on $CRATE..."
      ${pkgs.cargo-mutants}/bin/cargo-mutants mutants \
        --package "$CRATE" \
        --no-shuffle \
        --jobs 4

      echo ""
      echo "✓ Mutation testing on $CRATE passed"
    '';

    "test:mutants:list" = cmd "List mutants that would be generated (no test run)" ''
      set -e
      ${pkgs.cargo-mutants}/bin/cargo-mutants mutants --list "''$@"
    '';
  };

  wasm = {
    "wasm:sizes" = cmd "Print wasm bundle sizes" ''
      set -e

      format_size() {
        local size=$1
        if [ "$size" -gt 1048576 ]; then
          echo "$(echo "scale=2; $size / 1048576" | ${pkgs.bc}/bin/bc) MB"
        elif [ "$size" -gt 1024 ]; then
          echo "$(echo "scale=2; $size / 1024" | ${pkgs.bc}/bin/bc) KB"
        else
          echo "$size B"
        fi
      }

      rows=""
      for dir in automerge_subduction_wasm sedimentree_wasm subduction_wasm; do
        wasm_file=$(ls "$WORKSPACE_ROOT/$dir/dist/wasm_bindgen/web/"*_bg.wasm 2>/dev/null | head -1)
        if [ -n "$wasm_file" ] && [ -f "$wasm_file" ]; then
          name=$(basename "$dir")
          raw_size=$(${pkgs.coreutils}/bin/stat -c%s "$wasm_file" 2>/dev/null || echo "0")
          gzip_size=$(${pkgs.gzip}/bin/gzip -c "$wasm_file" | ${pkgs.coreutils}/bin/wc -c)
          raw_fmt=$(format_size "$raw_size")
          gz_fmt=$(format_size "$gzip_size")
          rows="$rows$name|$raw_fmt|$gz_fmt\n"
        fi
      done

      echo ""
      echo "┌───────────────────────────────────┬────────────┬────────────┐"
      echo "│ Package                           │        Raw │    Gzipped │"
      echo "├───────────────────────────────────┼────────────┼────────────┤"

      printf "$rows" | while IFS='|' read -r name raw gz; do
        printf "│ %-33s │ %10s │ %10s │\n" "$name" "$raw" "$gz"
      done

      echo "└───────────────────────────────────┴────────────┴────────────┘"
      echo ""
    '';
  };

  monitoring = {
    "monitoring:start" = cmd "Start Loki, Prometheus, and Grafana for metrics + logs" ''
      set -euo pipefail

      LOKI_BIN="${loki}"
      PROM_BIN="${prometheus}"
      GRAFANA_BIN="${grafana-bin}"
      GRAFANA_HOME="${grafana-homepath}"

      # Pre-flight: fail loudly if a pinned binary is missing (e.g. its Nix
      # store path was garbage-collected). Without this, a backgrounded
      # exec-failure would silently leave the port empty with a misleading
      # "started" message. The usual fix for a stale path is `nix develop`
      # again (or `nix flake update`) to re-realize the derivation.
      for pair in "Loki:$LOKI_BIN" "Prometheus:$PROM_BIN" "Grafana:$GRAFANA_BIN"; do
        name="''${pair%%:*}"
        bin="''${pair#*:}"
        if [ ! -x "$bin" ]; then
          echo "ERROR: $name binary not found or not executable:" >&2
          echo "  $bin" >&2
          echo "Its Nix store path may have been garbage-collected. Re-enter the" >&2
          echo "dev shell (exit, then 'nix develop') to re-realize it, or run" >&2
          echo "'nix flake update' if the pin moved." >&2
          exit 1
        fi
      done

      echo "Starting monitoring stack..."
      echo "  Loki:       http://localhost:3100"
      echo "  Prometheus: http://localhost:9092"
      echo "  Grafana:    http://localhost:3939"
      echo ""

      # Fresh Grafana state each run: a dirty SQLite DB / journal from a prior
      # unclean shutdown can wedge startup. Cheap to recreate (provisioned).
      rm -rf /tmp/grafana-data
      mkdir -p /tmp/grafana-data /tmp/grafana-dashboards /tmp/loki
      cp "$WORKSPACE_ROOT/subduction_cli/monitoring/grafana/provisioning/dashboards/subduction.json" /tmp/grafana-dashboards/

      LOKI_PID=""
      PROM_PID=""
      GRAF_PID=""
      cleanup() {
        echo ""
        echo "Stopping monitoring stack..."
        [ -n "$GRAF_PID" ] && kill "$GRAF_PID" 2>/dev/null || true
        [ -n "$PROM_PID" ] && kill "$PROM_PID" 2>/dev/null || true
        [ -n "$LOKI_PID" ] && kill "$LOKI_PID" 2>/dev/null || true
        echo "Done."
      }
      trap cleanup EXIT INT TERM

      # Wait until a TCP port accepts a connection, or fail after ~20s.
      wait_for_port() {
        name="$1"; port="$2"; pid="$3"
        for _ in $(seq 1 100); do
          if ! kill -0 "$pid" 2>/dev/null; then
            echo "ERROR: $name exited during startup (port $port never came up)." >&2
            return 1
          fi
          if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
            exec 3>&- 3<&- 2>/dev/null || true
            echo "  $name ready on :$port"
            return 0
          fi
          sleep 0.2
        done
        echo "ERROR: $name did not bind :$port within 20s." >&2
        return 1
      }

      "$LOKI_BIN" -config.file="$WORKSPACE_ROOT/subduction_cli/monitoring/loki.yaml" &
      LOKI_PID=$!
      wait_for_port "Loki" 3100 "$LOKI_PID"

      "$PROM_BIN" \
        --config.file="$WORKSPACE_ROOT/subduction_cli/monitoring/prometheus.yml" \
        --web.listen-address=":9092" \
        --storage.tsdb.path="/tmp/prometheus-data" &
      PROM_PID=$!
      wait_for_port "Prometheus" 9092 "$PROM_PID"

      "$GRAFANA_BIN" server \
        --homepath="$GRAFANA_HOME" \
        --config="$WORKSPACE_ROOT/subduction_cli/monitoring/grafana/grafana.ini" \
        cfg:paths.data=/tmp/grafana-data \
        cfg:paths.provisioning="$WORKSPACE_ROOT/subduction_cli/monitoring/grafana/provisioning" &
      GRAF_PID=$!
      wait_for_port "Grafana" 3939 "$GRAF_PID"

      echo ""
      echo "Monitoring stack running. Open http://localhost:3939 (Dashboards -> Subduction)."
      echo "Press Ctrl+C to stop."
      echo "  Tip: run the server with LOKI_URL=http://localhost:3100 to ship logs"

      wait
    '';
  };
  bodge = {
    "bodge:all" = cmd "Build all wasm packages with wasm-bodge (release + /debug variants)" ''
      set -e

      for crate in sedimentree_wasm subduction_wasm automerge_subduction_wasm; do
        echo "===> wasm-bodge build $crate..."
        rm -rf "$WORKSPACE_ROOT/$crate/dist"
        ${wasm-bodge-bin} build \
          --crate-path "$WORKSPACE_ROOT/$crate" \
          --package-json "$WORKSPACE_ROOT/$crate/package.json" \
          --out-dir "$WORKSPACE_ROOT/$crate/dist" \
          --debug-profile wasm-debug \
          --panic abort
      done

      echo ""
      echo "✓ All wasm packages built with wasm-bodge"

      wasm:sizes
    '';

    "bodge" = cmd "Build a single wasm package with wasm-bodge (release + /debug variant)" ''
      set -e

      if [ -z "''${1:-}" ]; then
        echo "Usage: bodge <crate>"
        echo ""
        echo "Available crates:"
        echo "  sedimentree_wasm"
        echo "  subduction_wasm"
        echo "  automerge_subduction_wasm"
        exit 1
      fi

      CRATE="$1"

      if [ ! -d "$WORKSPACE_ROOT/$CRATE" ]; then
        echo "Error: crate directory not found: $CRATE"
        exit 1
      fi

      rm -rf "$WORKSPACE_ROOT/$CRATE/dist"

      echo "===> wasm-bodge build $CRATE..."
      ${wasm-bodge-bin} build \
        --crate-path "$WORKSPACE_ROOT/$CRATE" \
        --package-json "$WORKSPACE_ROOT/$CRATE/package.json" \
        --out-dir "$WORKSPACE_ROOT/$CRATE/dist" \
        --debug-profile wasm-debug \
        --panic abort

      echo ""
      echo "✓ $CRATE built with wasm-bodge"
    '';

  };

  lint = {
    # Detect `&mut self` or `&mut T` parameters on #[wasm_bindgen] boundaries.
    # These cause "recursive use of an object" runtime panics when JS re-enters
    # during the call. Use RefCell for interior mutability instead.
    "lint:wasm-mut" = cmd "Lint for &mut on wasm_bindgen boundaries"
      ''${pkgs.bash}/bin/bash "$WORKSPACE_ROOT/scripts/lint-wasm-mut.sh" --workspace-root "$WORKSPACE_ROOT"'';
  };

  ci = {
    "ci" = cmd "Run full CI suite (build, lint, test, wasm, audit)" ''
      set -e

      echo "========================================"
      echo "  Subduction CI"
      echo "========================================"
      echo ""

      echo "===> [1/8] Checking formatting..."
      ${cargo} fmt --check
      echo "✓ Formatting OK"
      echo ""

      echo "===> [2/8] Auditing dependencies..."
      ${pkgs.cargo-audit}/bin/cargo-audit audit
      echo "✓ Audit OK"
      echo ""

      echo "===> [3/8] Running Clippy..."
      ${cargo} clippy --workspace --all-targets -- -D warnings
      echo "✓ Clippy OK"
      echo ""

      echo "===> [4/8] Checking for &mut on wasm_bindgen boundaries..."
      lint:wasm-mut
      echo ""

      echo "===> [5/8] Building host target..."
      ${cargo} build --workspace
      echo "✓ Host build OK"
      echo ""

      echo "===> [6/8] Running host tests..."
      ${cargo} test --workspace
      echo "✓ Host tests OK"
      echo ""

      echo "===> [7/8] Building wasm packages..."
      ${wasm-pack} build --target web subduction_wasm
      echo "✓ Wasm build OK"
      echo ""

      echo "===> [8/8] Running wasm tests..."
      ${wasm-pack} test --node subduction_wasm
      echo "✓ Wasm tests OK"
      echo ""

      echo "========================================"
      echo "  ✓ All CI checks passed!"
      echo "========================================"
    '';

    "ci:no_std" = cmd "Check no_std compatibility (core crates)" ''
      set -e

      echo "========================================"
      echo "  Subduction CI: no_std"
      echo "========================================"
      echo ""

      echo "===> [1/5] Checking sedimentree_core (no_std)..."
      ${cargo} check --package sedimentree_core --no-default-features
      echo "✓ sedimentree_core OK"
      echo ""

      echo "===> [2/5] Checking subduction_core (no_std)..."
      ${cargo} check --package subduction_core --no-default-features
      echo "✓ subduction_core OK"
      echo ""

      echo "===> [3/5] Checking the core crates take no ambient randomness..."
      ${cargo} check --package subduction_crypto --no-default-features
      for pkg in sedimentree_core subduction_core subduction_crypto; do
        # Capture first: a failed `cargo tree` must fail the check, not
        # hand grep an empty input that reads as "no getrandom".
        tree=$(${cargo} tree --package "$pkg" --no-default-features --edges normal)
        if ${grep} -q getrandom <<<"$tree"; then
          echo "$pkg depends on getrandom with its default features off" >&2
          exit 1
        fi
      done
      echo "✓ no getrandom without the feature"
      echo ""

      echo "===> [4/5] Checking sedimentree_wasm (wasm32)..."
      ${cargo} check --package sedimentree_wasm --target wasm32-unknown-unknown
      echo "✓ sedimentree_wasm OK"
      echo ""

      echo "===> [5/5] Checking subduction_wasm (wasm32)..."
      ${cargo} check --package subduction_wasm --target wasm32-unknown-unknown
      echo "✓ subduction_wasm OK"
      echo ""

      echo "========================================"
      echo "  ✓ All no_std checks passed!"
      echo "========================================"
    '';

    "ci:std" = cmd "Run tests with std feature enabled" ''
      set -e

      echo "========================================"
      echo "  Subduction CI: std"
      echo "========================================"
      echo ""

      echo "===> [1/4] Testing sedimentree_core (std)..."
      ${cargo} test --package sedimentree_core --features std
      echo "✓ sedimentree_core OK"
      echo ""

      echo "===> [2/4] Testing subduction_core (std)..."
      ${cargo} test --package subduction_core --features std
      echo "✓ subduction_core OK"
      echo ""

      echo "===> [3/4] Testing subduction_websocket..."
      ${cargo} test --package subduction_websocket --features tokio_client,tokio_server
      echo "✓ subduction_websocket OK"
      echo ""

      echo "===> [4/4] Running doc tests..."
      ${cargo} test --doc --workspace
      echo "✓ Doc tests OK"
      echo ""

      echo "========================================"
      echo "  ✓ All std tests passed!"
      echo "========================================"
    '';

    "ci:all-features" = cmd "Run CI with --all-features" ''
      set -e

      echo "========================================"
      echo "  Subduction CI: all-features"
      echo "========================================"
      echo ""

      echo "===> [1/3] Running Clippy (all features)..."
      ${cargo} clippy --workspace --all-targets --all-features -- -D warnings
      echo "✓ Clippy OK"
      echo ""

      echo "===> [2/3] Building (all features)..."
      ${cargo} build --workspace --all-features
      echo "✓ Build OK"
      echo ""

      echo "===> [3/3] Testing (all features)..."
      ${cargo} test --workspace --all-features
      echo "✓ Tests OK"
      echo ""

      echo "========================================"
      echo "  ✓ All all-features checks passed!"
      echo "========================================"
    '';

    "ci:quick" = cmd "Run quick CI checks (lint, test)" ''
      set -e

      echo "===> Checking formatting..."
      ${cargo} fmt --check

      echo "===> Running Clippy..."
      ${cargo} clippy --workspace -- -D warnings

      echo "===> Running tests..."
      ${cargo} test --workspace

      echo ""
      echo "✓ Quick CI passed"
    '';

    "ci:full" = cmd "Run all CI suites (ci, no_std, std, all-features)" ''
      set -e

      echo "========================================"
      echo "  Subduction CI: Full Suite"
      echo "========================================"
      echo ""

      echo "╔════════════════════════════════════╗"
      echo "║  [1/4] Running main CI...          ║"
      echo "╚════════════════════════════════════╝"
      echo ""
      ci

      echo ""
      echo "╔════════════════════════════════════╗"
      echo "║  [2/4] Running no_std checks...    ║"
      echo "╚════════════════════════════════════╝"
      echo ""
      ci:no_std

      echo ""
      echo "╔════════════════════════════════════╗"
      echo "║  [3/4] Running std tests...        ║"
      echo "╚════════════════════════════════════╝"
      echo ""
      ci:std

      echo ""
      echo "╔════════════════════════════════════╗"
      echo "║  [4/4] Running all-features...     ║"
      echo "╚════════════════════════════════════╝"
      echo ""
      ci:all-features

      echo ""
      echo "========================================"
      echo "  ✓ All CI suites passed!"
      echo "========================================"
    '';
  };
in
  bench // bodge // build // ci // fmt // lint // monitoring // release // test // wasm
