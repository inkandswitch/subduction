#!/usr/bin/env bash
set -euo pipefail

# Smoke-test the Subduction container image (`nix build .#docker-image`).
#
# Checks that the first start generates a signing key, that WebSocket upgrades
# and metrics answer over both `127.0.0.1` and `localhost` (IPv6 through
# rootless Podman's forwarder), and that a restart on the same volume keeps
# the peer ID.
#
# Usage:
#   scripts/docker-smoke-test.sh <image-ref>
#
# Environment:
#   CONTAINER             docker or podman (default: docker, else podman)
#   SMOKE_PORT            host port for the server (default: 18080)
#   SMOKE_METRICS_PORT    host port for metrics (default: 19090)

image="${1:?usage: $0 <image-ref>}"
engine="${CONTAINER:-$(command -v docker >/dev/null && echo docker || echo podman)}"
port="${SMOKE_PORT:-18080}"
metrics_port="${SMOKE_METRICS_PORT:-19090}"
name="subduction-smoke-$$"
volume="$name"

cleanup() {
  "$engine" rm -f "$name" >/dev/null 2>&1 || true
  "$engine" volume rm -f "$volume" >/dev/null 2>&1 || true
}
trap cleanup EXIT

fail() {
  echo "smoke test failed: $*" >&2
  "$engine" logs "$name" >&2 || true
  exit 1
}

# Capture output before grepping: under pipefail, `grep -q` or `head` exiting
# early SIGPIPEs the writer and fails the pipeline even on a match.
logs() { "$engine" logs "$name" 2>&1; }
logged() { local out; out="$(logs)"; grep -q -- "$1" <<<"$out"; }

start() {
  "$engine" run -d --name "$name" \
    -p "$port:8080" -p "$metrics_port:9090" \
    -v "$volume:/data" \
    -e NO_COLOR=1 \
    "$image" --auth open --log-format text --metrics >/dev/null

  for _ in $(seq 60); do
    logged 'Server started' && return 0
    sleep 1
  done
  fail "server did not start within 60s"
}

peer_id() { local out; out="$(logs)"; grep -m1 -oE 'peer=[0-9a-f]{64}' <<<"$out" || true; }

# curl exits nonzero after the 101: it doesn't speak WebSocket, so it times out.
upgrade() {
  curl -si -N --max-time 3 \
    -H 'Connection: Upgrade' -H 'Upgrade: websocket' \
    -H 'Sec-WebSocket-Version: 13' -H 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==' \
    "http://$1:$port/" || true
}

start
logged 'Generated new signing key' || fail "no key generated on first start"
first="$(peer_id)"
[[ -n "$first" ]] || fail "no peer ID logged"

for host in 127.0.0.1 localhost; do
  grep -q '^HTTP/1.1 101' <<<"$(upgrade "$host")" || fail "no WebSocket upgrade via $host"
  metrics="$(curl -sf --max-time 3 "http://$host:$metrics_port/metrics" || true)"
  grep -q '^subduction_build_info' <<<"$metrics" || fail "no metrics via $host"
done

"$engine" rm -f "$name" >/dev/null
start
logged 'Loaded signing key' || fail "restart did not load the existing key"
logged 'Generated new signing key' && fail "restart generated a new key"
[[ "$(peer_id)" == "$first" ]] || fail "peer ID changed across restart"

echo "smoke test passed: $first"
