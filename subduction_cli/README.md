# Subduction CLI

> [!CAUTION]
> This is an early release preview. It has a very unstable API. No guarantees are given. DO NOT use for production use cases at this time. USE AT YOUR OWN RISK.

## Overview

The Subduction CLI runs a document sync server with three transport layers:

- **WebSocket** — browser-compatible, enabled by default
- **HTTP Long Poll** — fallback for restrictive networks, enabled by default
- **Iroh (QUIC)** — NAT-traversing P2P via [iroh](https://iroh.computer), opt-in

## Installation

<details>
<summary><h3>Using Nix</h3></summary>

```bash
# Run directly without installing
nix run github:inkandswitch/subduction -- --help

# Install to your profile
nix profile install github:inkandswitch/subduction

# Then run
subduction_cli server --socket 0.0.0.0:8080 --ephemeral-key
```

#### Adding to a Flake

```nix
{
  inputs.subduction.url = "github:inkandswitch/subduction";

  outputs = { nixpkgs, subduction, ... }: {
    # NixOS
    nixosConfigurations.myhost = nixpkgs.lib.nixosSystem {
      modules = [{
        environment.systemPackages = [
          subduction.packages.x86_64-linux.default
        ];
      }];
    };

    # Home Manager
    homeConfigurations.myuser = home-manager.lib.homeManagerConfiguration {
      modules = [{
        home.packages = [
          subduction.packages.x86_64-linux.default
        ];
      }];
    };
  };
}
```

</details>

### Using Docker or Podman

See [Container Image](#container-image).

### Using Cargo

```bash
# Build from source
cargo build --release

# Run
./target/release/subduction_cli --help
```

## Key Management

The server requires an **Ed25519 signing key seed** (32 bytes). The seed is used to deterministically derive both the signing key and the public verifying key. The verifying key becomes the server's **peer ID**.

### Generating a Key

Any source of 32 cryptographically random bytes works. The CLI accepts either 64 hex characters or 32 raw bytes.

```bash
# OpenSSL
openssl rand -hex 32

# /dev/urandom
head -c 32 /dev/urandom | xxd -p -c 64

# Python
python3 -c "import secrets; print(secrets.token_hex(32))"
```

### Providing the Key

| Flag | Description |
|------|-------------|
| `--key-seed <HEX>` | 64 hex characters on the command line |
| `--key-file <PATH>` | Path to a file containing 64 hex characters or 32 raw bytes |
| `--ephemeral-key` | Generate a random key (lost on restart) |

These are mutually exclusive. Exactly one must be provided.

Add `--create-key-file` to `--key-file` to generate the file on first start: 32 random raw bytes, mode `0400`, with missing parent directories created. If the file already exists, the server loads it and never replaces it, so the peer ID stays the same across restarts. The container image uses this.

`--key-file` is recommended for production. The file must contain either:
- 64 hex characters (with optional trailing newline), or
- Exactly 32 raw bytes

```bash
# Create a persistent key file
openssl rand -hex 32 > /var/lib/subduction/key
chmod 600 /var/lib/subduction/key

# Start with key file
subduction_cli server --key-file /var/lib/subduction/key
```

> [!WARNING]
> The key seed is equivalent to a private key. Do not commit it to version control or expose it in logs.

## Commands

### `server`

Start a Subduction sync node.

```bash
subduction_cli server --socket 0.0.0.0:8080 --key-file ./key
```

#### General Options

| Flag | Default | Description |
|------|---------|-------------|
| `-s, --socket <ADDR>` | `[::]:8080` | Socket address to bind to. `[::]` accepts IPv6 and IPv4; on a host without IPv6 it falls back to `0.0.0.0` |
| `-d, --data-dir <PATH>` | `./data` | Data directory for the redb store. On btrfs, run `chattr +C` on it before first start (see below) |
| `-t, --timeout <SECS>` | `5` | Request timeout in seconds |
| `--handshake-max-drift <SECS>` | `600` | Maximum clock drift allowed during handshake |
| `--service-name <NAME>` | socket address | Service name for discovery mode handshake |
| `--max-message-size <BYTES>` | `52428800` (50 MiB) | Maximum size of a received message on every transport: WebSocket messages, HTTP long-poll request bodies, and iroh frames. At least `65536` (64 KiB) |
| `--max-frame-size <BYTES>` | `--max-message-size` | Maximum WebSocket frame size. Leave unset unless you need fragmentation with a smaller per-frame cap |

> [!TIP]
> On btrfs, disable copy-on-write for the data directory before the server first creates its database: `mkdir -p ./data && chattr +C ./data`. It roughly halves the bytes written per commit and raises write throughput. It has no effect on a database that already exists. See the [`subduction_redb_storage` README](../subduction_redb_storage/README.md#on-btrfs) for the trade-offs.

#### Transport Options

| Flag | Default | Description |
|------|---------|-------------|
| `--websocket` | enabled | Enable the WebSocket transport |
| `--longpoll` | enabled | Enable the HTTP long-poll transport |
| `--iroh` | disabled | Enable the Iroh (QUIC) transport |

At least one transport must be enabled.

#### Contact Card Endpoint

With keyhive auth enabled (the default), clients can send a request to `GET /keyhive/contact-card` for the bytes of the server's keyhive contact card. The server generates a new contact card at startup. If keyhive auth is disabled (`--auth open`), this route responds with a 404.

#### WebSocket Peer Options

| Flag | Description |
|------|-------------|
| `--ws-peer <URL>` | WebSocket peer URL to connect to on startup (repeatable) |

#### Iroh Peer Options

| Flag | Description |
|------|-------------|
| `--iroh-peer <NODE_ID>` | Iroh peer node ID to connect to (z32-encoded, repeatable) |
| `--iroh-peer-addr <IP:PORT>` | Direct address hint for iroh peers (repeatable) |
| `--iroh-direct-only` | Skip relay servers, direct connections only |
| `--iroh-relay-url <URL>` | Route through a specific relay instead of the public default |

By default, iroh routes traffic through [iroh's public relay infrastructure](https://iroh.computer) for NAT traversal. Use `--iroh-direct-only` for LAN-only deployments, or `--iroh-relay-url` to point at a self-hosted [`iroh-relay`](https://docs.rs/iroh-relay) instance.

#### Metrics Options

| Flag | Default | Description |
|------|---------|-------------|
| `--metrics` | disabled | Enable the Prometheus metrics server |
| `--metrics-port <PORT>` | `9090` | Port for Prometheus metrics endpoint, on all interfaces (`[::]`) |
| `--metrics-addr <ADDR>` | | Address for the metrics endpoint, e.g. `127.0.0.1:9090`. Overrides `--metrics-port` |
| `--metrics-refresh-interval <SECS>` | `60` | Interval for refreshing storage metrics |

#### Other Options

| Flag | Description |
|------|-------------|
| `--ready-file <PATH>` | Write a file on startup with assigned port, peer ID, and iroh node ID |

### `purge`

Delete all stored data.

```bash
subduction_cli purge --data-dir ./data
```

| Flag | Default | Description |
|------|---------|-------------|
| `-d, --data-dir <PATH>` | `./data` | Data directory to purge |
| `-y, --yes` | | Skip confirmation prompt |

## Examples

```bash
# Minimal server with an ephemeral key
subduction_cli server --ephemeral-key

# Server with persistent key and custom data directory
subduction_cli server --key-file ./key --data-dir /var/lib/subduction

# Two WebSocket servers syncing bidirectionally
subduction_cli server --key-file ./key1 --socket 0.0.0.0:8080 \
  --ws-peer ws://192.168.1.101:8080
subduction_cli server --key-file ./key2 --socket 0.0.0.0:8080 \
  --ws-peer ws://192.168.1.100:8080

# Iroh P2P (NAT-traversing, no WebSocket peers needed)
subduction_cli server --key-file ./key --iroh \
  --iroh-peer <remote-node-id>

# Iroh direct only (LAN, no relay)
subduction_cli server --key-file ./key --iroh --iroh-direct-only \
  --iroh-peer <node-id> --iroh-peer-addr 192.168.1.50:12345

# Discovery mode (clients connect by service name instead of peer ID)
subduction_cli server --key-file ./key --service-name sync.example.com

# Enable Prometheus metrics
subduction_cli server --key-file ./key --metrics --metrics-port 9090

# Debug logging
RUST_LOG=debug subduction_cli server --ephemeral-key
```

<details>
<summary><h2>Running as a System Service</h2></summary>

The flake provides NixOS and Home Manager modules for running Subduction as a managed service.

### NixOS (systemd)

```nix
{
  inputs.subduction.url = "github:inkandswitch/subduction";

  outputs = { nixpkgs, subduction, ... }: {
    nixosConfigurations.myhost = nixpkgs.lib.nixosSystem {
      system = "x86_64-linux";
      modules = [
        subduction.nixosModules.default
        {
          services.subduction = {
            server = {
              enable = true;
              socket = "0.0.0.0:8080";
              dataDir = "/var/lib/subduction";
              keyFile = "/var/lib/subduction/key";
              timeout = 5;

              # WebSocket peers for bidirectional sync
              wsPeers = [
                "ws://192.168.1.100:8080"
                "ws://192.168.1.101:8080"
              ];

              # Iroh P2P transport
              iroh = {
                enable = true;
                peers = ["<remote-node-id>"];
                # directOnly = true;      # LAN only, no relay
                # relayUrl = "https://..."; # self-hosted relay
              };

              # Prometheus metrics
              enableMetrics = true;
              metricsPort = 9090;
            };

            # Shared settings
            user = "subduction";
            group = "subduction";
            openFirewall = true;
          };
        }
      ];
    };
  };
}
```

This creates a systemd service: `subduction.service`

```bash
systemctl status subduction
journalctl -u subduction -f
```

### Home Manager (user service)

Works on both Linux (systemd user service) and macOS (launchd agent):

```nix
{
  inputs.subduction.url = "github:inkandswitch/subduction";

  outputs = { home-manager, subduction, ... }: {
    homeConfigurations.myuser = home-manager.lib.homeManagerConfiguration {
      modules = [
        subduction.homeManagerModules.default
        {
          services.subduction = {
            server = {
              enable = true;
              socket = "127.0.0.1:8080";
              keyFile = "/home/myuser/.config/subduction/key";
              # dataDir defaults to ~/.local/share/subduction

              wsPeers = ["ws://sync.example.com:8080"];

              iroh.enable = true;
            };
          };
        }
      ];
    };
  };
}
```

On Linux:
```bash
systemctl --user status subduction
```

On macOS:
```bash
launchctl list | grep subduction
tail -f ~/.cache/subduction/server.log
```

### Behind a Reverse Proxy (Caddy)

When running behind Caddy or another reverse proxy, bind to localhost, and give subduction a `serviceName`.

```nix
services.subduction.server = {
  enable = true;
  socket = "127.0.0.1:8080";
  serviceName = "sync.example.com";
  keyFile = "/var/lib/subduction/key";
};

services.caddy = {
  enable = true;
  virtualHosts."sync.example.com".extraConfig = ''
    reverse_proxy localhost:8080
  '';
};
```

Caddy automatically handles WebSocket upgrades and TLS certificates.

</details>

## Container Image

If you don't use Nix, you can run the server from `ghcr.io/inkandswitch/subduction`. It is built with Nix from this repository for amd64 and arm64, and is tagged with the `subduction_cli` version (e.g. `:0.23.0`) and `latest`. The image contains only the server: TLS, metrics collection, and log shipping are up to you.

### Quick Start

```bash
docker run -d --name subduction \
  --restart unless-stopped \
  -p 8080:8080 \
  -v subduction-data:/data \
  ghcr.io/inkandswitch/subduction:latest \
  --service-name sync.example.com
```

On first start the server generates a signing key and logs its peer ID:

```bash
docker logs subduction | grep 'Peer ID'
```

The server speaks WebSocket and HTTP long-poll on `:8080` without TLS. For anything beyond local testing, put it behind a TLS proxy, as in the Compose example below.

> [!IMPORTANT]
> Keep `/data` on a persistent volume. It holds the synced data _and_ the signing-key seed (`/data/key-seed`). If the volume is lost, the server comes back with a new peer ID, and peers that knew the old one won't recognise it.

### With TLS: Docker Compose and Caddy

[Caddy](https://caddyserver.com) obtains a Let's Encrypt certificate and proxies WebSocket traffic to Subduction. Point your domain's DNS at the host first, and open ports 80 and 443.

`compose.yml`:

```yaml
services:
  subduction:
    image: ghcr.io/inkandswitch/subduction:latest
    command: ["--service-name", "sync.example.com"]
    restart: unless-stopped
    volumes:
      - subduction-data:/data

  caddy:
    image: caddy:2
    restart: unless-stopped
    ports:
      - "80:80"
      - "443:443"
      - "443:443/udp"
    volumes:
      - ./Caddyfile:/etc/caddy/Caddyfile:ro
      - caddy-data:/data
      - caddy-config:/config

volumes:
  caddy-config:
  caddy-data:
  subduction-data:
```

`Caddyfile`:

```caddyfile
{
	key_type p384
}

sync.example.com {
	reverse_proxy subduction:8080 {
		flush_interval -1
		stream_close_delay 5m
	}
}
```

Then run `docker compose up -d`.

- `key_type p384` issues a P-384 certificate instead of Caddy's default P-256, which the December 2026 NSA guidance on post-quantum migration flags. Current Caddy releases already prefer post-quantum key exchange (X25519MLKEM768).
- `flush_interval -1` streams WebSocket frames without buffering.
- `stream_close_delay 5m` keeps open WebSocket connections alive across Caddy config reloads.

### Configuration

Arguments after the image name, or in Compose's `command:`, are appended to `subduction_cli server`. For the full list:

```bash
docker run --rm ghcr.io/inkandswitch/subduction:latest --help
```

The image sets these:

| Setting    | Image default                                          | Change with                                  |
|------------|--------------------------------------------------------|----------------------------------------------|
| Listen on  | `[::]:8080` (`0.0.0.0:8080` if the host has no IPv6)   | `--socket`                                   |
| Data dir   | `/data`                                                | Mount a volume there                         |
| Key seed   | `/data/key-seed`, generated if missing                 | Mount your own 32-byte seed file there       |
| Log format | `json` (the CLI's own default is `text`)               | `SUBDUCTION_LOG_FORMAT`, or `--log-format`   |
| Log level  | `info`                                                 | `RUST_LOG`                                   |

Common flags:

| Flag                             | Purpose                                                                    |
|----------------------------------|----------------------------------------------------------------------------|
| `--service-name <host>`          | Name clients connect by without knowing the peer ID, e.g. `sync.example.com` (no `wss://`). It defaults to the socket address, so always set it |
| `--auth keyhive` / `--auth open` | Keyhive access control (the default), or allow all peers (testing only)    |
| `--metrics`                      | Serve Prometheus metrics at `:9090/metrics`; publish the port to scrape them |
| `--max-message-size <bytes>`     | Largest accepted message (default 50 MiB)                                  |
| `--ws-peer <url>`                | Sync with another Subduction server; repeatable                            |

The image has no shell. For other subcommands, override the entrypoint, e.g. `docker run --rm --entrypoint subduction_cli ghcr.io/inkandswitch/subduction:latest --help`.

The container runs as uid `65532`, not as root. If you bind-mount a host directory instead of using a named volume, make it writable by that uid: `chown 65532:65532 /path/to/data`.

### Upgrading and Backups

- _Upgrade:_ `docker compose pull && docker compose up -d`. Data and key carry over on the volume. Pin a version tag (e.g. `:0.23.0`) instead of `latest` to choose when to upgrade.
- _Back up_ the whole `subduction-data` volume. The key seed is 32 raw bytes, the same format as `head -c 32 /dev/urandom`, so a server can move between a container and a NixOS host by copying `/data/key-seed`.

### Building the Image Yourself

With Nix, on Linux:

```bash
nix build .#docker-image
docker load < result      # or: podman load < result
scripts/docker-smoke-test.sh ghcr.io/inkandswitch/subduction:0.23.0
```

The loaded image is tagged with the `subduction_cli` version, not `latest`. CI adds `latest` when it publishes a release.

## Monitoring

### Prometheus

Enable the metrics endpoint:

```bash
subduction_cli server --key-file ./key --metrics --metrics-port 9090
```

Configure Prometheus to scrape:

```yaml
# prometheus.yml
scrape_configs:
  - job_name: 'subduction'
    static_configs:
      - targets: ['localhost:9090']
```

### Development Monitoring Stack

With Nix, use the built-in command to launch Loki, Prometheus, and Grafana with pre-configured datasources and dashboards:

```bash
nix develop
monitoring:start
```

This starts:
- **Loki** at `http://localhost:3100` (log aggregation)
- **Prometheus** at `http://localhost:9092` (metrics)
- **Grafana** at `http://localhost:3939` with pre-configured datasources and dashboards

The **Subduction** dashboard is auto-provisioned — open it directly at
<http://localhost:3939/d/subduction-main/subduction> (anonymous admin; no login).
`monitoring:start` waits for each service to bind its port and fails loudly if a
binary is missing (e.g. its Nix store path was garbage-collected — re-enter the
dev shell to re-realize it). Grafana is pinned to 12.x and kept as a dev-shell
dependency so its store path is retained and cannot be collected out from under
the command.

Run a metrics-enabled server so Prometheus has something to scrape:

```bash
cargo run -p subduction_cli -- server --ephemeral-key --auth open \
  --metrics --metrics-port 9090 --log-format json
```

To populate the dashboard's **log panels**, ship logs to Loki with `LOKI_URL`
and emit JSON (the panels use `{service="subduction"} | json`):

```bash
LOKI_URL=http://localhost:3100 \
  cargo run -p subduction_cli -- server --log-format json --ephemeral-key --auth open
```

> On the production server (bedrock), Grafana Alloy ships the systemd journal to
> Loki with `service="subduction"` automatically; just set `logFormat = "json"`
> in the NixOS module (the default) so the log panels can parse fields.

Then query logs in Grafana via the Explore tab with the Loki datasource:

```
{service="subduction"} |= ""
```

### Grafana Dashboard

Import the dashboard from `subduction_cli/monitoring/grafana/provisioning/dashboards/subduction.json`. It includes panels for connections, messages, sync operations, and storage.

## Environment Variables

| Variable | Description |
|----------|-------------|
| `RUST_LOG` | Log level filter for console output (e.g. `debug`, `info`, `subduction_core=trace`) |
| `LOKI_URL` | Grafana Loki endpoint for log shipping (e.g. `http://localhost:3100`) |
| `LOKI_LOG` | Log level filter for Loki (default: `info`). Same syntax as `RUST_LOG`. |
| `LOKI_SERVICE_NAME` | Service label for Loki (default: `subduction`) |
| `TOKIO_CONSOLE` | Set to any value to enable [tokio-console](https://github.com/tokio-rs/console) |
