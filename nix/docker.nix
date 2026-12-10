# OCI image of the Subduction sync server, for operators who don't use Nix.
#
# No shell or entrypoint script: the CLI creates the key file on first start
# (`--create-key-file`) and listens dual-stack by default (`[::]:8080`). Args
# after the image name are appended to `subduction_cli server …`.
{
  pkgs,
  subduction_cli,
  rev,
}: let
  uid = "65532";
in
  pkgs.dockerTools.buildLayeredImage {
    name = "ghcr.io/inkandswitch/subduction";
    tag = subduction_cli.version;

    contents = [
      pkgs.cacert # outbound TLS, e.g. `--ws-peer wss://…`
      subduction_cli # /bin/subduction_cli, for `--entrypoint subduction_cli`
    ];

    enableFakechroot = true;
    fakeRootCommands = ''
      mkdir -p /data /tmp
      chown ${uid}:${uid} /data
      chmod 1777 /tmp
    '';

    config = {
      Entrypoint = [
        "/bin/subduction_cli"
        "server"
        "--data-dir"
        "/data"
        "--key-file"
        "/data/key-seed"
        "--create-key-file"
      ];

      # The CLI reads SUBDUCTION_LOG_FORMAT; `--log-format` overrides it.
      Env = [
        "PATH=/bin"
        "RUST_LOG=info"
        "SSL_CERT_FILE=${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
        "SUBDUCTION_LOG_FORMAT=json"
      ];

      ExposedPorts."8080/tcp" = {};
      User = "${uid}:${uid}";
      Volumes."/data" = {};
      WorkingDir = "/data";

      Labels = {
        "org.opencontainers.image.description" = "Subduction sync server";
        "org.opencontainers.image.licenses" = "MIT OR Apache-2.0";
        "org.opencontainers.image.revision" = rev;
        "org.opencontainers.image.source" = "https://github.com/inkandswitch/subduction";
        "org.opencontainers.image.version" = subduction_cli.version;
      };
    };
  }
