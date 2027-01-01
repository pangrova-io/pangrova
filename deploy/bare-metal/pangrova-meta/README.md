# Pangrova MetaServer bare-metal deployment

This directory contains the zero-PostgreSQL host installation contract for the
standalone Rust `meta-server` executable. Every host uses the same production
binary at `/usr/local/bin/meta-server`; there is no PostgreSQL, ZooKeeper, etcd,
JDBC or Java recovery-daemon service, secret or configuration key.

| File | Purpose |
|---|---|
| `pangrova-meta@.service` | systemd template unit; `ExecStart` uses `/usr/local/bin/meta-server` and `$META_EXTRA_ARGS` for explicit bootstrap modes |
| `meta-server.env.example` | Per-voter environment file example (`/etc/pangrova-meta/<instance>/meta-server.env`) |
| `probe-ready.env.example` | Per-voter readiness probe environment example (`probe-ready.env`) |
| `probe-ready.sh` | Strict shell wrapper that validates the env files and executes real authenticated `probe-ready` or `probe-remote-ready` |
| `pangrova-meta.sysusers` | Service account definition (`pangrova-meta`) |
| `pangrova-meta.tmpfiles` | Persistent storage and private input directory ownership |
| `provision.py` | Stages one voter input bundle into the canonical host layout, validates config/env/probes and installs templates |
| `validate-deployment.py` | Fail-closed operator config, env, systemd unit and container path validator |

Run validation and staging from a checkout of the exact release source commit.
On the actual host, run as root after initializing the service account and parent
directories. Provisioning assigns the staged voter inputs and state directory to
`pangrova-meta`, keeping credential files owner-only.

```bash
systemd-sysusers "$PWD/deploy/bare-metal/pangrova-meta/pangrova-meta.sysusers"
systemd-tmpfiles --create "$PWD/deploy/bare-metal/pangrova-meta/pangrova-meta.tmpfiles"

python3 deploy/bare-metal/pangrova-meta/provision.py stage \
  --source-dir /path/to/voter-bundle --instance root --mode fresh-root \
  --group-hex 726f6f74 --process-hex 726f6f742d70726f632d30 \
  --release-binary /path/to/verified/pangrova-meta/bin/meta-server \
  --operator-signer-sha256-hex <64-hex-public-key-sha256> \
  --probe-tls-server-name meta-0.example.invalid \
  --probe-server-leaf-sha256-hex <64-hex-user-leaf-sha256> \
  --probe-directory-revision <committed-genesis-directory-revision> \
  --probe-owner-epoch <committed-owner-epoch> \
  --probe-authority-epoch <committed-authority-epoch>
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py config \
  --config /etc/pangrova-meta/root/config.json --expect-authority root --check-files
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py env \
  --env /etc/pangrova-meta/root/meta-server.env --expect-authority root
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py unit \
  --unit /etc/systemd/system/pangrova-meta@.service
```

Legacy PostgreSQL, ZooKeeper, etcd, JDBC and recovery-daemon keys or service URIs
are rejected by `validate-deployment.py`, by the Rust `OperatorConfig` parser, and
by `probe-ready.sh`; unknown settings are never ignored. See
[docs/deployment/meta-server-bare-metal.md](../../../docs/deployment/meta-server-bare-metal.md)
and [docs/deployment/meta-server-release.md](../../../docs/deployment/meta-server-release.md).
