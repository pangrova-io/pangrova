# Pangrova MetaServer

`meta-server` is the standalone Rust metadata authority for Pangrova: OpenRaft
consensus over RocksDB durable local storage with typed pinned-mTLS gRPC listeners.
It has no PostgreSQL, ZooKeeper, etcd or Java recovery-daemon runtime dependency.

One release binary serves bare-metal, container and Kubernetes deployments at the
canonical path `/usr/local/bin/meta-server`. Operators choose the explicit startup
mode per voter:

| Mode | Purpose |
|---|---|
| `fresh-root` / `resume-root` | Original signed root genesis bootstrap or durable resume |
| `fresh-target` / `resume-target` | Original signed non-root target-group bootstrap or resume |
| `serve` | Ordinary restart of an already admitted, qualified voter |
| `root-recover` | Explicit root recovery execution; never an automatic fallback |
| `prepare-genesis` | Offline canonical unsigned genesis / manifest-body generation |
| `probe-ready` | Authenticated read-only root readiness probe over pinned mTLS |
| `probe-remote-ready` | Authenticated remote-host placement readiness probe over pinned mTLS |
| `submit-root-emergency` / `resolve-root-emergency` | Offline root emergency operation helpers |

`meta-server --version` prints the bounded package identity used by release artifact
verification. The repository `config/operator-config.schema.json` documents the exact
operator JSON model; unknown keys and legacy database/coordination/recovery-daemon
settings are rejected rather than ignored.

Operator documentation lives in the repository under
`docs/deployment/meta-server-bare-metal.md`, `docs/deployment/meta-server-release.md`
and `docs/deployment/meta-server-kubernetes.md`.
