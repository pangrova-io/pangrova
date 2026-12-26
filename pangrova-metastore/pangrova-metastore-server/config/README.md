# MetaServer operator configuration

`meta-server` accepts one bounded JSON document per host. `operator-config.schema.json`
describes the exact fields the Rust parser accepts; unknown fields are rejected at
parse time, including legacy PostgreSQL, ZooKeeper, etcd, JDBC and recovery-daemon
settings. There is no fallback to another metadata authority.

| File | Purpose |
|---|---|
| `operator-config.schema.json` | Draft-07 JSON Schema for the full `OperatorConfig` model |
| `operator-config.example.json` | Root-host example with root user listener and backup provider |
| `operator-config.remote.example.json` | Non-root placement host example using pinned root seeds |

The examples contain placeholder identities and paths; replace every value with the
real issued cluster, group, process, certificate, key, provider and storage values.
Private keys must be owner-only regular files, and every path must be absolute,
canonical and free of symlinks. The release artifact ships the same schema and
examples under `config/`; see
`docs/deployment/meta-server-bare-metal.md`
for host provisioning and validation commands.

Run the deployment validator before installing or starting a voter, or on a chart
values file that carries container-side overrides:

```bash
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py config \
  --config /etc/pangrova-meta/root/config.json --check-files
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py config \
  --config pangrova-metastore/pangrova-metastore-server/config/operator-config.example.json
```
