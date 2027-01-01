---
title: "Helm / Kubernetes"
description: "Pangrova MetaServer, Coordinator and Worker deployment with independently provisioned persistent role inputs"
---

# Helm / Kubernetes

The product chart deploys the existing Rust MetaServer chart as a local Helm
dependency, plus the actual Java/Native Pangrova Coordinator and Worker
processes. It uses a single metadata authority; it does not deploy PostgreSQL,
use a legacy JDBC registry, or install a NOOP client authentication profile.
The operator must supply real issued deployment inputs. An empty or incomplete
values file deliberately fails to render.

This is a deployment candidate, not evidence of production readiness or
cutover approval. Rendering does not test an image, application startup,
Raft recovery, object storage, or the data plane.

## Required inputs

Use a supported Kubernetes release (1.32 or newer) and an operator-owned
namespace, with a verified MetaServer image and Pangrova Java/Native image from
the same source revision. Both images must exist in the selected registry and
be addressed by immutable digests. Prepare the [MetaServer release](meta-server-release.md)
and the [Pangrova image](docker.md#docker--build-image-from-source) first.

### Root MetaServer

Set the `meta` subchart values using the original root deployment contract in
[the independent MetaServer chart](meta-server-bare-metal.md) and its
`deploy/helm/pangrova-meta/README.md`. The parent chart reuses that chart's exact
operator-issued voter inputs, persistent-volume, readiness and topology
checks. It requires a root voter roster; a remote-only group does not replace
root metadata. A single voter is development/edge only. For HA, prepare three
or five voters on independent failure domains.

Set `meta.clients` to the approved client pod selectors for the product roles.
The chart requires a matching selector for each planned role; selectors must
explicitly name the release namespace, `app: pangrova`, the appropriate
`component: coordinator` or `component: worker`, and
`app.kubernetes.io/instance` equal to the Helm release name. An operator can
further restrict a selector to the `pangrova.io/role-instance` label. These
network selectors do not issue or substitute for an application identity.

### Coordinator and Worker identity {#coordinator-identity}

For each process, create a distinct, already provisioned persistent volume
claim and runtime Secret, in the release namespace. Provide the exact role
configuration and assigned credentials according to the current
[Coordinator](../configuration/coordinator.md) and
[Worker](../configuration/worker.md) configuration contracts. The role claim
contains:

| Relative path | Container mount | Access |
|---|---|---|
| `coordinator.yml` or `worker.yml` | `/opt/pangrova/config/<role>.yml` | read-only |
| `input/` | `/pangrova-role-input` | read-only |
| `enrollment/` | `/pangrova-role-enrollment` | read-only |
| `data/` | `/opt/pangrova/data` | writable persistent |
| `logs/` | `/opt/pangrova/logs` | writable persistent |

Use the actual paths in the role configuration. Store the exclusive process
admission directory under the persistent data mount. Prepare all claim paths
and ownership for the image's non-root runtime user before starting. The chart
intentionally does not set `fsGroup`, which could change the mode or ownership
of pre-issued private files. The operator must be able to stage the actual
approved enrollment input into the per-instance directory through the ordinary
MetaServer operator workflow. Do not share or clone a claim or role identity.

The runtime Secret supplies each role's private environment configuration.
Only Secret references and claim names appear in Helm values; the chart does
not generate identities, issue credentials, create a role enrollment, or
approve a catalog. Supply the real tenant roster, object storage providers,
query journal routes, and other required product configuration for the selected
role. Enroll the actual running process and publish its catalog baseline
through the existing Meta workflow. No simulated readiness is performed.

Each role instance is an individually named one-replica StatefulSet. Its
stable service, claim and process identity survive a compatible restart; a
new role instance requires its own approved bundle. The product chart rejects
shared claim/Secret references and legacy replica-based configuration. Add new
independently provisioned list entries to scale the deployment. Automatic
identity cloning through HPA or tenant-specific replica pools is not qualified
on the new Meta path. External remote shuffle deployment is similarly held
until its Meta integration is qualified; use only the supported configured
product roles. These deployment switches fail rather than falling back to the
former configuration.

## Kubernetes — Helm Chart {#helm-kubernetes}

In your operator-supplied `deployment-values.yaml`, fill `image.repository`,
`image.digest`, the complete `meta` dependency values, and the
`coordinator.instances` and `worker.instances` lists. Each list entry has
`name`, `claimName`, and `runtimeSecret` referring to a real prepared role.
For example, these are the fields of one role instance, not usable resource
names or a complete configuration:

```yaml
coordinator:
  instances:
    - name: first
      claimName: externally-provisioned-claim
      runtimeSecret: externally-provisioned-runtime-settings
```

Resolve the local Meta chart dependency and render the complete product:

```bash
helm dependency build deploy/helm/pangrova
helm template pangrova deploy/helm/pangrova -n pangrova \
    -f deployment-values.yaml
helm install pangrova deploy/helm/pangrova -n pangrova \
    -f deployment-values.yaml
```

Create the namespace and issued inputs before installation. One product
release per namespace is supported. The Meta chart starts the supplied root
voters; the role workloads start independently, wait for their actual
operator enrollment, and only become ready after their runtime conditions are
satisfied. Follow the operator workflow while the initial installation is
starting. Never replace missing inputs with fabricated ones to clear probes.

## Health, resources, and lifecycle

- MetaServer readiness is the authenticated application read from the original
  Meta chart. Its liveness is an independent local listener check.
- Coordinators and Workers expose `/v1/health/live` for liveness/startup and
  `/v1/health` for readiness. The Coordinator can be live before SQL readiness:
  a ready Worker, active catalog and complete Meta prerequisites are required.
  Worker startup is not conditioned on Coordinator SQL readiness.
- Per-instance headless Services publish the stable local endpoints. The
  aggregate `pangrova-coordinator` Service selects ready Coordinators; the
  cluster-internal `pangrova-coordinator-bootstrap` Service can expose startup
  endpoints for explicitly configured callers. Do not use it as a public
  readiness endpoint. The `pangrova-worker` Service selects Workers.
- Size each role claim for admission state, logs, Native spill and the configured
  storage workload. `coordinator.resources`, `worker.resources`, role-specific
  `javaOpts`, and the Worker grace period remain configurable.
- The stateful role workloads use manual `OnDelete` updates so replacing an
  instance can follow the approved drain, restart and re-enrollment workflow.
  Preserve original role claims and the Meta voter state; do not scale voters
  or remove their persistent volumes to change consensus membership.

Monitor actual process readiness and logs with `kubectl get pods` and
`kubectl logs`. Qualify normal authenticated SQL, same-host restart and drain,
real multi-host failure domains, endpoint failover, storage/Raft recovery and
format-specific data-plane behavior before declaring a deployment production
qualified. Use the same verified image and source identity for those tests.

Offline chart regression: run `HELM_BINARY=helm python3 deploy/helm/pangrova/tests/test_render.py` (Python with PyYAML) and the corresponding `pangrova-meta/tests/test_render.py`. These commands build the local dependency and render synthetic topology inputs only.
