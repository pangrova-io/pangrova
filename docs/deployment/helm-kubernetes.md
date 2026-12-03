---
title: "Helm / Kubernetes"
description: "Helm chart installation, production values, scaling, multi-tenancy, troubleshooting"
---

# Helm / Kubernetes

Deploy Pangrova on Kubernetes with the bundled Helm chart.

The chart's embedded YAML is a single-Coordinator development profile. It uses
an external PostgreSQL database for durable metadata and state and explicitly
selects the `NOOP` user authenticator. `NOOP` accepts unauthenticated users, so
the chart **refuses to render by default**. Set `developmentMode=true` only for
an isolated development cluster, or replace `config.coordinator` with a real
OAUTH2/LDAP configuration. Multiple Coordinator replicas also require the
[explicit Coordinator identity settings](#coordinator-identity) below. Rendering
and linting do not prove the external database, Secrets, catalogs, transport
TLS, or spill capacity are usable. Verify these before production deployment.

Before installation, create a PostgreSQL database named `pangrova_meta` with
an account allowed to create and migrate tables. Expose it as
`pangrova-postgresql:5432` in the release namespace, or override
`metadata.host`, `metadata.port`, and `metadata.database`. Create a
`pangrova-metadata-catalog` Secret with `username` and `password` keys; override
`metadata.existingSecret` if it has a different name. Missing Secret keys cause
Kubernetes to reject the Coordinator container at startup, while an unreachable
database causes Coordinator metadata bootstrap to fail. Also create a
`pangrova-internal-auth` Secret with an `internal-auth-secret` key of at least
32 random bytes in the release namespace.
For multi-tenant deployment, create the same Secret in every tenant namespace.
The chart references the Secret through `internalAuth.existingSecret` and never
stores its value in chart values. The release namespace must exist before the
Secrets are created; the chart leaves it under the operator's ownership by
default (`manageNamespace: false`).
The image runs as a dynamically allocated non-root `pangrova` user (no fixed
uid/gid); the chart sets pod `fsGroup: 999` so mounted log and Worker spill
volumes are writable. A storage driver that does not honor `fsGroup` needs
equivalent ownership set by the operator.
Coordinator and Worker liveness probes call `/v1/health/live`; readiness probes
call `/v1/health`. Coordinator readiness requires a Worker and catalog, so the
chart also publishes `pangrova-coordinator-bootstrap` for Worker registration
and initial catalog administration before the query-facing Coordinator Service
has ready endpoints. The bootstrap Service deliberately publishes not-ready
addresses and should remain cluster-internal. Worker data volumes must provide
at least the configured Native shuffle spill quota plus headroom; the default
chart mounts `/opt/pangrova/data` even when persistent volumes are disabled.


## Kubernetes — Helm Chart {#helm-kubernetes}

```bash
# Create the namespace and prerequisites; substitute your database credentials.
kubectl create namespace pangrova
kubectl create secret generic pangrova-internal-auth -n pangrova \
    --from-literal=internal-auth-secret="$(openssl rand -base64 48)"
kubectl create secret generic pangrova-metadata-catalog -n pangrova \
    --from-literal=username='<database-user>' \
    --from-literal=password='<database-password>'

# Install the development profile after PostgreSQL exists. This explicitly
# accepts unauthenticated client traffic; do not expose it publicly.
helm install pangrova deploy/helm/pangrova -n pangrova --set developmentMode=true

# Alternatively, install with overrides (run this instead of the command above).
helm install pangrova deploy/helm/pangrova -n pangrova \
    --set developmentMode=true \
    --set metadata.host=postgres.example.internal \
    --set worker.replicas=5 \
    --set image.tag=0.1.0

# Upgrade
helm upgrade pangrova deploy/helm/pangrova -n pangrova --reuse-values

# Uninstall
helm uninstall pangrova -n pangrova
```

---

## Helm Chart — Advanced Usage

### Coordinator identity {#coordinator-identity}

For a single replica, the default `coordinator.identityMode: configured` keeps
the ID from the Coordinator configuration. For multiple replicas, use
`coordinator.identityMode: podUid`, and provide a complete `config.coordinator`
YAML with `coordinator.ha.enabled: true` and **without** a `coordinator.id` key.
The chart rejects any fixed ID in this mode, including its embedded default.
Define the HA setting only in the nested `coordinator` → `ha` → `enabled`
mapping. The chart rejects dotted override keys for this setting when rendering
multiple replicas because the Java loader flattens them to the same property.
Compose this file from the current configuration rather than replacing
authentication, TLS or shared JDBC settings with development defaults.

The chart passes the Pod UID to the process. Restarting a container inside the
same Pod retains that UID; replacing the Pod gives it a new UID. Client Service
addresses are unchanged. The UID is not durable query ownership, and this
setting does not by itself qualify failover or recovery.

Before moving an existing release to this mode, render the proposed values and
verify the shared metadata, routing, and recovery behavior in a test
environment. Treat an identity-mode change as a coordinated rollout: drain the
old instances and account for their durable work before retiring the old
identity. If you scale down to one replica, keep `podUid` to avoid changing
the identity policy at the same time. To return to `configured`, first reduce
to one replica, account for work owned by the retiring process, and restore
the previous complete Coordinator configuration and its fixed ID. Do not
roll back to a multi-replica configuration with a shared fixed ID.

### Custom Values File

This example changes image, database endpoint, and Worker size while retaining
the development `NOOP` authenticator. It is **not** a production security
configuration. Production requires an environment-specific `config.coordinator`
with OAUTH2 or LDAP, transport TLS, and catalog bootstrap; retain the
`coordinator.internal-auth-secret`, JDBC metadata settings, and Worker-control
authentication when replacing the embedded YAML.

Create a `development-values.yaml` for a cluster with the prerequisites above:

```yaml
# development-values.yaml
developmentMode: true
image:
  repository: my-registry.example.com/pangrova/pangrova
  tag: "0.1.0"

metadata:
  host: pg-meta.example.internal
  port: 5432
  database: pangrova_meta
  existingSecret: pangrova-metadata-catalog

coordinator:
  replicas: 1
  resources:
    requests: { cpu: "4", memory: "8Gi" }
    limits: { cpu: "8", memory: "16Gi" }
  javaOpts: "-Xms4g -Xmx10g"
  nodeSelector:
    node-role: coordinator
  podAnnotations:
    prometheus.io/scrape: "true"
    prometheus.io/port: "8080"

worker:
  replicas: 5
  resources:
    requests: { cpu: "8", memory: "32Gi" }
    limits: { cpu: "16", memory: "64Gi" }
  javaOpts: "-Xms4g -Xmx8g -XX:MaxDirectMemorySize=16g"
  nodeSelector:
    node-role: worker
  affinity:
    podAntiAffinity:
      preferredDuringSchedulingIgnoredDuringExecution:
        - weight: 100
          podAffinityTerm:
            labelSelector:
              matchExpressions:
                - key: component
                  operator: In
                  values: ["worker"]
            topologyKey: kubernetes.io/hostname

persistence:
  enabled: true
  size: 500Gi
  storageClass: gp3

autoscaling:
  enabled: true
  minReplicas: 5
  maxReplicas: 20
  targetCPUUtilizationPercentage: 65

# External ingress is not rendered by the current chart.
# Keep this development release on its internal Services.
```

Install the development example with:

```bash
helm install pangrova deploy/helm/pangrova -n pangrova -f development-values.yaml
```

For production, leave `developmentMode: false` and supply a full
`config.coordinator` with `security.enabled: true`, `security.auth.type:
OAUTH2` or `LDAP`, and the backend-specific authenticator properties. Preserve
the JDBC metadata placeholders and `coordinator.internal-auth-secret` when
overriding that YAML. The runtime then validates the authenticator settings;
the Helm gate prevents an accidental `NOOP` or missing security section.

### Override Configuration via --set-file

Inject external config files directly:

```bash
helm install pangrova deploy/helm/pangrova -n pangrova \
  --set-file config.coordinator=etc/coordinator.yml \
  --set-file config.worker=etc/worker.yml
```

### Scaling Workers

```bash
# Manual scale
kubectl scale statefulset pangrova-worker -n pangrova --replicas=10

# Or via Helm
helm upgrade pangrova deploy/helm/pangrova -n pangrova --set worker.replicas=10

# HPA handles auto-scaling when autoscaling.enabled=true
kubectl get hpa -n pangrova
```

### Monitoring the Deployment

```bash
# Check pod status
kubectl get pods -n pangrova -l app=pangrova

# Check Coordinator logs
kubectl logs -n pangrova -l component=coordinator --tail=100

# Check Worker logs
kubectl logs -n pangrova -l component=worker --tail=100

# Check health
kubectl exec -n pangrova deploy/pangrova-coordinator -- curl -s http://localhost:8080/v1/health

# Check HPA status
kubectl describe hpa pangrova-worker -n pangrova
```

### Helm Values Reference

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `image.repository` | string | `pangrova/pangrova` | Container image repository |
| `image.tag` | string | `latest` | Container image tag |
| `image.pullPolicy` | string | `IfNotPresent` | Image pull policy |
| `coordinator.replicas` | int | `1` | Number of Coordinator pods; multiple replicas require shared JDBC state and HA configuration |
| `coordinator.identityMode` | string | `configured` | Use `podUid` for multiple replicas; omit `coordinator.id` from the Coordinator YAML |
| `internalAuth.existingSecret` | string | `pangrova-internal-auth` | Existing Secret with `internal-auth-secret` key in each deployment namespace |
| `coordinator.resources` | object | 2 CPU / 4Gi | Coordinator resource requests/limits |
| `coordinator.javaOpts` | string | `-Xms1g -Xmx4g` | Coordinator JVM options |
| `coordinator.nodeSelector` | object | `{}` | Coordinator node selector |
| `coordinator.tolerations` | list | `[]` | Coordinator tolerations |
| `coordinator.affinity` | object | `{}` | Coordinator affinity rules |
| `worker.replicas` | int | `3` | Number of Worker pods |
| `worker.resources` | object | 4 CPU / 16Gi | Worker resource requests/limits |
| `worker.javaOpts` | string | `-Xms2g -Xmx16g -XX:MaxDirectMemorySize=4g` | Worker JVM options |
| `worker.nodeSelector` | object | `{}` | Worker node selector |
| `config.coordinator` | string | (embedded) | Full coordinator.yml content |
| `config.worker` | string | (embedded) | Full worker.yml content |
| `persistence.enabled` | bool | `false` | Enable Worker persistent volumes |
| `persistence.size` | string | `100Gi` | PVC size per Worker |
| `persistence.storageClass` | string | `""` | Storage class (empty = default) |
| `indexing.persistence.enabled` | bool | `false` | Mount one shared index PVC at `/opt/pangrova/indexes` on every Coordinator and Worker in the release namespace; required for a local index root |
| `indexing.persistence.existingClaim` | string | `""` | Existing ReadWriteMany PVC; when empty the chart creates one |
| `indexing.persistence.size` | string | `100Gi` | Shared index PVC size |
| `indexing.persistence.storageClass` | string | `""` | Shared index PVC storage class; must support ReadWriteMany |

When indexing is enabled, specify a literal nested `indexing.base-path` in
`config.coordinator`. For a local root, enable `indexing.persistence.enabled`
and choose `/opt/pangrova/indexes` or a canonical subdirectory of that mount.
The chart cannot validate an environment-substituted root at render time.
For Worker pools in separate tenant namespaces, use a shared object-store URI
with connector access and tenant isolation configured; the release namespace's
PVC is not available to Pods in other namespaces.

| Autoscaling key | Type | Default | Meaning |
|---|---|---|---|
| `autoscaling.enabled` | bool | `true` | Enable Worker HPA |
| `autoscaling.minReplicas` | int | `3` | HPA minimum replicas |
| `autoscaling.maxReplicas` | int | `10` | HPA maximum replicas |
| `autoscaling.targetCPUUtilizationPercentage` | int | `70` | HPA CPU target |
| `ingress.enabled` | bool | `false` | Reserved values; current chart does not render an Ingress |
| `ingress.className` | string | `""` | Reserved; supply operator-owned ingress only after authentication and TLS qualification |

### Troubleshooting Kubernetes Deployment

| Symptom | Diagnosis | Fix |
|---------|-----------|-----|
| Pods stuck in `Pending` | `kubectl describe pod` — check events | Insufficient resources → scale node pool or reduce requests |
| Pods in `CrashLoopBackOff` | `kubectl logs <pod>` — check Java errors | Wrong JVM opts, missing config, or port conflict |
| Workers not registering | Check Worker logs for registration errors | Verify `PANGROVA_COORDINATOR_URL` env var points to Coordinator Service |
| HPA not scaling | `kubectl describe hpa` — check metrics | Ensure metrics-server is installed: `kubectl top pods -n pangrova` |
| ConfigMap not updating | Pods use old config after `helm upgrade` | Restart pods: `kubectl rollout restart statefulset/pangrova-worker -n pangrova` |
| External routing | Check operator-provided authenticated ingress configuration | The chart renders Services, not an Ingress; never expose the NOOP development profile |
| PVC stuck in `Pending` | `kubectl describe pvc` | Check StorageClass exists and has available capacity |

---

## Multi-Tenancy — Namespace Isolation

The Helm chart can render per-tenant namespace isolation resources. Production
SQL tenant isolation additionally requires `tenant.enabled: true`, OAUTH2 or
LDAP authentication, membership provisioning and a verified HA/control-plane
configuration. The embedded `NOOP` development profile cannot meet those
requirements. In the installation example below,
`secure-coordinator-values.yaml` is an operator-provided file containing the
authenticated Coordinator configuration and related production overrides.

### Architecture

![Kubernetes deployment topology: ingress, control-plane namespace with Coordinator workloads, Worker namespace, and external PostgreSQL, object storage, and observability dependencies](../../website/static/img/diagrams/helm-topology.svg)

### Enable Multi-Tenancy

```yaml
# multi-tenant-values.yaml
multiTenancy:
  enabled: true
  tenants:
    - name: tenant-alpha
      namespace: pangrova-tenant-alpha
      resourceQuota:
        cpu: "16"
        memory: "64Gi"
        pods: "20"
        persistentVolumeClaims: "10"
        requestsStorage: "500Gi"
      workerReplicas: 3
      workerResources:
        requests: { cpu: "4", memory: "16Gi" }
        limits: { cpu: "8", memory: "32Gi" }
      autoscaling:
        enabled: true
        minReplicas: 2
        maxReplicas: 10
        targetCPUUtilizationPercentage: 70
        targetMemoryUtilizationPercentage: 80
    - name: tenant-beta
      namespace: pangrova-tenant-beta
      resourceQuota:
        cpu: "8"
        memory: "32Gi"
        pods: "10"
      workerReplicas: 2
  networkPolicy:
    allowFromControlPlane: true
```

Install:

```bash
helm install pangrova deploy/helm/pangrova -n pangrova \
    -f secure-coordinator-values.yaml -f multi-tenant-values.yaml
```

### What Gets Created Per Tenant

| Resource | Purpose |
|----------|---------|
| Namespace | Physical isolation boundary |
| ResourceQuota | CPU/memory/pod limits per tenant |
| LimitRange | Default container resource limits |
| NetworkPolicy (deny-all) | Block all cross-namespace traffic by default |
| NetworkPolicy (allow-intra) | Allow pods within same tenant to communicate |
| NetworkPolicy (allow-dns) | Allow DNS resolution for service discovery |
| NetworkPolicy (allow-control-plane) | Allow coordinator to reach tenant workers |
| StatefulSet (worker) | Isolated worker pool per tenant |
| HPA | Auto-scaling per tenant worker pool |
| Service (headless) | Worker discovery within tenant namespace |
| ConfigMap | Worker configuration |

### Network Isolation Model

- **Default deny**: All ingress and egress blocked by default
- **Intra-namespace**: Pods within the same tenant can communicate freely
- **Control plane**: Coordinator namespace can reach tenant workers (configurable)
- **DNS**: All pods can resolve DNS via kube-system
- **Cross-tenant**: Explicitly blocked — tenant-alpha cannot reach tenant-beta

### Testing Namespace Isolation

The render-only check exercises Helm's actual rendered resource wiring without
accessing Kubernetes. The live resource-wiring check requires an explicitly
selected disposable context; it reserves fresh namespaces and treats failed
installation or incomplete cleanup as failure. It never reuses existing
namespaces. A partial installation remains available for operator inspection
rather than deleting resources whose ownership is uncertain.

```bash
# Offline: requires Helm v3, not Kubernetes.
./deploy/helm/pangrova/tests/test-coordinator-identity.sh
./deploy/helm/pangrova/tests/test-index-storage.sh
./deploy/helm/pangrova/tests/test-namespace-isolation.sh --render-only

# Optional: live chart resource creation/readback in a disposable cluster.
./deploy/helm/pangrova/tests/test-namespace-isolation.sh --context isolated-test
```

Neither mode is proof of NetworkPolicy enforcement, running Pod readiness or
authenticated SQL tenant isolation. Before production sign-off, qualify the
same-source deployment with real authenticated queries, enforced resource
budgets, independently observed tenant results and actual recovery. Retain the
cluster identity, CNI and workload evidence for that candidate. See the
[production qualification gates](production-checklist.md#appendix--industry-grade-qualification-gates).
