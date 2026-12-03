#!/usr/bin/env bash
# Helm namespace resource-wiring test. Use --render-only for offline checks or
# explicitly select a disposable Kubernetes context for live resource checks.
# Neither mode establishes network policy enforcement, Pod readiness, authenticated
# SQL isolation or a production qualification result.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHART_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

CONTEXT=""
if [[ $# == 1 && "$1" == "--render-only" ]]; then
    :
elif [[ $# == 2 && "$1" == "--context" && -n "$2" ]]; then
    CONTEXT="$2"
else
    echo "Usage: $0 --render-only | --context <disposable-kubernetes-context>" >&2
    exit 2
fi
work="$(mktemp -d)"
run_id="$(basename "$work" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9')"
RELEASE_NAME="pangrova-test-$run_id"
CONTROL_NS="$RELEASE_NAME"
TENANT_A_NS="$RELEASE_NAME-alpha"
TENANT_B_NS="$RELEASE_NAME-beta"
HELM_BIN="${HELM_BIN:-helm}"
KUBECTL_BIN="${KUBECTL_BIN:-kubectl}"
created=false
installed=false
install_attempted=false

kube() { "$KUBECTL_BIN" --context "$CONTEXT" "$@"; }
helm_in_context() { "$HELM_BIN" --kube-context "$CONTEXT" "$@"; }

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

pass() { echo -e "${GREEN}[PASS]${NC} $1"; }
fail() { echo -e "${RED}[FAIL]${NC} $1"; FAILURES=$((FAILURES + 1)); }
info() { echo -e "${YELLOW}[INFO]${NC} $1"; }

FAILURES=0

# Scope every command to the selected context and reserve fresh disposable
# namespaces. Never uninstall a release we did not successfully install or
# delete a namespace whose ownership marker cannot be verified.
cleanup() {
    local status=$?
    local cleanup_failed=0
    if [[ "$created" == true ]]; then
        local owner
        if ! owner="$(kube get namespace "$CONTROL_NS" -o 'jsonpath={.metadata.labels.pangrova-test-run}')"; then
            echo "Cleanup incomplete: cannot verify namespace ownership" >&2
            cleanup_failed=1
        elif [[ "$owner" != "$run_id" ]]; then
            echo "Cleanup incomplete: refusing to delete an unowned namespace" >&2
            cleanup_failed=1
        fi
    fi
    if [[ "$installed" == true && "$cleanup_failed" == 0 ]]; then
        # Helm attaches release ownership to its cluster-scoped Namespace
        # objects. Check both before asking Helm to uninstall the fixture.
        for ns in "$TENANT_A_NS" "$TENANT_B_NS"; do
            local tenant_owner
            if ! tenant_owner="$(kube get namespace "$ns" -o                 'jsonpath={.metadata.annotations.meta\.helm\.sh/release-name}{"|"}{.metadata.annotations.meta\.helm\.sh/release-namespace}')"; then
                echo "Cleanup incomplete: cannot verify ownership of tenant namespace $ns" >&2
                cleanup_failed=1
            elif [[ "$tenant_owner" != "$RELEASE_NAME|$CONTROL_NS" ]]; then
                echo "Cleanup incomplete: refusing to uninstall an unowned tenant namespace" >&2
                cleanup_failed=1
            fi
        done
        if [[ "$cleanup_failed" == 0 ]]; then
            if ! helm_in_context uninstall "$RELEASE_NAME" -n "$CONTROL_NS" --wait; then
                echo "Cleanup incomplete: retained $RELEASE_NAME for manual review" >&2
                cleanup_failed=1
            fi
            for ns in "$TENANT_A_NS" "$TENANT_B_NS"; do
                local remaining
                if ! remaining="$(kube get namespace "$ns" --ignore-not-found -o name)" || [[ -n "$remaining" ]]; then
                    echo "Cleanup incomplete: tenant namespace $ns not proven removed" >&2
                    cleanup_failed=1
                fi
            done
        fi
    elif [[ "$install_attempted" == true && "$installed" == false ]]; then
        # Failed installs may leave partial Helm-owned objects. Keep the release
        # record and namespaces for inspection; do not guess what was created.
        echo "Partial install may remain: context=$CONTEXT release=$RELEASE_NAME namespace=$CONTROL_NS" >&2
        cleanup_failed=1
    fi
    if [[ "$created" == true && "$cleanup_failed" == 0 ]]; then
        if ! kube delete namespace "$CONTROL_NS" --timeout=60s; then
            cleanup_failed=1
        fi
    fi
    rm -rf -- "$work"
    if [[ "$status" == 0 && "$cleanup_failed" != 0 ]]; then
        exit 1
    fi
    exit "$status"
}
trap cleanup EXIT

# --- Render or deploy the same multi-tenant fixture ---

cat > "$work/values.yaml" <<EOF
namespace: $CONTROL_NS

image:
  repository: pangrova/pangrova
  tag: latest
  pullPolicy: IfNotPresent

coordinator:
  replicas: 1
  resources:
    requests:
      cpu: "100m"
      memory: "256Mi"
    limits:
      cpu: "500m"
      memory: "512Mi"

worker:
  replicas: 1
  resources:
    requests:
      cpu: "100m"
      memory: "256Mi"
    limits:
      cpu: "500m"
      memory: "512Mi"

autoscaling:
  enabled: true
  minReplicas: 1
  maxReplicas: 3
  targetCPUUtilizationPercentage: 70

multiTenancy:
  enabled: true
  tenants:
    - name: tenant-alpha
      namespace: $TENANT_A_NS
      resourceQuota:
        cpu: "4"
        memory: "8Gi"
        pods: "10"
        persistentVolumeClaims: "5"
        requestsStorage: "100Gi"
      workerReplicas: 1
      workerResources:
        requests:
          cpu: "100m"
          memory: "256Mi"
        limits:
          cpu: "500m"
          memory: "512Mi"
      autoscaling:
        enabled: true
        minReplicas: 1
        maxReplicas: 5
        targetCPUUtilizationPercentage: 70
        targetMemoryUtilizationPercentage: 80
    - name: tenant-beta
      namespace: $TENANT_B_NS
      resourceQuota:
        cpu: "2"
        memory: "4Gi"
        pods: "5"
        persistentVolumeClaims: "3"
        requestsStorage: "50Gi"
      workerReplicas: 1
      workerResources:
        requests:
          cpu: "100m"
          memory: "256Mi"
        limits:
          cpu: "500m"
          memory: "512Mi"
      autoscaling:
        enabled: true
        minReplicas: 1
        maxReplicas: 3
        targetCPUUtilizationPercentage: 70
        targetMemoryUtilizationPercentage: 80
  networkPolicy:
    allowFromControlPlane: true
    additionalAllowedNamespaces: []
EOF

# Extract exactly one document by top-level kind and metadata identity. Scope
# each assertion to that document instead of matching an unrelated tenant.
document() {
    local kind="$1" namespace="$2" name="$3"
    awk -v wanted_kind="$kind" -v wanted_namespace="$namespace" -v wanted_name="$name" '
        function emit() {
            if (kind == wanted_kind && namespace == wanted_namespace && name == wanted_name) {
                printf "%s", buffer
                matches++
            }
        }
        /^---$/ {
            emit()
            kind=namespace=name=buffer=""
            metadata=0
            next
        }
        /^kind: / {kind=$2}
        /^metadata:$/ {metadata=1}
        /^[^ #]/ && $0 != "metadata:" {metadata=0}
        metadata && /^  name: / {name=$2}
        metadata && /^  namespace: / {namespace=$2}
        {buffer=buffer $0 "\n"}
        END {emit(); if (matches != 1) exit 1}
    ' "$work/manifests.yaml"
}

render_checks() {
    "$HELM_BIN" template "$RELEASE_NAME" "$CHART_DIR" -n "$CONTROL_NS" \
        --set developmentMode=true -f "$work/values.yaml" > "$work/manifests.yaml"
    local tenant ns cpu memory pods max doc deny
    for tenant in tenant-alpha tenant-beta; do
        if [[ "$tenant" == tenant-alpha ]]; then
            ns="$TENANT_A_NS"; cpu=4; memory=8Gi; pods=10; max=5
        else
            ns="$TENANT_B_NS"; cpu=2; memory=4Gi; pods=5; max=3
        fi
        doc="$(document Namespace "" "$ns")"
        grep -Fq "tenant: $tenant" <<< "$doc"
        doc="$(document ResourceQuota "$ns" "$tenant-quota")"
        grep -Fq "requests.cpu: \"$cpu\"" <<< "$doc"
        grep -Fq "requests.memory: \"$memory\"" <<< "$doc"
        grep -Fq "pods: \"$pods\"" <<< "$doc"
        document LimitRange "$ns" "$tenant-limits" >/dev/null
        deny="$(document NetworkPolicy "$ns" "$tenant-deny-all")"
        grep -Fq 'podSelector: {}' <<< "$deny"
        grep -Fq -- '- Ingress' <<< "$deny"
        grep -Fq -- '- Egress' <<< "$deny"
        if grep -Eq '^  (ingress|egress):' <<< "$deny"; then
            echo "Unexpected allow rule in $tenant-deny-all" >&2
            return 1
        fi
        document NetworkPolicy "$ns" "$tenant-allow-intra-namespace" >/dev/null
        document NetworkPolicy "$ns" "$tenant-allow-dns" >/dev/null
        doc="$(document NetworkPolicy "$ns" "$tenant-allow-control-plane")"
        grep -Fq "kubernetes.io/metadata.name: $CONTROL_NS" <<< "$doc"
        doc="$(document StatefulSet "$ns" pangrova-worker)"
        grep -Fq 'replicas: 1' <<< "$doc"
        grep -Fq "tenant: $tenant" <<< "$doc"
        grep -A1 -F 'name: PANGROVA_COORDINATOR_URL' <<< "$doc" \
            | grep -Fq "http://pangrova-coordinator-bootstrap.$CONTROL_NS.svc.cluster.local:8080"
        doc="$(document HorizontalPodAutoscaler "$ns" pangrova-worker)"
        grep -Fq "maxReplicas: $max" <<< "$doc"
        grep -Fq 'name: memory' <<< "$doc"
    done
    doc="$(document HorizontalPodAutoscaler "$CONTROL_NS" pangrova-worker)"
    grep -Fq 'maxReplicas: 3' <<< "$doc"
    echo "Namespace resource render checks passed"
    echo "Network policy enforcement, Pod readiness and authenticated SQL isolation: NOT TESTED"
}

if [[ -z "$CONTEXT" ]]; then
    render_checks
    exit 0
fi

info "Deploying the disposable resource-wiring fixture in context $CONTEXT..."
for ns in "$CONTROL_NS" "$TENANT_A_NS" "$TENANT_B_NS"; do
    existing="$(kube get namespace "$ns" --ignore-not-found -o name)"
    if [[ -n "$existing" ]]; then
        echo "Refusing to reuse existing namespace $ns" >&2
        exit 1
    fi
done
kube create -f - <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: $CONTROL_NS
  labels:
    pangrova-test-run: $run_id
EOF
created=true

# A successful install is required. Do not claim that Kubernetes workloads are
# ready: this development fixture creates resource declarations without external
# PostgreSQL, object storage or authentication prerequisites.
install_attempted=true
helm_in_context install "$RELEASE_NAME" "$CHART_DIR" \
    -n "$CONTROL_NS" --set developmentMode=true -f "$work/values.yaml"
installed=true

# --- Test 1: Verify tenant namespaces exist ---
info "Test 1: Verifying tenant namespaces..."
if kube get namespace "${TENANT_A_NS}" &>/dev/null; then
    pass "Tenant-alpha namespace '${TENANT_A_NS}' exists"
else
    fail "Tenant-alpha namespace '${TENANT_A_NS}' not found"
fi

if kube get namespace "${TENANT_B_NS}" &>/dev/null; then
    pass "Tenant-beta namespace '${TENANT_B_NS}' exists"
else
    fail "Tenant-beta namespace '${TENANT_B_NS}' not found"
fi

# Verify namespace labels
LABEL=$(kube get namespace "${TENANT_A_NS}" -o jsonpath='{.metadata.labels.tenant}' 2>/dev/null || echo "")
if [[ "${LABEL}" == "tenant-alpha" ]]; then
    pass "Tenant-alpha namespace has correct tenant label"
else
    fail "Tenant-alpha namespace missing tenant label (got: '${LABEL}')"
fi

# --- Test 2: Verify resource quotas ---
info "Test 2: Verifying resource quotas..."
QUOTA_CPU=$(kube get resourcequota tenant-alpha-quota -n "${TENANT_A_NS}" \
    -o jsonpath='{.spec.hard.requests\.cpu}' 2>/dev/null || echo "")
if [[ "${QUOTA_CPU}" == "4" ]]; then
    pass "Tenant-alpha resource quota CPU = 4"
else
    fail "Tenant-alpha resource quota CPU incorrect (got: '${QUOTA_CPU}', expected: '4')"
fi

QUOTA_MEM=$(kube get resourcequota tenant-alpha-quota -n "${TENANT_A_NS}" \
    -o jsonpath='{.spec.hard.requests\.memory}' 2>/dev/null || echo "")
if [[ "${QUOTA_MEM}" == "8Gi" ]]; then
    pass "Tenant-alpha resource quota memory = 8Gi"
else
    fail "Tenant-alpha resource quota memory incorrect (got: '${QUOTA_MEM}', expected: '8Gi')"
fi

QUOTA_PODS=$(kube get resourcequota tenant-alpha-quota -n "${TENANT_A_NS}" \
    -o jsonpath='{.spec.hard.pods}' 2>/dev/null || echo "")
if [[ "${QUOTA_PODS}" == "10" ]]; then
    pass "Tenant-alpha resource quota pods = 10"
else
    fail "Tenant-alpha resource quota pods incorrect (got: '${QUOTA_PODS}', expected: '10')"
fi

# Verify tenant-beta has different quota
QUOTA_B_CPU=$(kube get resourcequota tenant-beta-quota -n "${TENANT_B_NS}" \
    -o jsonpath='{.spec.hard.requests\.cpu}' 2>/dev/null || echo "")
if [[ "${QUOTA_B_CPU}" == "2" ]]; then
    pass "Tenant-beta resource quota CPU = 2 (different from alpha)"
else
    fail "Tenant-beta resource quota CPU incorrect (got: '${QUOTA_B_CPU}', expected: '2')"
fi

# --- Test 3: Verify network policies ---
info "Test 3: Verifying network policies..."
DENY_POLICY=$(kube get networkpolicy tenant-alpha-deny-all -n "${TENANT_A_NS}" \
    -o jsonpath='{.metadata.name}' 2>/dev/null || echo "")
if [[ "${DENY_POLICY}" == "tenant-alpha-deny-all" ]]; then
    pass "Tenant-alpha deny-all network policy exists"
else
    fail "Tenant-alpha deny-all network policy not found"
fi

INTRA_POLICY=$(kube get networkpolicy tenant-alpha-allow-intra-namespace -n "${TENANT_A_NS}" \
    -o jsonpath='{.metadata.name}' 2>/dev/null || echo "")
if [[ "${INTRA_POLICY}" == "tenant-alpha-allow-intra-namespace" ]]; then
    pass "Tenant-alpha allow-intra-namespace policy exists"
else
    fail "Tenant-alpha allow-intra-namespace policy not found"
fi

DNS_POLICY=$(kube get networkpolicy tenant-alpha-allow-dns -n "${TENANT_A_NS}" \
    -o jsonpath='{.metadata.name}' 2>/dev/null || echo "")
if [[ "${DNS_POLICY}" == "tenant-alpha-allow-dns" ]]; then
    pass "Tenant-alpha allow-dns policy exists"
else
    fail "Tenant-alpha allow-dns policy not found"
fi

CP_POLICY=$(kube get networkpolicy tenant-alpha-allow-control-plane -n "${TENANT_A_NS}" \
    -o jsonpath='{.metadata.name}' 2>/dev/null || echo "")
if [[ "${CP_POLICY}" == "tenant-alpha-allow-control-plane" ]]; then
    pass "Tenant-alpha allow-control-plane policy exists"
else
    fail "Tenant-alpha allow-control-plane policy not found"
fi

# Verify the declared deny-all policy covers both directions; enforcement is not tested.
POLICY_TYPES=$(kube get networkpolicy tenant-alpha-deny-all -n "${TENANT_A_NS}" \
    -o jsonpath='{.spec.policyTypes[*]}' 2>/dev/null || echo "")
if [[ "${POLICY_TYPES}" == *"Ingress"* ]] && [[ "${POLICY_TYPES}" == *"Egress"* ]]; then
    pass "Deny-all policy covers both Ingress and Egress"
else
    fail "Deny-all policy missing Ingress/Egress (got: '${POLICY_TYPES}')"
fi

# --- Test 4: Verify HPA ---
info "Test 4: Verifying HPA configuration..."
HPA_A=$(kube get hpa pangrova-worker -n "${TENANT_A_NS}" \
    -o jsonpath='{.spec.maxReplicas}' 2>/dev/null || echo "")
if [[ "${HPA_A}" == "5" ]]; then
    pass "Tenant-alpha HPA maxReplicas = 5"
else
    fail "Tenant-alpha HPA maxReplicas incorrect (got: '${HPA_A}', expected: '5')"
fi

HPA_B=$(kube get hpa pangrova-worker -n "${TENANT_B_NS}" \
    -o jsonpath='{.spec.maxReplicas}' 2>/dev/null || echo "")
if [[ "${HPA_B}" == "3" ]]; then
    pass "Tenant-beta HPA maxReplicas = 3"
else
    fail "Tenant-beta HPA maxReplicas incorrect (got: '${HPA_B}', expected: '3')"
fi

# Verify memory metric is present in HPA
HPA_METRICS=$(kube get hpa pangrova-worker -n "${TENANT_A_NS}" \
    -o jsonpath='{.spec.metrics[*].resource.name}' 2>/dev/null || echo "")
if [[ "${HPA_METRICS}" == *"memory"* ]]; then
    pass "Tenant-alpha HPA includes memory metric"
else
    fail "Tenant-alpha HPA missing memory metric (got: '${HPA_METRICS}')"
fi

# --- Test 5: Verify worker StatefulSet in tenant namespace ---
info "Test 5: Verifying tenant worker deployments..."
WORKER_A=$(kube get statefulset pangrova-worker -n "${TENANT_A_NS}" \
    -o jsonpath='{.spec.replicas}' 2>/dev/null || echo "")
if [[ "${WORKER_A}" == "1" ]]; then
    pass "Tenant-alpha worker StatefulSet exists with 1 replica"
else
    fail "Tenant-alpha worker StatefulSet incorrect (got replicas: '${WORKER_A}')"
fi

# Verify tenant label on worker pods
TENANT_LABEL=$(kube get statefulset pangrova-worker -n "${TENANT_A_NS}" \
    -o jsonpath='{.spec.template.metadata.labels.tenant}' 2>/dev/null || echo "")
if [[ "${TENANT_LABEL}" == "tenant-alpha" ]]; then
    pass "Tenant-alpha worker pods have tenant label"
else
    fail "Tenant-alpha worker pods missing tenant label (got: '${TENANT_LABEL}')"
fi

# Verify coordinator URL points to control plane namespace
COORD_URL=$(kube get statefulset pangrova-worker -n "${TENANT_A_NS}" \
    -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="PANGROVA_COORDINATOR_URL")].value}' 2>/dev/null || echo "")
if [[ "${COORD_URL}" == "http://pangrova-coordinator-bootstrap.${CONTROL_NS}.svc.cluster.local:8080" ]]; then
    pass "Tenant-alpha workers point to coordinator in control plane namespace"
else
    fail "Tenant-alpha workers have wrong coordinator URL (got: '${COORD_URL}')"
fi

# --- Test 6: Verify LimitRange ---
info "Test 6: Verifying LimitRange..."
LIMIT_RANGE=$(kube get limitrange tenant-alpha-limits -n "${TENANT_A_NS}" \
    -o jsonpath='{.metadata.name}' 2>/dev/null || echo "")
if [[ "${LIMIT_RANGE}" == "tenant-alpha-limits" ]]; then
    pass "Tenant-alpha LimitRange exists"
else
    fail "Tenant-alpha LimitRange not found"
fi

# --- Test 7: Verify control-plane HPA ---
info "Test 7: Verifying control-plane worker HPA..."
CP_HPA=$(kube get hpa pangrova-worker -n "${CONTROL_NS}" \
    -o jsonpath='{.spec.maxReplicas}' 2>/dev/null || echo "")
if [[ "${CP_HPA}" == "3" ]]; then
    pass "Control-plane HPA maxReplicas = 3"
else
    fail "Control-plane HPA maxReplicas incorrect (got: '${CP_HPA}', expected: '3')"
fi

# --- Summary ---
echo ""
echo "============================================"
if [[ ${FAILURES} -eq 0 ]]; then
    echo -e "${GREEN}RESOURCE WIRING CHECKS PASSED${NC}"
else
    echo -e "${RED}${FAILURES} TEST(S) FAILED${NC}"
fi
echo "============================================"
echo "Network policy enforcement, Pod readiness and authenticated SQL isolation: NOT TESTED"

exit ${FAILURES}
