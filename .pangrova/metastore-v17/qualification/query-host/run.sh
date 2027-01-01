#!/usr/bin/env bash
# Use the client, Worker and Coordinator outputs from the same reactor build as the supplied MetaServer.
set -euo pipefail
umask 077
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
: "${JAVA_HOME:?JDK 17 required}"
: "${META_TEST_CLASSPATH_FILE:?combined client, Worker and Coordinator test classpath required}"
: "${META_SERVER_BIN:?absolute path to the built Rust meta-server required}"
[[ "$("$JAVA_HOME/bin/javac" -version)" == 'javac 17.'* ]]
[[ "$META_SERVER_BIN" = /* && -x "$META_SERVER_BIN" && -s "$META_TEST_CLASSPATH_FILE" ]]
cp="$("${PYTHON:-python3}" -B "$here/query_classpath.py" "$META_TEST_CLASSPATH_FILE")"
if [[ "$#" -gt 0 ]]; then
    [[ "$#" == 1 && ("$1" == "--generated-append" || "$1" == "--generated-create" || "$1" == "--embedding" || "$1" == "--native-worker" || "$1" == "--native-worker-lost-replies" || "$1" == "--native-worker-unresolved" || "$1" == "--catalog-alter" || "$1" == "--semantic" || "$1" == "--stream" || "$1" == "--stream-append" || "$1" == "--quality-worker" || "$1" == "--quality-write-warning" || "$1" == "--quality-write-error" || "$1" == "--scheduled-quality" || "$1" == "--quality" || "$1" == "--materialization-refresh" || "$1" == "--materialization" || "$1" == "--index" || "$1" == "--lance-quality" || "$1" == "--iceberg-create" || "$1" == "--paimon-create" || "$1" == "--paimon-evolve" || "$1" == "--peer-routing" || "$1" == "--query-recovery" || "$1" == "--sql-sessions" || "$1" == "--maintenance" || "$1" == "--lineage") ]]
fi
if [[ "${1:-}" == "--stream-append" || "${1:-}" == "--materialization-refresh" || "${1:-}" == "--generated-append" || "${1:-}" == "--generated-create" || "${1:-}" == "--embedding" || "${1:-}" == "--quality-worker" || "${1:-}" == "--quality-write-warning" || "${1:-}" == "--quality-write-error" || "${1:-}" == "--scheduled-quality" || "${1:-}" == "--native-worker" || "${1:-}" == "--native-worker-lost-replies" || "${1:-}" == "--native-worker-unresolved" ]]; then
    : "${META_WORKER_CLASSPATH_FILE:?independent Worker runtime classpath required}"
    [[ "$META_WORKER_CLASSPATH_FILE" = /* && -s "$META_WORKER_CLASSPATH_FILE" ]]
fi
if [[ "${1:-}" == "--stream-append" || "${1:-}" == "--materialization-refresh" || "${1:-}" == "--generated-append" || "${1:-}" == "--generated-create" || "${1:-}" == "--iceberg-create" || "${1:-}" == "--paimon-create" || "${1:-}" == "--paimon-evolve" || "${1:-}" == "--quality" || "${1:-}" == "--materialization" || "${1:-}" == "--index" || "${1:-}" == "--quality-worker" || "${1:-}" == "--quality-write-warning" || "${1:-}" == "--quality-write-error" || "${1:-}" == "--scheduled-quality" ]]; then
    # The test MinIO and the authenticated host share only these ephemeral process secrets.
    set +x
    PANGROVA_QUALITY_ACCESS="$(openssl rand -hex 8)"
    PANGROVA_QUALITY_SECRET="$(openssl rand -hex 24)"
    export PANGROVA_QUALITY_ACCESS PANGROVA_QUALITY_SECRET
fi
export PANGROVA_QUERY_HOST_SCENARIO="${1:-}"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/pangrova-query-host.XXXXXXXX")"
trap 'rm -rf -- "$tmp"' EXIT
mkdir "$tmp/classes" "$tmp/data"
if [[ "${1:-}" == "--lineage" ]]; then
    "$JAVA_HOME/bin/javac" -encoding UTF-8 -proc:none --release 17 -cp "$cp" \
        -d "$tmp/classes" "$here/LiveLineageHost.java" "$here/LiveLineageDelivery.java" \
        "$here/LineageAcceptance.java" "$here/WorkerLifecycleQualification.java" "$here/LiveWorkerProcess.java"
    export PANGROVA_REQUIRE_META_INTEROP=1
    "$JAVA_HOME/bin/java" --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
        -Djava.io.tmpdir="$tmp" -Dpangrova.meta.server.bin="$META_SERVER_BIN" \
        -cp "$tmp/classes:$cp" org.pangrova.metastore.client.LiveLineageHost "$tmp/data"
    exit
fi
if [[ "${1:-}" == "--maintenance" ]]; then
    "$JAVA_HOME/bin/javac" -encoding UTF-8 -proc:none --release 17 -cp "$cp" \
        -d "$tmp/classes" "$here/LiveMaintenanceElection.java" "$here/LiveMaintenanceLeader.java" \
        "$here/LiveMaintenanceCutover.java" "$here/LiveScheduledRequest.java"
    export PANGROVA_REQUIRE_META_INTEROP=1
    "$JAVA_HOME/bin/java" -Djava.io.tmpdir="$tmp" -Dpangrova.meta.server.bin="$META_SERVER_BIN" \
        -cp "$tmp/classes:$cp" org.pangrova.metastore.client.LiveMaintenanceElection "$tmp/data"
    exit
fi
launcher=LiveQueryHostQualification
extra=()
if [[ "${1:-}" == "--generated-append" || "${1:-}" == "--generated-create" || "${1:-}" == "--embedding" ]]; then
    launcher=LiveEmbeddingQualification
    ai="$here/../../../../pangrova-testing/pangrova-testing-integration-tests/src/test/java/org/pangrova/testing/integration/e2e/ai"
    extra=("$here/LiveEmbeddingQualification.java" "$ai/AiProviderDeployment.java" "$ai/SharedAiProvider.java")
fi
"$JAVA_HOME/bin/javac" -encoding UTF-8 -proc:none --release 17 -cp "$cp" \
    -d "$tmp/classes" "$here/LiveQueryHostQualification.java" "$here/LivePeerCalls.java" "$here/LostTaskWindowReplies.java" "$here/LostWriteReplies.java" "$here/LiveWriteEvidence.java" "$here/LiveHistoryProcess.java" "$here/LiveWorkerMembership.java" \
    "$here/LiveWorkerProcess.java" "$here/LiveCatalogSeed.java" "$here/LiveLanceCatalogSeed.java" "$here/LiveQualityTable.java" ${extra[@]+"${extra[@]}"}
export PANGROVA_REQUIRE_META_INTEROP=1
"$JAVA_HOME/bin/java" --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
    -Djava.io.tmpdir="$tmp" -Dpangrova.meta.server.bin="$META_SERVER_BIN" \
    -cp "$tmp/classes:$cp" "org.pangrova.metastore.client.$launcher" "$tmp/data" "$@"
