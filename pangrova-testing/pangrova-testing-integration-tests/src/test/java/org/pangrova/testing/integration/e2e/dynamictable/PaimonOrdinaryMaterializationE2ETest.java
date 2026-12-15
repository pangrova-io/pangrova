package org.pangrova.testing.integration.e2e.dynamictable;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.paimon.PaimonMaterializationSourceProvider;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.enums.SourceRetentionMode;
import org.pangrova.materialization.api.port.SourceSnapshotPinner;
import org.pangrova.materialization.usecase.SourcePinSweeper;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary numeric Paimon FULL through public SQL, Native and physical query retirement. */
@ResourceLock("pangrova-shared-dynamic-table-runtime")
class PaimonOrdinaryMaterializationE2ETest extends SqlE2ETestBase {
    private static final String CATALOG = "paimon_catalog";
    private static final String SCHEMA = "default";
    private static final String TENANT = "e2e-tenant";
    private static final int MAX_OBSERVED_FACTS = 256;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.paimon(CATALOG, SCHEMA, paimonWarehouse().toString()));
    }

    @Test
    void originalFullPublishesSdkRowsAndPhysicallyRetiresItsNativeExecution() throws Exception {
        var authority = installDurableDynamicTableRuntime();
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String sourceTable = "ordinary_source_" + suffix;
        String source = CATALOG + "." + SCHEMA + "." + sourceTable;
        String logical = CATALOG + "." + SCHEMA + ".ordinary_rollup_" + suffix;
        var id = new MaterializationId(new TenantId(TENANT), QualifiedName.parse(logical));

        dataSetup.createTestTable(CATALOG, SCHEMA, sourceTable, "id BIGINT");
        sqlRunner.execute("INSERT INTO " + source + " VALUES (11), (22)");
        long firstSnapshot;
        try (var sdk = sdkCatalog()) {
            var table = (FileStoreTable) sdk.getTable(Identifier.create(SCHEMA, sourceTable));
            firstSnapshot = table.snapshotManager().latestSnapshotId();
            assertThat(firstSnapshot).isPositive();
            assertThat(sdkIds(table)).containsExactly(11L, 22L);
        }

        // Observers see existing accepted receipts; they never submit reports or change query ownership.
        // Detach the captured state at test exit because the shared tracker outlives this class.
        var active = new AtomicReference<>(new ExecutionFacts());
        taskTracker.addExecutionDrainListener(actual -> {
            var facts = active.get();
            if (facts != null) {
                var attempt = actual.getAttempt();
                var issued = taskTracker.getTaskRequest(attempt.getTaskId());
                if (facts.receipts.size() >= MAX_OBSERVED_FACTS) {
                    facts.exceeded.set(true);
                } else if (issued != null) {
                    facts.receipts.putIfAbsent(attempt.getTaskId(),
                            new Accepted(issued.taskRequest().getAttempt(), actual));
                }
            }
        });
        taskTracker.addQueryRetirementListener(query -> {
            var facts = active.get();
            if (facts != null) {
                if (facts.retired.size() >= MAX_OBSERVED_FACTS) {
                    facts.exceeded.set(true);
                } else {
                    facts.retired.add(query);
                }
            }
        });
        try {
            sqlRunner.executeDdl("CREATE DYNAMIC TABLE " + logical
                    + " REFRESH_MODE = SNAPSHOT AS SELECT id FROM " + source);
            var generation = authority.repository().findPublishedGeneration(id).orElseThrow();
            assertThat(generation.state()).isEqualTo(GenerationState.PUBLISHED);
            assertThat(generation.refreshKind()).isEqualTo(RefreshKind.FULL);
            var attempt = authority.repository().findAttempt(generation.producingAttempt()).orElseThrow();
            assertThat(attempt.state()).isEqualTo(AttemptState.PUBLISHED);
            assertThat(attempt.evidence()).isEqualTo(generation.evidence()).isPresent();
            assertThat(attempt.baseGeneration()).isEmpty();
            assertThat(attempt.sourceVector().snapshots()).hasSize(1);
            var originalSource = attempt.sourceVector().snapshots().entrySet().iterator().next();
            assertThat(originalSource.getKey().connectorId()).isEqualTo("paimon");
            assertThat(originalSource.getKey().canonicalName()).isEqualTo("paimon:" + source);
            assertThat(originalSource.getValue().snapshotToken()).isEqualTo(Long.toString(firstSnapshot));
            String execution = attempt.fence().executionAnchor();
            Awaitility.await("actual original Paimon FULL physical retirement").atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> {
                        assertThat(active.get().retired).contains(execution);
                        assertThat(queryManager.getActiveQueryIds()).doesNotContain(execution);
                        taskTracker.requireQueryExecutionDrained(execution);
                        assertThat(activeAnchor(execution)).isFalse();
                    });
            assertThat(active.get().exceeded).isFalse();
            var receipts = active.get().receipts.values().stream()
                    .filter(fact -> execution.equals(fact.issued().getQueryOrJobId())).toList();
            assertThat(receipts).isNotEmpty().allSatisfy(fact -> {
                var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(fact.drain());
                assertThat(CanonicalExecutionDrainReports.decode(compact.toByteArray(), fact.issued()))
                        .isEqualTo(compact);
            });
            assertThat(receipts).anySatisfy(fact -> {
                assertThat(fact.drain().getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
                assertThat(fact.drain().getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE);
                assertThat(fact.drain().getExecutionDrainState())
                        .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED);
            });

            assertOrdinaryEvidenceAwaitingRelease(attempt);
            try (var sdk = sdkCatalog()) {
                var sweeper = new SourcePinSweeper(authority.repository(), releasePinner(sdk),
                        java.time.Instant::now);
                var report = sweeper.sweep(Duration.ZERO, 10);
                assertThat(report.released()).isOne();
                assertThat(report.failed()).isZero();
                assertThat(report.examined()).isOne();
            }
            assertOrdinaryPinReleased(attempt);
            try (var sdk = sdkCatalog()) {
                var physical = generation.physicalTable();
                var materialized = (FileStoreTable) sdk.getTable(Identifier.create(physical.schema(), physical.table()));
                assertThat(sdkIds(materialized)).containsExactly(11L, 22L);
                var observer = new PaimonMaterializationSourceProvider(CATALOG, sdk)
                        .ordinaryHoldObserver().orElseThrow();
                var selected = observer.select(new PinnedSource(TENANT, originalSource.getKey(),
                        originalSource.getValue(), attempt.id().value().toString()));
                var original = (FileStoreTable) sdk.getTable(Identifier.create(SCHEMA, sourceTable));
                assertThat(original.tagManager().get(selected.holderReference())).isEmpty();
                assertThat(sdkIds(original)).containsExactly(11L, 22L);
            }
            assertThat(sqlRunner.execute("SELECT id FROM " + logical + " ORDER BY id"))
                    .extracting(row -> row.getLong("id")).containsExactly(11L, 22L);
        } finally {
            active.set(null);
        }
    }

    private static void assertOrdinaryEvidenceAwaitingRelease(RefreshAttempt attempt) throws Exception {
        try (var connection = stateStoreDataSource().getConnection();
             var query = connection.prepareStatement("""
                     SELECT p.state, p.evidence_contract, p.selected_hold, p.acquired_hold,
                         p.release_observation, a.ordinary_source_hold_drain_receipt
                     FROM materialization.source_pins p
                     JOIN materialization.attempts a ON a.attempt_id=p.attempt_id
                     WHERE p.attempt_id=?
                     """)) {
            query.setObject(1, attempt.id().value());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("ACQUIRED");
                assertThat(rows.getInt(2)).isOne();
                assertThat(rows.getBytes(3)).isNotEmpty();
                assertThat(rows.getBytes(4)).isNotEmpty();
                assertThat(rows.getBytes(5)).isNull();
                assertThat(rows.getBytes(6)).isNotEmpty();
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void assertOrdinaryPinReleased(RefreshAttempt attempt) throws Exception {
        try (var connection = stateStoreDataSource().getConnection();
             var query = connection.prepareStatement("""
                     SELECT p.state, p.snapshot_token, p.evidence_contract, p.selected_hold, p.acquired_hold,
                         p.release_observation, a.ordinary_source_hold_drain_receipt
                     FROM materialization.source_pins p
                     JOIN materialization.attempts a ON a.attempt_id=p.attempt_id
                     WHERE p.attempt_id=?
                     """)) {
            query.setObject(1, attempt.id().value());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("RELEASED");
                assertThat(rows.getString(2)).isEqualTo(
                        attempt.sourceVector().snapshots().values().iterator().next().snapshotToken());
                assertThat(rows.getInt(3)).isOne();
                assertThat(rows.getBytes(4)).isNotEmpty();
                assertThat(rows.getBytes(5)).isNotEmpty();
                assertThat(rows.getBytes(6)).isNotEmpty();
                assertThat(rows.getBytes(7)).isNotEmpty();
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static SourceSnapshotPinner releasePinner(Catalog catalog) {
        var provider = new PaimonMaterializationSourceProvider(CATALOG, catalog);
        var observer = provider.ordinaryHoldObserver().orElseThrow();
        return new SourceSnapshotPinner() {
            @Override
            public SourceRetentionMode selectRetention(RefreshAttempt attempt) {
                throw new UnsupportedOperationException("release-only pinner");
            }

            @Override
            public PinnedSource pin(String tenant, org.pangrova.connector.api.materialization.SourceRef source,
                    SourceSnapshotRef expected, String pinOwner) {
                throw new UnsupportedOperationException("release-only pinner");
            }

            @Override
            public ChangeSetPlan changeSet(PinnedSource from, PinnedSource to,
                    org.pangrova.connector.api.enums.ChangeSetMode mode, PartitionAlignment alignment) {
                throw new UnsupportedOperationException("release-only pinner");
            }

            @Override
            public ChangeProof verify(PinnedSource from, PinnedSource to, ChangeSetPlan plan) {
                throw new UnsupportedOperationException("release-only pinner");
            }

            @Override
            public void unpin(PinnedSource pinned) {
                provider.unpin(pinned);
            }

            @Override
            public OrdinarySourceHoldObserver.ReleaseObservation observeOrdinaryRelease(
                    OrdinarySourceHoldObserver.Selection selected) {
                return observer.observeRelease(selected);
            }
        };
    }

    private static boolean activeAnchor(String execution) throws Exception {
        try (var connection = stateStoreDataSource().getConnection();
             var query = connection.prepareStatement("SELECT 1 FROM execution_anchor WHERE execution_id=?")) {
            query.setString(1, execution);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static Catalog sdkCatalog() {
        var options = new Options();
        options.setString("warehouse", paimonWarehouse().toString());
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private static List<Long> sdkIds(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        var result = new ArrayList<Long>();
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                result.add(rows.next().getLong(0));
            }
        }
        return result.stream().sorted().toList();
    }

    private record Accepted(TaskAttemptId issued, TaskReport drain) {}

    private static final class ExecutionFacts {
        private final AtomicBoolean exceeded = new AtomicBoolean();
        private final Map<String, Accepted> receipts = new ConcurrentHashMap<>();
        private final Set<String> retired = ConcurrentHashMap.newKeySet();
    }
}
