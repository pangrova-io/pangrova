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
import org.pangrova.connector.paimon.PaimonMaterializationSourceProvider;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.metastore.client.MaterializationAuthorityClient;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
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

/** Ordinary numeric Paimon FULL through public SQL, Meta authority, Native and physical query retirement. */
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

    private record ObservedSource(String connectorId, String canonicalName, String snapshotToken) {}

    private record ObservedAttempt(UUID id, String state, String refreshKind, boolean evidencePublished,
                                   UUID baseGeneration, String executionAnchor,
                                   List<ObservedSource> snapshots) {}

    private record ObservedGeneration(UUID id, GenerationState state, RefreshKind refreshKind,
                                      UUID producingAttempt, String commitFingerprint,
                                      PhysicalTableRef physicalTable) {}

    @Test
    void originalFullPublishesSdkRowsAndPhysicallyRetiresItsNativeExecution() throws Exception {
        MetaFileFixture authority = fileAuthorityFixture();
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String sourceTable = "ordinary_source_" + suffix;
        String source = CATALOG + "." + SCHEMA + "." + sourceTable;
        String logicalTable = "ordinary_rollup_" + suffix;
        String logical = CATALOG + "." + SCHEMA + "." + logicalTable;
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
            var generation = publishedGeneration(authority, logicalTable);
            assertThat(id.canonicalName()).contains(logicalTable);
            assertThat(generation.state()).isEqualTo(GenerationState.PUBLISHED);
            assertThat(generation.refreshKind()).isEqualTo(RefreshKind.FULL);
            var attempt = publishedAttempt(authority, logicalTable, generation.id());
            assertThat(attempt.state()).isEqualTo("PUBLISHED");
            assertThat(attempt.evidencePublished()).isTrue();
            assertThat(attempt.refreshKind()).isEqualTo("FULL");
            assertThat(attempt.baseGeneration()).isNull();
            assertThat(attempt.snapshots()).hasSize(1);
            var originalSource = attempt.snapshots().get(0);
            assertThat(originalSource.connectorId()).isEqualTo("paimon");
            assertThat(originalSource.canonicalName()).isEqualTo("paimon:" + source);
            assertThat(originalSource.snapshotToken()).isEqualTo(Long.toString(firstSnapshot));
            String execution = attempt.executionAnchor();
            Awaitility.await("actual original Paimon FULL physical retirement").atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> {
                        assertThat(active.get().retired).contains(execution);
                        assertThat(queryManager.getActiveQueryIds()).doesNotContain(execution);
                        taskTracker.requireQueryExecutionDrained(execution);
                        assertThat(activeAnchor(authority, execution)).isFalse();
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

            assertOrdinaryEvidenceAwaitingRelease(authority, logicalTable, generation.id());
            assertOrdinaryPinReleased(authority, logicalTable, generation.id());
            try (var sdk = sdkCatalog()) {
                var materialized = (FileStoreTable) sdk.getTable(Identifier.create(SCHEMA, logicalTable));
                assertThat(sdkIds(materialized)).containsExactly(11L, 22L);
                var observer = new PaimonMaterializationSourceProvider(CATALOG, sdk)
                        .ordinaryHoldObserver().orElseThrow();
                var selected = observer.select(new PinnedSource(TENANT, sourceKey(source),
                        new org.pangrova.connector.api.materialization.SourceSnapshotRef("paimon",
                                Long.toString(firstSnapshot), "schema", "policy", java.time.Instant.now(), true),
                        generation.producingAttempt().toString()));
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

    private static org.pangrova.connector.api.materialization.SourceRef sourceKey(String source) {
        var parts = source.split("\\.", -1);
        return new org.pangrova.connector.api.materialization.SourceRef("paimon", parts[0], parts[1], parts[2]);
    }

    private static ObservedGeneration publishedGeneration(MetaFileFixture authority, String logicalTable) {
        var snapshot = authority.materializationSnapshot(CATALOG, SCHEMA, logicalTable, 100);
        var declaration = snapshot.declaration(CATALOG, SCHEMA, logicalTable).orElseThrow();
        var active = declaration.active().orElseThrow();
        var physical = authority.materializationPhysical(CATALOG, SCHEMA, logicalTable, active.id());
        var physicalParts = physical.generation().physicalTable().split("\\.", -1);
        assertThat(physicalParts).hasSize(3);
        return new ObservedGeneration(active.id(), GenerationState.PUBLISHED,
                RefreshKind.valueOf(active.refreshKind()), active.id(), active.commitFingerprint(),
                new PhysicalTableRef(physicalParts[0], physicalParts[1], physicalParts[2]));
    }

    private static ObservedAttempt publishedAttempt(MetaFileFixture authority, String logicalTable,
            UUID generation) {
        var snapshot = authority.materializationSnapshot(CATALOG, SCHEMA, logicalTable, 100);
        var history = snapshot.history(CATALOG, SCHEMA, logicalTable).stream()
                .filter(entry -> entry.attemptId().equals(generation) && "PUBLISHED".equals(entry.state()))
                .findFirst().orElseThrow();
        var retained = authority.materializationRetained(CATALOG, SCHEMA, logicalTable, generation);
        assertThat(retained.generation()).isEqualTo(generation);
        assertThat(retained.attempt()).isEqualTo(history.attemptId());
        assertThat(retained.released()).isFalse();
        var snapshots = retained.sources().stream().map(source -> new ObservedSource(
                "paimon", "paimon:" + source.source().catalog() + "." + source.source().schema()
                        + "." + source.source().table(),
                Long.toString(source.snapshot().orElseThrow()))).toList();
        return new ObservedAttempt(retained.attempt(), history.state(), history.refreshKind(),
                retained.wire().getAttempt().getState().equals("PUBLISHED"),
                retained.baseGeneration().orElse(null), retained.attempt().toString(), snapshots);
    }

    private static void assertOrdinaryEvidenceAwaitingRelease(MetaFileFixture authority, String logicalTable,
            UUID generation) {
        var retained = authority.materializationRetained(CATALOG, SCHEMA, logicalTable, generation);
        assertThat(retained.sources()).hasSize(1);
        var source = retained.sources().get(0);
        assertThat(source.released()).isFalse();
        assertThat(source.proofSha256().size()).isPositive();
        assertThat(source.headSha256().size()).isPositive();
        assertThat(source.useSha256().size()).isPositive();
        assertThat(source.metadata().revision().sizeBytes()).isPositive();
        assertThat(retained.wire().getAttempt().getState()).isEqualTo("PUBLISHED");
        var directory = authority.materializationSnapshot(CATALOG, SCHEMA, logicalTable, 100);
        assertThat(directory.declaration(CATALOG, SCHEMA, logicalTable)).isPresent();
    }

    private static void assertOrdinaryPinReleased(MetaFileFixture authority, String logicalTable, UUID generation) {
        Awaitility.await("Meta ordinary materialization source release").atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> {
                    var retained = authority.materializationRetained(CATALOG, SCHEMA, logicalTable, generation);
                    assertThat(retained.sources()).hasSize(1);
                    var source = retained.sources().get(0);
                    assertThat(source.released()).isTrue();
                    assertThat(source.terminalEvent()).isPresent();
                    assertThat(source.terminalRevision()).isPresent();
                    assertThat(source.releasedAt()).isPresent();
                    assertThat(source.proofSha256().size()).isPositive();
                });
    }

    private static boolean activeAnchor(MetaFileFixture authority, String execution) {
        return authority.anchors().current(execution).isPresent();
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
