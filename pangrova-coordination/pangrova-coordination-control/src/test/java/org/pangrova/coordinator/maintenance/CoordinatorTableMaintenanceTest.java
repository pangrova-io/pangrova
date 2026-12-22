package org.pangrova.coordinator.maintenance;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import org.pangrova.metadata.testinfra.TestCatalogRegistry;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.query.statement.ControlledTableMaintenance;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.persistence.table.memory.maintenance.InMemoryTableControlMaintenanceStore;
import org.pangrova.persistence.table.memory.control.InMemoryTableControlStore;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.table.config.TableControlSettings;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.SnapshotExpirationArgumentPolicy;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.connector.api.enums.WriterFenceKind;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.table.api.maintenance.CompactionResult;
import org.pangrova.table.maintenance.MaintenanceConfig;
import org.pangrova.table.api.enums.MaintenanceOutcome;
import org.pangrova.table.api.enums.ScheduledMaintenanceOutcome;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorTableMaintenanceTest {

    private static final Instant NOW = Instant.parse("2026-05-01T00:00:00Z");

    private TestMetadata metadata;
    private TestCatalogRegistry registry;
    private TableControlService control;
    private TableControlMaintenanceService policies;
    private TestLease lease;
    private MutableClock clock;
    private CoordinatorTableMaintenance spi;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(NOW);
        metadata = new TestMetadata();
        metadata.create("default", "orders", "uuid-orders", "ICEBERG");
        metadata.create("default", "paimon_tbl", "uuid-paimon", "PAIMON");
        ConnectorHandleFactory factory = descriptor ->
                new ConnectorCatalogHandle(descriptor, new TestConnector(metadata));
        control = new TableControlService(new InMemoryTableControlStore(),
                name -> registry.requireCurrentCatalogIdentity(name),
                new TableControlSettings(true, true, Set.of()), clock);
        registry = new TestCatalogRegistry(memoryTableStores(), new EmptyCatalogDeployments(), factory, null, null);
        registry.register(new CatalogDescriptor(
                "test_cat", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));
        registry.setTableControlService(control);
        policies = new TableControlMaintenanceService(
                new InMemoryTableControlMaintenanceStore(), clock);
        lease = new TestLease();
        var executor = new ControlledTableMaintenance(
                registry, policies, lease, "coordinator-1", Duration.ofMinutes(5), clock,
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        spi = new CoordinatorTableMaintenance(
                registry, policies, executor, MaintenanceConfig.defaults(), clock,
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
    }

    @Test
    void managedTableRunsEveryPolicyOperationAutomatically() {
        TableControlRecord record = managed("orders");

        assertThat(spi.runScheduledMaintenance("test_cat.default.orders", () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.COMPACTION_COMPLETED);

        List<TableMaintenanceRun> runs = policies.listRuns(record.tableId(), 10);
        assertThat(runs).hasSize(3);
        assertThat(runs).allSatisfy(run -> {
            assertThat(run.mode()).isEqualTo("AUTOMATIC");
            assertThat(run.actor()).isEqualTo("system:maintenance");
            assertThat(run.state()).isEqualTo(MaintenanceRunState.SUCCEEDED);
        });
        assertThat(runs).extracting(TableMaintenanceRun::operation)
                .containsExactlyInAnyOrder(MaintenanceOperation.COMPACT,
                        MaintenanceOperation.EXPIRE_SNAPSHOTS,
                        MaintenanceOperation.REMOVE_ORPHAN_FILES);
        assertThat(metadata.procedures()).containsExactlyInAnyOrder(
                "compact", "expire_snapshots", "remove_orphan_files");
        assertThat(lease.released).isTrue();
    }

    @Test
    void onlyDeclaredAutomaticOperationsAreDiscoveredAndExecuted() {
        TableControlRecord record = managed("orders");
        String name = record.qualifiedName();
        metadata.maintenanceOperations = Set.of("EXPIRE_SNAPSHOTS", "REMOVE_ORPHAN_FILES");

        assertThat(spi.isScheduledMaintenanceDue(name)).isTrue();
        assertThat(spi.compact(name, () -> { }).outcome()).isEqualTo(MaintenanceOutcome.SKIPPED);
        assertThat(spi.runScheduledMaintenance(name, () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.OTHER_OPERATION_COMPLETED);
        assertThat(metadata.procedures()).containsExactly("expire_snapshots", "remove_orphan_files");
        assertThat(policies.listRuns(record.tableId(), 10)).extracting(TableMaintenanceRun::operation)
                .containsExactlyInAnyOrder(MaintenanceOperation.EXPIRE_SNAPSHOTS,
                        MaintenanceOperation.REMOVE_ORPHAN_FILES);
        assertThat(spi.isScheduledMaintenanceDue(name)).isFalse();

        clock.advance(Duration.ofDays(14));
        metadata.maintenanceOperations = Set.of();
        assertThat(spi.isScheduledMaintenanceDue(name)).isFalse();
        assertThat(spi.runScheduledMaintenance(name, () -> { })).isEqualTo(ScheduledMaintenanceOutcome.SKIPPED);
        assertThat(metadata.procedures()).hasSize(2);
    }

    @Test
    void workerOnlyCompactionWithoutQualifiedHostDoesNotBlockOtherDeclaredOperations() {
        TableControlRecord record = managed("paimon_tbl");
        String name = record.qualifiedName();
        metadata.workerOnlyCompaction = true;
        metadata.maintenanceOperations = Set.of("COMPACT", "EXPIRE_SNAPSHOTS");
        assertThat(spi.isScheduledMaintenanceDue(name)).isTrue();
        assertThat(spi.compact(name, () -> { }).outcome()).isEqualTo(MaintenanceOutcome.SKIPPED);
        assertThat(spi.runScheduledMaintenance(name, () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.OTHER_OPERATION_COMPLETED);
        assertThat(metadata.procedures()).containsExactly("expire_snapshots");
        assertThat(policies.listRuns(record.tableId(), 10)).extracting(TableMaintenanceRun::operation)
                .containsExactly(MaintenanceOperation.EXPIRE_SNAPSHOTS);
        assertThat(spi.isScheduledMaintenanceDue(name)).isFalse();
    }

    @Test
    void capabilityDisappearingDuringCycleIsRecheckedBeforeTheNextOperation() {
        var record = managed("orders");
        metadata.maintenanceOperations = Set.of("COMPACT", "EXPIRE_SNAPSHOTS");
        metadata.afterProcedure = () -> metadata.maintenanceOperations = Set.of("COMPACT");
        assertThat(spi.runScheduledMaintenance(record.qualifiedName(), () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.COMPACTION_COMPLETED);
        assertThat(metadata.procedures()).containsExactly("compact");
        assertThat(policies.listRuns(record.tableId(), 10)).extracting(TableMaintenanceRun::operation)
                .containsExactly(MaintenanceOperation.COMPACT);
    }

    @Test
    void noWorkRetentionDoesNotReportCompletedOperation() {
        var record = managed("orders");
        metadata.maintenanceOperations = Set.of("EXPIRE_SNAPSHOTS");
        metadata.resultRows = List.of();
        assertThat(spi.runScheduledMaintenance(record.qualifiedName(), () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.SKIPPED);
        assertThat(metadata.procedures()).containsExactly("expire_snapshots");
    }

    @Test
    void secondScanIsNotDueUntilThePolicyIntervalElapses() {
        managed("orders");
        String name = "test_cat.default.orders";

        assertThat(spi.isScheduledMaintenanceDue(name)).isTrue();
        spi.runScheduledMaintenance(name, () -> { });
        assertThat(spi.isScheduledMaintenanceDue(name)).isFalse();

        clock.advance(Duration.ofHours(2));
        assertThat(spi.isScheduledMaintenanceDue(name)).isTrue();
    }

    @Test
    void recentMixedHistoryDoesNotResetRetentionCooldown() {
        var record = managed("orders");
        String name = record.qualifiedName();
        var expired = policies.beginRun(record, MaintenanceOperation.EXPIRE_SNAPSHOTS,
                "MANUAL", "v1", "alice");
        var vacuum = policies.beginRun(record, MaintenanceOperation.VACUUM, "MANUAL", "v1", "alice");
        policies.finishRun(expired, MaintenanceRunState.SUCCEEDED, "v1", Map.of());
        policies.finishRun(vacuum, MaintenanceRunState.SUCCEEDED, "v1", Map.of());
        // More than a whole former global-history window, all newer than retention.
        for (int index = 0; index < 125; index++) {
            clock.advance(Duration.ofSeconds(1));
            var compaction = policies.beginRun(record, MaintenanceOperation.OPTIMIZE,
                    "MANUAL", "v1", "alice");
            policies.finishRun(compaction, MaintenanceRunState.SKIPPED, "v1", Map.of());
        }
        var status = spi.getMaintenanceStatus(name);
        assertThat(status.lastCompactionAttemptTime()).isEqualTo(NOW.plusSeconds(125));
        assertThat(status.lastSnapshotExpireAttemptTime()).isEqualTo(NOW);
        assertThat(status.lastOrphanCleanupAttemptTime()).isEqualTo(NOW);
        assertThat(spi.isScheduledMaintenanceDue(name)).isFalse();
        assertThat(spi.runScheduledMaintenance(name, () -> { })).isEqualTo(ScheduledMaintenanceOutcome.SKIPPED);
        assertThat(metadata.procedures()).isEmpty();

        // At the actual policy boundary, only the due retention action is issued.
        metadata.maintenanceOperations = Set.of("REMOVE_ORPHAN_FILES");
        clock.advance(Duration.ofHours(6).minusSeconds(125));
        assertThat(spi.isScheduledMaintenanceDue(name)).isTrue();
        assertThat(spi.runScheduledMaintenance(name, () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.OTHER_OPERATION_COMPLETED);
        assertThat(metadata.procedures()).containsExactly("remove_orphan_files");
    }

    @Test
    void uncontrolledTableIsInvisibleToTheScheduler() {
        assertThat(spi.isScheduledMaintenanceDue("test_cat.default.orders")).isFalse();

        assertThat(spi.runScheduledMaintenance("test_cat.default.orders", () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.SKIPPED);

        assertThat(metadata.procedures()).isEmpty();
        assertThat(lease.released).isFalse();
    }

    @Test
    void automaticDiscoverySkipsAnotherTenantBeforeOpeningTheConnector() {
        var session = org.pangrova.metadata.connector.DefaultConnectorSession.fromSessionContext(
                new org.pangrova.metadata.api.session.MetadataSessionContext("alice", "test_cat", "default",
                        "UTC", "en", Map.of(), "other", "", "create-orders"));
        var record = control.registrations().registerCreatedFromConnector(metadata, session, "test_cat",
                "default", "orders", "alice", registry.requireCurrentCatalogIdentity("test_cat")).orElseThrow();
        assertThat(record.observationTenant()).isEqualTo("other");
        metadata.lookupFailure = new IllegalStateException("automatic discovery crossed tenant boundary");
        assertThat(spi.isScheduledMaintenanceDue(record.qualifiedName())).isFalse();
        assertThat(spi.compact(record.qualifiedName(), () -> { }).outcome()).isEqualTo(MaintenanceOutcome.SKIPPED);
        assertThat(spi.runScheduledMaintenance(record.qualifiedName(), () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.SKIPPED);
        var page = new ControlledTableSource(control, policies).scanAfter(Optional.empty(), 1);
        assertThat(page.candidates()).isEmpty();
        assertThat(page.nextAfter()).contains(record.tableId());
        assertThat(lease.epoch).isEqualTo(1);
        assertThat(policies.listRuns(record.tableId(), 10)).isEmpty();
    }

    @Test
    void writeNoticeCannotBorrowAnotherTenantWhenSystemHasNoTarget() {
        var record = managed("orders");
        metadata.tables.remove("default.orders");
        assertThat(spi.isScheduledMaintenanceDue(record.qualifiedName())).isFalse();
        var result = spi.compact(record.qualifiedName(), () -> { });
        assertThat(result.outcome()).isEqualTo(MaintenanceOutcome.SKIPPED);
        assertThat(result.filesCompacted()).isEmpty();
        assertThat(metadata.procedures()).isEmpty();
        assertThat(policies.listRuns(record.tableId(), 10)).isEmpty();
    }

    @Test
    void failingLookupCannotBeReportedAsAnAbsentAutomaticTarget() {
        var record = managed("orders");
        metadata.lookupFailure = new IllegalStateException("catalog unavailable");
        assertThatThrownBy(() -> spi.compact(record.qualifiedName(), () -> { }))
                .isSameAs(metadata.lookupFailure);
        assertThat(metadata.procedures()).isEmpty();
        assertThat(policies.listRuns(record.tableId(), 10)).isEmpty();
    }

    @Test
    void writeTriggeredCompactionForUncontrolledTableReportsSkippedWithoutMetrics() {
        CompactionResult result = spi.compact("test_cat.default.orders", () -> { });

        assertThat(result.outcome()).isEqualTo(MaintenanceOutcome.SKIPPED);
        assertThat(result.filesCompacted()).isEmpty();
        assertThat(result.filesProduced()).isEmpty();
        assertThat(result.bytesRewritten()).isEmpty();
        assertThat(metadata.procedures()).isEmpty();
    }

    @Test
    void unavailableAndKnownZeroStatisticsRemainDistinctFromSourceWorkUnits() {
        String name = "test_cat.default.orders";
        var unavailable = spi.getMaintenanceStatus(name);
        assertThat(unavailable.totalFilesCount()).isEmpty();
        assertThat(unavailable.totalSizeBytes()).isEmpty();
        assertThat(unavailable.smallFilesCount()).isEmpty();
        assertThat(unavailable.snapshotCount()).isEmpty();
        assertThat(unavailable.equalityDeleteFiles()).isEmpty();
        assertThat(unavailable.equalityDeleteBytes()).isEmpty();
        assertThat(unavailable.orphanFilesEstimate()).isEmpty();
        managed("orders");
        assertThat(spi.getMaintenanceStatus(name).totalSizeBytes()).isEmpty();
        metadata.statistics = new TableStatistics(0L, 0L, 42L, Map.of());
        var observed = spi.getMaintenanceStatus(name);
        assertThat(observed.totalSizeBytes()).hasValue(0L);
        assertThat(observed.totalFilesCount()).isEmpty();
        assertThat(observed.smallFilesCount()).isEmpty();
        metadata.statisticsFailure = true;
        assertThat(spi.getMaintenanceStatus(name).totalSizeBytes()).isEmpty();
    }

    @Test
    void completedProcedureWithoutCountersDoesNotInventZeroOrFail() {
        TableControlRecord record = managed("orders");
        CompactionResult result = spi.compact("test_cat.default.orders", () -> { });
        assertThat(result.outcome()).isEqualTo(MaintenanceOutcome.COMPLETED);
        assertThat(result.filesCompacted()).isEmpty();
        assertThat(result.filesProduced()).isEmpty();
        assertThat(result.bytesRewritten()).isEmpty();
        assertThat(policies.listRuns(record.tableId(), 10))
                .extracting(TableMaintenanceRun::state).containsExactly(MaintenanceRunState.SUCCEEDED);
    }

    @Test
    void actualZeroAndLargeIntegralCountersArePreservedWithoutNarrowing() {
        managed("orders");
        metadata.resultRows = List.of(TypedRow.builder()
                .putLong("files_compacted", 0L)
                .putLong("files_produced", (long) Integer.MAX_VALUE + 1)
                .putLong("bytes_rewritten", Long.MAX_VALUE).build());
        CompactionResult result = spi.compact("test_cat.default.orders", () -> { });
        assertThat(result.outcome()).isEqualTo(MaintenanceOutcome.COMPLETED);
        assertThat(result.filesCompacted()).hasValue(0L);
        assertThat(result.filesProduced()).hasValue((long) Integer.MAX_VALUE + 1);
        assertThat(result.bytesRewritten()).hasValue(Long.MAX_VALUE);
    }

    @Test
    void invalidAndAbsentCounterRepresentationsRemainUnknownAfterNormalCompletion() {
        managed("orders");
        metadata.resultRows = List.of(TypedRow.builder()
                .putLong("files_compacted", -1L)
                .putRaw("files_produced", 2.5)
                .putString("bytes_rewritten", "unknown").build());
        CompactionResult result = spi.compact("test_cat.default.orders", () -> { });
        assertThat(result.outcome()).isEqualTo(MaintenanceOutcome.COMPLETED);
        assertThat(result.filesCompacted()).isEmpty();
        assertThat(result.filesProduced()).isEmpty();
        assertThat(result.bytesRewritten()).isEmpty();
    }

    @Test
    void nonCompactionCycleAndSkippedOtherOperationsKeepDistinctOutcomes() {
        TableControlRecord record = adopt("paimon_tbl");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "EXPIRE_SNAPSHOTS"), "alice");
        String name = "test_cat.default.paimon_tbl";
        assertThat(spi.compact(name, () -> { }).outcome()).isEqualTo(MaintenanceOutcome.SKIPPED);
        assertThat(spi.cleanOrphans(name, Duration.ofDays(7), () -> { }).outcome())
                .isEqualTo(MaintenanceOutcome.SKIPPED);
        metadata.resultRows = List.of(TypedRow.builder().putLong("expired_snapshots", 0L).build());
        assertThat(spi.runScheduledMaintenance(name, () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.OTHER_OPERATION_COMPLETED);
        assertThat(spi.runScheduledMaintenance(name, () -> { }))
                .isEqualTo(ScheduledMaintenanceOutcome.SKIPPED);
        assertThat(metadata.procedures()).containsExactly("expire_snapshots");
    }

    @Test
    void completedRetentionProceduresPreserveOnlyTheirIndependentlyReportedCounters() {
        managed("orders");
        String name = "test_cat.default.orders";
        metadata.resultRows = List.of(TypedRow.builder().putInt("expired_snapshots", 0).build());
        var expired = spi.expireSnapshots(name, Duration.ofDays(7), () -> { });
        assertThat(expired.outcome()).isEqualTo(MaintenanceOutcome.COMPLETED);
        assertThat(expired.snapshotsExpired()).hasValue(0L);
        metadata.resultRows = List.of(TypedRow.builder().putLong("deleted_bytes", 0L).build());
        var cleanup = spi.cleanOrphans(name, Duration.ofDays(7), () -> { });
        assertThat(cleanup.outcome()).isEqualTo(MaintenanceOutcome.COMPLETED);
        assertThat(cleanup.filesRemoved()).isEmpty();
        assertThat(cleanup.bytesReclaimed()).hasValue(0L);
    }

    @Test
    void multipleProcedureRowsDoNotInventAnAggregateSummary() {
        managed("orders");
        metadata.resultRows = List.of(
                TypedRow.builder().putLong("files_compacted", 1L).build(),
                TypedRow.builder().putLong("files_compacted", 2L).build());
        CompactionResult result = spi.compact("test_cat.default.orders", () -> { });
        assertThat(result.outcome()).isEqualTo(MaintenanceOutcome.COMPLETED);
        assertThat(result.filesCompacted()).isEmpty();
    }

    @Test
    void procedureWithoutSummaryRowReportsNoWorkInsteadOfACompletedRewrite() {
        managed("orders");
        metadata.resultRows = List.of();
        CompactionResult result = spi.compact("test_cat.default.orders", () -> { });
        assertThat(result.outcome()).isEqualTo(MaintenanceOutcome.SKIPPED);
        assertThat(result.filesCompacted()).isEmpty();
        assertThat(result.filesProduced()).isEmpty();
        assertThat(result.bytesRewritten()).isEmpty();
    }

    @Test
    void cleanupWithoutSummaryRowReportsNoWorkInsteadOfACompletedRewrite() {
        managed("orders");
        metadata.resultRows = List.of();
        var cleanup = spi.cleanOrphans("test_cat.default.orders", Duration.ofDays(7), () -> { });
        assertThat(cleanup.outcome()).isEqualTo(MaintenanceOutcome.SKIPPED);
        assertThat(cleanup.filesRemoved()).isEmpty();
    }

    @Test
    void issuedProcedureWithLostAuthorityRemainsExceptionalInsteadOfSkipped() {
        TableControlRecord record = managed("orders");
        metadata.afterProcedure = () -> lease.renewAllowed = false;
        assertThatThrownBy(() -> spi.compact("test_cat.default.orders", () -> { }))
                .hasMessageContaining("Maintenance lease lost");
        assertThat(metadata.procedures()).containsExactly("compact");
        assertThat(policies.listRuns(record.tableId(), 10))
                .extracting(TableMaintenanceRun::state).containsExactly(MaintenanceRunState.FAILED);
    }

    @Test
    void scheduledStopPreservesAlreadyCompletedCompactionAndDoesNotStartNextPolicyAction() {
        var record = managed("orders");
        var stop = new java.util.concurrent.atomic.AtomicBoolean();
        metadata.afterProcedure = () -> stop.set(true);
        assertThatThrownBy(() -> spi.runScheduledMaintenance("test_cat.default.orders", () -> {
            if (stop.get()) throw new IllegalStateException("maintenance term ended");
        })).hasMessageContaining("maintenance term ended");
        assertThat(metadata.procedures()).containsExactly("compact");
        assertThat(policies.listRuns(record.tableId(), 10))
                .extracting(TableMaintenanceRun::state).containsExactly(MaintenanceRunState.SUCCEEDED);
        assertThat(lease.released).isTrue();
    }

    @Test
    void linkedTableRunsOnlyExplicitlyEnabledOperations() {
        TableControlRecord record = adopt("paimon_tbl");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "COMPACT"), "alice");

        spi.runScheduledMaintenance("test_cat.default.paimon_tbl", () -> { });

        assertThat(metadata.procedures()).containsExactly("compact");
        assertThat(policies.listRuns(record.tableId(), 10)).hasSize(1);
    }

    @Test
    void icebergExpirationUsesRetainCountAndTimeHorizon() {
        managed("orders");

        spi.runScheduledMaintenance("test_cat.default.orders", () -> { });

        Map<String, String> args = metadata.arguments("expire_snapshots");
        assertThat(args).containsEntry("arg1", "10");
        assertThat(args).containsEntry("arg2",
                String.valueOf(NOW.minus(Duration.ofDays(7)).toEpochMilli()));
        assertThat(args).containsEntry("arg3", "false");
    }

    @Test
    void explicitRetentionAgeCanOnlyExtendPolicyProtection() {
        managed("orders");
        String name = "test_cat.default.orders";
        spi.expireSnapshots(name, Duration.ofDays(31), () -> {});
        spi.cleanOrphans(name, Duration.ofDays(31), () -> {});
        var cutoff = Long.toString(NOW.minus(Duration.ofDays(31)).toEpochMilli());
        assertThat(metadata.arguments("expire_snapshots")).containsEntry("arg2", cutoff);
        assertThat(metadata.arguments("remove_orphan_files")).containsEntry("arg1", cutoff);
        assertThatThrownBy(() -> spi.cleanOrphans(name, Duration.ofSeconds(-1), () -> {}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(metadata.procedures()).containsExactly("expire_snapshots", "remove_orphan_files");
    }

    @Test
    void shorterRequestedAgeCannotReduceProtectionOrBecomeAPaimonCount() {
        managed("orders");
        spi.expireSnapshots("test_cat.default.orders", Duration.ofDays(1), () -> {});
        assertThat(metadata.arguments("expire_snapshots")).containsEntry("arg2",
                Long.toString(NOW.minus(Duration.ofDays(7)).toEpochMilli()));
        var table = adopt("paimon_tbl");
        policies.applyAdoptionProperties(table, Map.of("maintenance_operations", "EXPIRE_SNAPSHOTS"), "alice");
        assertThatThrownBy(() -> spi.expireSnapshots("test_cat.default.paimon_tbl", Duration.ofDays(31), () -> {}))
                .hasMessageContaining("cannot enforce the requested snapshot retention age");
        assertThat(metadata.procedures()).containsExactly("expire_snapshots");
        assertThat(policies.listRuns(table.tableId(), 10)).isEmpty();
    }

    @Test
    void paimonExpirationUsesRetainWindowOnly() {
        TableControlRecord record = adopt("paimon_tbl");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "EXPIRE_SNAPSHOTS"), "alice");

        spi.runScheduledMaintenance("test_cat.default.paimon_tbl", () -> { });

        Map<String, String> args = metadata.arguments("expire_snapshots");
        assertThat(args).containsEntry("arg1", "10");
        assertThat(args).containsEntry("arg2", "10");
        assertThat(args).containsEntry("arg3", "false");
    }

    @Test
    void leaseContentionSurfacesToTheSchedulerAndSkipsTheCycle() {
        TableControlRecord record = managed("orders");
        lease.busy = true;

        assertThatThrownBy(() -> spi.runScheduledMaintenance(
                "test_cat.default.orders", () -> { }))
                .hasMessageContaining("already in progress");

        assertThat(metadata.procedures()).isEmpty();
        assertThat(policies.listRuns(record.tableId(), 10))
                .extracting(TableMaintenanceRun::state)
                .containsExactly(MaintenanceRunState.SKIPPED);
    }

    private TableControlRecord managed(String table) {
        return control.registrations().registerCreated("test_cat", "default", table, "alice",
                Optional.of(identity(table)), Optional.of(version())).orElseThrow();
    }

    private TableControlRecord adopt(String table) {
        return control.registrations().adopt("test_cat", "default", table, "alice",
                Optional.of(identity(table)), Optional.of(version()));
    }

    private TableIdentity identity(String table) {
        return metadata.getTableIdentity(null, new Handle("default." + table)).orElseThrow();
    }

    private static TableVersionToken version() {
        return TableVersionToken.of("ICEBERG", "uuid", "v1");
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> now;

        MutableClock(Instant now) {
            this.now = new AtomicReference<>(now);
        }

        void advance(Duration duration) {
            now.updateAndGet(current -> current.plus(duration));
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    }

    private static final class TestConnector implements Connector {
        private final ConnectorMetadata metadata;

        TestConnector(ConnectorMetadata metadata) {
            this.metadata = metadata;
        }

        @Override public ConnectorMetadata getMetadata(ConnectorSession s) { return metadata; }
        @Override public ConnectorSplitManager getSplitManager() { return null; }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() { return null; }
    }

    private static final class TestMetadata implements ConnectorMetadata {

        private final Map<String, ConnectorTableMetadata> tables = new LinkedHashMap<>();
        private final Map<String, String> uuids = new LinkedHashMap<>();
        private final Map<String, String> formats = new LinkedHashMap<>();
        private final List<ServiceCall> calls = new ArrayList<>();
        private TableStatistics statistics = TableStatistics.UNKNOWN;
        private boolean statisticsFailure;
        private List<TypedRow> resultRows;
        private Runnable afterProcedure = () -> {};
        private Set<String> maintenanceOperations = Set.of("COMPACT", "EXPIRE_SNAPSHOTS", "REMOVE_ORPHAN_FILES");
        private boolean workerOnlyCompaction;
        private RuntimeException lookupFailure;

        void create(String schema, String table, String uuid, String format) {
            SchemaTableName name = new SchemaTableName(schema, table);
            tables.put(key(name), new ConnectorTableMetadata(name, List.of("id"), List.of(), Map.of()));
            uuids.put(key(name), uuid);
            formats.put(key(name), format);
        }

        String format(String table) {
            return formats.get("default." + table);
        }

        List<String> procedures() {
            return calls.stream().map(ServiceCall::procedure).toList();
        }

        Map<String, String> arguments(String procedure) {
            return calls.stream()
                    .filter(call -> call.procedure().equals(procedure))
                    .findFirst()
                    .map(ServiceCall::arguments)
                    .orElseThrow();
        }

        private static String key(SchemaTableName name) {
            return name.schema() + "." + name.table();
        }

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
            if (lookupFailure != null) throw lookupFailure;
            return tables.containsKey(key(name)) ? new Handle(key(name)) : null;
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session,
                ConnectorTableHandle handle) {
            return tables.get(((Handle) handle).key);
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session,
                ConnectorTableHandle handle) {
            return Map.of();
        }

        @Override
        public TableStatistics getTableStatistics(ConnectorSession session,
                ConnectorTableHandle handle) {
            if (statisticsFailure) throw new IllegalStateException("statistics unavailable");
            return statistics;
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            return List.of("default");
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
            return tables.values().stream().map(ConnectorTableMetadata::table).toList();
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
            throw new UnsupportedOperationException("createSchema not supported");
        }

        @Override
        public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
            if (!listSchemaNames(session).contains(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            return Optional.empty();
        }

        @Override
        public Optional<TableIdentity> getTableIdentity(ConnectorSession session,
                ConnectorTableHandle handle) {
            String key = ((Handle) handle).key;
            return Optional.of(new TableIdentity(
                    formats.get(key), uuids.get(key), "s3://bucket/" + key, "schema"));
        }

        @Override
        public Optional<TableVersionToken> observeVersion(ConnectorSession session,
                ConnectorTableHandle handle) {
            String key = ((Handle) handle).key;
            return Optional.of(TableVersionToken.of(formats.get(key), uuids.get(key), "v1"));
        }

        @Override
        public TableCapabilities getTableCapabilities(ConnectorSession session, ConnectorTableHandle handle) {
            return new TableCapabilities(false, false, false, false, false, false,
                    Set.of(), maintenanceOperations, WriterFenceKind.NONE);
        }

        @Override
        public boolean requiresQualifiedWorkerCompaction(ConnectorSession session, ConnectorTableHandle handle) {
            return workerOnlyCompaction;
        }

        @Override
        public Optional<SnapshotExpirationArgumentPolicy> snapshotExpirationArgumentPolicy(
                ConnectorSession session, ConnectorTableHandle handle) {
            return Optional.of("PAIMON".equalsIgnoreCase(formats.get(((Handle) handle).key))
                    ? SnapshotExpirationArgumentPolicy.countRange()
                    : SnapshotExpirationArgumentPolicy.countAndCutoff());
        }

        @Override
        public List<TypedRow> executeProcedure(ConnectorSession session, String procedureName,
                Map<String, String> arguments) {
            calls.add(new ServiceCall(procedureName, Map.copyOf(arguments)));
            afterProcedure.run();
            if (resultRows != null) return resultRows;
            return List.of(TypedRow.builder().putString("result", procedureName + " succeeded")
                    .build());
        }
    }

    private record ServiceCall(String procedure, Map<String, String> arguments) { }

    private record Handle(String key) implements ConnectorTableHandle { }

    private static final class TestLease implements DistributedLease {
        private final Map<String, LeaseEntry> active = new java.util.concurrent.ConcurrentHashMap<>();
        private boolean busy;
        private boolean released;
        private volatile boolean renewAllowed = true;
        private long epoch = 1;

        @Override
        public Optional<LeaseEntry> tryAcquire(String leaseKey, String holderId, Duration duration) {
            if (busy) {
                return Optional.empty();
            }
            LeaseEntry entry = new LeaseEntry(leaseKey, holderId, epoch++, NOW, NOW.plus(duration));
            active.put(leaseKey, entry);
            return Optional.of(entry);
        }

        @Override
        public boolean tryRenew(String leaseKey, String holderId, long fence, Duration duration) {
            LeaseEntry entry = active.get(leaseKey);
            return renewAllowed && entry != null && entry.holderId().equals(holderId) && entry.epoch() == fence;
        }

        @Override
        public boolean release(String leaseKey, String holderId, long fence) {
            LeaseEntry entry = active.remove(leaseKey);
            released = entry != null;
            return released;
        }

        @Override
        public Optional<LeaseEntry> currentHolder(String leaseKey) {
            return Optional.ofNullable(active.get(leaseKey));
        }
    }

    private static final class EmptyCatalogDeployments implements CatalogDeploymentRepository {
        @Override
        public java.util.Optional<org.pangrova.metadata.api.catalog.CatalogDescriptor>
                findCatalogDescriptorRevision(String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        private final Map<String, CatalogDescriptor> descriptors = new LinkedHashMap<>();

        @Override public void saveCatalogDescriptor(CatalogDescriptor d) { descriptors.put(d.name(), d); }
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String n) {
            return Optional.ofNullable(descriptors.get(n));
        }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
            return descriptors.entrySet().removeIf(entry -> entry.getValue().identity().equals(expected));
        }
        @Override public List<CatalogDescriptor> listAllCatalogDescriptors() { return List.of(); }

    }
}
