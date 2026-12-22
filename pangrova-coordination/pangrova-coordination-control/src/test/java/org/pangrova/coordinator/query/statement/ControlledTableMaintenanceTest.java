package org.pangrova.coordinator.query.statement;

import org.pangrova.coordinator.exception.MaintenancePostSettlementException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.enums.MaintenanceRunDisposition;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import org.pangrova.metadata.testinfra.TestCatalogRegistry;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.query.audit.TableControlAuditEmitter;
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
import org.pangrova.table.api.ownership.TableControlStore;
import org.pangrova.table.api.maintenance.TableControlMaintenanceStore;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.table.config.TableControlSettings;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.security.api.enums.AuditEventType;
import org.pangrova.security.api.audit.AuditEventWriter;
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
import org.pangrova.connector.api.metadata.table.WorkerCompactionSource;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.connector.api.enums.WriterFenceKind;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.query.statement.StatementTestSessions.context;

class ControlledTableMaintenanceTest {

    private static final Instant NOW = Instant.parse("2026-05-01T00:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    private TestMetadata metadata;
    private TestCatalogRegistry registry;
    private TableControlMaintenanceService policies;
    private TestLease lease;
    private ControlledTableMaintenance maintenance;
    private AuditEventEmitter auditEmitter;
    private boolean failObservation;
    private boolean failAfterSettlement;
    private boolean mismatchedReceipt;

    @BeforeEach
    void setUp() {
        metadata = new TestMetadata();
        metadata.create("default", "orders", "uuid-orders");
        metadata.create("default", "external", "uuid-external");
        ConnectorHandleFactory factory = descriptor ->
                new ConnectorCatalogHandle(descriptor, new TestConnector(metadata));
        registry = new TestCatalogRegistry(memoryTableStores(), new EmptyCatalogDeployments(), factory, null, null);
        registry.register(new CatalogDescriptor(
                "test_cat", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));
        registry.setTableControlService(new TableControlService(
                observationStore(new InMemoryTableControlStore()), registry::requireCurrentCatalogIdentity,
                new TableControlSettings(true, true, Set.of())));
        policies = new TableControlMaintenanceService(
                settlementStore(new InMemoryTableControlMaintenanceStore()), CLOCK);
        lease = new TestLease();
        maintenance = new ControlledTableMaintenance(
                registry, policies, lease, "coordinator-1", Duration.ofMinutes(5), CLOCK, new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
    }

    @AfterEach
    void tearDown() {
        if (auditEmitter != null) {
            auditEmitter.close();
        }
    }

    @Test
    void replacedTableCannotInheritMaintenanceAuthorizationEvenWithTheSameVersion() {
        TableControlRecord record = adopt("external");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "COMPACT"), "alice");
        metadata.create("default", "external", "replacement");

        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("identity");
        assertThat(metadata.procedureCalls).isEmpty();
        assertThat(policies.listRuns(record.tableId(), 10).get(0).state())
                .isEqualTo(MaintenanceRunState.SKIPPED);
        assertThat(lease.released).isTrue();
    }

    @Test
    void identityChangeDuringExecutionIsAFailedRunRatherThanASkippedOrSuccessfulRun() {
        TableControlRecord record = adopt("external");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "COMPACT"), "alice");
        metadata.onExecute = () -> metadata.create("default", "external", "replacement");

        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("identity");
        assertThat(metadata.procedureCalls).hasSize(1);
        assertThat(policies.listRuns(record.tableId(), 10).get(0).state())
                .isEqualTo(MaintenanceRunState.FAILED);
        assertThat(registry.tableControl().find("test_cat", "default", "external").orElseThrow().state())
                .isEqualTo(org.pangrova.table.api.enums.TableControlState.QUARANTINED);
    }

    @Test
    void observedTablesAreRejectedBeforeTheConnectorRuns() {
        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "orders"), context()))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("OBSERVED");
        assertThat(metadata.procedureCalls).isEmpty();
    }

    @Test
    void linkedTablesNeedAnExplicitOperationPolicy() {
        adopt("external");

        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context()))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("not enabled");
        assertThat(metadata.procedureCalls).isEmpty();
    }

    @Test
    void linkedTableRunsAnAuthorizedOperationAndRecordsItByTableId() {
        TableControlRecord record = adopt("external");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "COMPACT"), "alice");

        List<TypedRow> rows = maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context());

        assertThat(metadata.procedureCalls)
                .containsExactly("compact|default.external");
        assertThat(rows).hasSize(1);
        var runs = policies.listRuns(record.tableId(), 10);
        assertThat(runs).hasSize(1);
        assertThat(runs.get(0).state()).isEqualTo(MaintenanceRunState.SUCCEEDED);
        assertThat(runs.get(0).versionBefore()).isEqualTo("uuid:v1");
        assertThat(runs.get(0).actor()).isEqualTo("statement-user");
        assertThat(lease.released).isTrue();
    }

    @Test
    void compactionStatusReopensPersistedRunWithoutAnExecutionOwnerOrConnectorProcedure() {
        var table = registerManagedOrders();
        var run = policies.admitRun(UUID.randomUUID(), table, MaintenanceOperation.COMPACT,
                "MANUAL", "original-version", "statement-user",
                Map.of("compaction_execution", "WORKER", "maintenance_tenant", "tenant-a"));
        // This tests the dispatch/history projection only, not physical SDK qualification.
        var task = new org.pangrova.coordinator.query.execution.dispatch.task.CallProcedureTask(registry, maintenance);
        var parser = new org.pangrova.parser.syntax.AntlrSqlParser();
        var statement = (org.pangrova.parser.api.ast.statement.maintenance.CallStatement) parser.parse(
                "CALL test_cat.compaction_status('default.orders','" + run.runId() + "')");
        var executing = task.execute(statement, StatementTestSessions.executionContext());
        assertThat(executing.category()).isEqualTo(org.pangrova.query.api.enums.StatementCategory.SHOW);
        assertThat(executing.rows()).singleElement().satisfies(row -> {
            assertThat(row.getString("state")).isEqualTo("RUNNING");
            assertThat(row.getLong("files_compacted")).isNull();
            assertThat(row.getString("execution_state")).isNull();
            assertThat(row.getLong("latest_page")).isNull();
        });
        var counts = new org.pangrova.connector.api.compaction.CompactionPublicationMetrics(6, 2);
        policies.finishRun(run, MaintenanceRunState.SUCCEEDED, "published-version", counts.details());
        // Allocate a fresh Coordinator executor which has no installed compaction host.
        var restarted = new ControlledTableMaintenance(registry, policies, lease, "coordinator-2",
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        var read = new org.pangrova.coordinator.query.execution.dispatch.task.CallProcedureTask(registry, restarted);
        var observed = read.execute(statement, StatementTestSessions.executionContext());
        assertThat(observed.rows()).singleElement().satisfies(row -> {
            assertThat(row.getString("task_id")).isEqualTo(run.runId().toString());
            assertThat(row.getString("state")).isEqualTo("SUCCEEDED");
            assertThat(row.getString("published_version")).isEqualTo("published-version");
            assertThat(row.getLong("files_compacted")).isEqualTo(6);
            assertThat(row.getLong("files_produced")).isEqualTo(2);
        });
        var latest = (org.pangrova.parser.api.ast.statement.maintenance.CallStatement) parser.parse(
                "CALL test_cat.compaction_status('default.orders')");
        assertThat(read.execute(latest, StatementTestSessions.executionContext()).rows())
                .isEqualTo(observed.rows());
        assertThat(lease.epoch).isEqualTo(1);
        assertThat(metadata.procedureCalls).isEmpty();
        assertThat(metadata.compactionCalls).isZero();
        assertThat(policies.listRuns(table.tableId(), 10)).hasSize(1);
    }

    @Test
    void workerOnlyCompactionCannotCreateLocalMaintenanceRunWithoutQualifiedHost() {
        var record = adopt("external");
        policies.applyAdoptionProperties(record, Map.of("maintenance_operations", "COMPACT"), "alice");
        metadata.workerOnlyCompaction = true;

        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context()))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("qualified independent Worker deployment");
        assertThat(metadata.procedureCalls).isEmpty();
        assertThat(metadata.compactionCalls).isZero();
        assertThat(policies.listRuns(record.tableId(), 10)).isEmpty();
        assertThat(lease.epoch).isEqualTo(1);
    }

    @Test
    void compactionAdoptsAlreadyCommittedFormatTerminalWithoutRewritingIt() {
        var record = adopt("external");
        policies.applyAdoptionProperties(record, Map.of("maintenance_operations", "COMPACT"), "alice");
        metadata.onExecute = () -> {
            var original = policies.findLatestRun(record.tableId(), MaintenanceOperation.COMPACT).orElseThrow();
            policies.finishRun(original, MaintenanceRunState.SUCCEEDED, "uuid:v2", Map.of("format_commit", "exact"));
        };
        maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context());
        var terminal = policies.findLatestRun(record.tableId(), MaintenanceOperation.COMPACT).orElseThrow();
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.SUCCEEDED);
        assertThat(terminal.versionAfter()).isEqualTo("uuid:v2");
        assertThat(terminal.details()).containsEntry("format_commit", "exact").doesNotContainKey("rows");
    }

    @Test
    void postPublicationFailureNeverRewritesAlreadyCommittedFormatTerminal() {
        var record = adopt("external");
        policies.applyAdoptionProperties(record, Map.of("maintenance_operations", "COMPACT"), "alice");
        metadata.onExecute = () -> {
            var original = policies.findLatestRun(record.tableId(), MaintenanceOperation.COMPACT).orElseThrow();
            policies.finishRun(original, MaintenanceRunState.SUCCEEDED, "uuid:v2", Map.of("format_commit", "exact"));
            throw new IllegalStateException("Uncertain post-publication acknowledgement");
        };
        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context()))
                .isInstanceOf(MaintenancePostSettlementException.class);
        var terminal = policies.findLatestRun(record.tableId(), MaintenanceOperation.COMPACT).orElseThrow();
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.SUCCEEDED);
        assertThat(terminal.versionAfter()).isEqualTo("uuid:v2");
        assertThat(terminal.details()).containsEntry("format_commit", "exact");
    }

    @Test
    void anActiveExternalWriterAbandonsTheRun() {
        TableControlRecord record = adopt("external");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "COMPACT"), "alice");
        metadata.version = sequence("v1", "v2");

        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context()))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("external writer");
        assertThat(metadata.procedureCalls).isEmpty();
        var runs = policies.listRuns(record.tableId(), 10);
        assertThat(runs.get(0).state()).isEqualTo(MaintenanceRunState.SKIPPED);
        assertThat(lease.released).isTrue();
    }

    @Test
    void aBusyLeaseRejectsMaintenance() {
        TableControlRecord record = adopt("external");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "COMPACT"), "alice");
        lease.busy = true;

        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context()))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("already in progress");
        assertThat(metadata.procedureCalls).isEmpty();
        assertThat(policies.listRuns(record.tableId(), 10).get(0).state())
                .isEqualTo(MaintenanceRunState.SKIPPED);
    }

    @Test
    void aCompletedRunIsAuditedWithItsOutcomeAndVersion() {
        TableControlRecord record = adopt("external");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "COMPACT"), "alice");
        RecordingAuditWriter writer = new RecordingAuditWriter();
        auditEmitter = new AuditEventEmitter(writer);
        maintenance.setTableControlAudit(new TableControlAuditEmitter(auditEmitter));

        maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "external"), context());

        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> writer.events.stream().anyMatch(event ->
                        event.eventType() == AuditEventType.TABLE_MAINTENANCE));
        AuditEvent event = writer.events.stream()
                .filter(e -> e.eventType() == AuditEventType.TABLE_MAINTENANCE)
                .findFirst().orElseThrow();
        assertThat(event.success()).isTrue();
        assertThat(event.properties())
                .containsEntry("table_id", record.tableId().toString())
                .containsEntry("operation", "COMPACT")
                .containsEntry("state", "SUCCEEDED")
                .containsEntry("version_before", "uuid:v1");
    }

    @Test
    void leaseLossBeforeExecutionSkipsTheConnector() {
        var record = registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version())).orElseThrow();
        lease.renewalAllowed = false;
        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "orders"), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("lease lost");
        assertThat(metadata.procedureCalls).isEmpty();
        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.SKIPPED));
    }

    @Test
    void leaseLossDuringExecutionCannotBeReportedAsSuccess() {
        var record = registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version())).orElseThrow();
        metadata.onExecute = () -> lease.renewalAllowed = false;
        assertThatThrownBy(() -> maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "orders"), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("lease lost");
        assertThat(metadata.procedureCalls).hasSize(1);
        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.FAILED));
    }

    @Test
    void leaseIsRenewedWhileTheConnectorIsStillExecuting() {
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version()));
        metadata.onExecute = () -> {
            int before = lease.renewals.get();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> lease.renewals.get() >= before + 2);
        };
        var executor = new ControlledTableMaintenance(
                registry, policies, lease, "renewing", Duration.ofMillis(30), CLOCK, new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        executor.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "orders"), context());
        assertThat(lease.released).isTrue();
    }

    @Test
    void requestsOnTheSameCoordinatorCannotReenterAnotherAttemptsLease() {
        var record = registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version())).orElseThrow();
        var realLease = new org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease(CLOCK);
        var executor = new ControlledTableMaintenance(
                registry, policies, realLease, "same-coordinator", Duration.ofMinutes(5), CLOCK, new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        var nested = new java.util.concurrent.atomic.AtomicBoolean();
        metadata.onExecute = () -> {
            if (nested.compareAndSet(false, true)) {
                assertThatThrownBy(() -> executor.execute(MaintenanceOperation.COMPACT,
                        Identifier.of("test_cat", "default", "orders"), context()))
                        .hasMessageContaining("already in progress");
            }
        };

        executor.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "orders"), context());

        assertThat(metadata.procedureCalls).hasSize(1);
        assertThat(policies.listRuns(record.tableId(), 10)).extracting(TableMaintenanceRun::state)
                .containsExactlyInAnyOrder(MaintenanceRunState.SUCCEEDED, MaintenanceRunState.SKIPPED);
        assertThat(realLease.currentHolder("table-maintenance:" + record.tableId())).isEmpty();
    }

    @Test
    void procedureCannotWeakenRetentionOrPassUnrecognizedArguments() {
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version()));
        var ref = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                "test_cat", "default", "orders");
        assertThatThrownBy(() -> maintenance.executeProcedure("expire_snapshots", ref,
                Map.of("arg0", "default.orders", "arg1", "1"), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("retention policy");
        assertThatThrownBy(() -> maintenance.executeProcedure("expire_snapshots", ref,
                Map.of("arg0", "default.orders", "arg2", String.valueOf(NOW.toEpochMilli())), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("retention policy");
        assertThatThrownBy(() -> maintenance.executeProcedure("expire_snapshots", ref,
                Map.of("arg0", "default.orders", "arg3", "1"), context()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("dry_run");
        assertThatThrownBy(() -> maintenance.executeProcedure("remove_orphan_files", ref,
                Map.of("arg0", "default.orders", "arg1", String.valueOf(NOW.toEpochMilli())), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("retention policy");
        assertThatThrownBy(() -> maintenance.executeProcedure("compact", ref,
                Map.of("arg0", "default.orders", "arg1", "ignored"), context()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at most 1");
        assertThat(metadata.procedureCalls).isEmpty();
    }

    @Test
    void procedureWithStrongerRetentionExecutesUnderThePolicyAndLease() {
        var record = registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version())).orElseThrow();
        maintenance.executeProcedure("expire_snapshots",
                new org.pangrova.connector.api.metadata.table.QualifiedTableName("test_cat", "default", "orders"),
                Map.of("arg0", "default.orders", "arg1", "20",
                        "arg2", String.valueOf(NOW.minus(Duration.ofDays(30)).toEpochMilli()), "arg3", "true"), context());
        assertThat(metadata.procedureCalls).containsExactly("expire_snapshots|default.orders|20");
        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.SUCCEEDED));
        assertThat(lease.released).isTrue();
    }

    @Test
    void changedRetentionWhileTheSdkPlansPreventsSnapshotMutation() {
        TableControlRecord record = adopt("external");
        policies.applyAdoptionProperties(record, Map.of("maintenance_operations", "EXPIRE_SNAPSHOTS"), "alice");
        metadata.beforeRetentionCommit = () -> policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "EXPIRE_SNAPSHOTS", "retain_last", "30"), "alice");

        assertThatThrownBy(() -> maintenance.executeAutomatic(MaintenanceOperation.EXPIRE_SNAPSHOTS,
                new org.pangrova.connector.api.metadata.table.QualifiedTableName("test_cat", "default", "external")))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("retention policy changed");
        assertThat(metadata.procedureCalls).isEmpty();
        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.FAILED));
        assertThat(lease.released).isTrue();
    }

    @Test
    void automaticExpirationUsesConnectorDeclaredCountAndCutoff() {
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version()));

        maintenance.executeAutomatic(MaintenanceOperation.EXPIRE_SNAPSHOTS,
                new org.pangrova.connector.api.metadata.table.QualifiedTableName("test_cat", "default", "orders"));

        assertThat(metadata.lastProcedureArguments).containsExactlyInAnyOrderEntriesOf(Map.of(
                "arg0", "default.orders", "arg1", "10",
                "arg2", String.valueOf(NOW.minus(Duration.ofDays(7)).toEpochMilli()), "arg3", "false"));
    }

    @Test
    void expirationDispatchesCountWindowWithoutInspectingFormatIdentity() {
        // The registered table still reports the same physical format in every
        // test. Its metadata contract, not its identifier, supplies argument semantics.
        metadata.expirationPolicy = Optional.of(SnapshotExpirationArgumentPolicy.countRange());
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version()));
        var ref = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                "test_cat", "default", "orders");

        maintenance.executeAutomatic(MaintenanceOperation.EXPIRE_SNAPSHOTS, ref);
        assertThat(metadata.lastProcedureArguments).containsExactlyInAnyOrderEntriesOf(
                Map.of("arg0", "default.orders", "arg1", "10", "arg2", "10", "arg3", "false"));

        maintenance.executeProcedure("expire_snapshots", ref,
                Map.of("arg0", "default.orders", "arg1", "30", "arg2", "20", "arg3", "true"), context());
        assertThat(metadata.lastProcedureArguments).containsExactlyInAnyOrderEntriesOf(
                Map.of("arg0", "default.orders", "arg1", "30", "arg2", "20", "arg3", "true"));

        assertThatThrownBy(() -> maintenance.executeProcedure("expire_snapshots", ref,
                Map.of("arg1", "20", "arg2", "30"), context()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("retain_max");
        assertThatThrownBy(() -> maintenance.executeProcedure("expire_snapshots", ref,
                Map.of("arg1", "20", "arg2", "1"), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("retention policy");
        assertThatThrownBy(() -> maintenance.executeProcedure("expire_snapshots", ref,
                Map.of("arg1", "2147483648"), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("retention policy");
        assertThat(metadata.procedureCalls).hasSize(2);
    }

    @Test
    void expirationNotDeclaredByConnectorIsRejectedBeforeProcedure() {
        metadata.expirationPolicy = Optional.empty();
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version()));
        var ref = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                "test_cat", "default", "orders");

        assertThatThrownBy(() -> maintenance.executeAutomatic(MaintenanceOperation.EXPIRE_SNAPSHOTS, ref))
                .hasMessageContaining("expire_snapshots is not supported");
        assertThat(metadata.procedureCalls).isEmpty();
    }

    @Test
    void managedVacuumUsesThePolicyOrphanAge() {
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version()));

        maintenance.execute(MaintenanceOperation.VACUUM,
                Identifier.of("test_cat", "default", "orders"), context());

        assertThat(metadata.procedureCalls)
                .containsExactly("remove_orphan_files|default.orders|"
                        + NOW.minus(Duration.ofDays(3)).toEpochMilli());
    }

    @Test
    void confirmedSuccessSurvivesVersionObservationFailure() {
        var record = registerManagedOrders();
        metadata.onExecute = () -> {
            metadata.version = () -> Optional.of(TableVersionToken.of("ICEBERG", "uuid", "v2"));
            failObservation = true;
        };

        assertThatThrownBy(this::compactOrders)
                .isInstanceOfSatisfying(MaintenancePostSettlementException.class, failure -> {
                    assertThat(failure.terminalState()).isEqualTo(MaintenanceRunState.SUCCEEDED);
                    assertThat(failure.runId()).isEqualTo(policies.listRuns(record.tableId(), 10).get(0).runId());
                    assertThat(failure).hasMessageContaining("table version observation");
                });

        assertConfirmedSuccess(record);
        assertThat(lease.released).isTrue();
    }

    @Test
    void synchronousAuditObserverFailureDoesNotReverseSuccess() {
        var record = registerManagedOrders();
        auditEmitter = new AuditEventEmitter(new RecordingAuditWriter()) {
            @Override
            public void emit(AuditEvent event) {
                throw new IllegalStateException("controlled audit observer failure");
            }
        };
        maintenance.setTableControlAudit(new TableControlAuditEmitter(auditEmitter));

        assertThat(compactOrders()).hasSize(1);

        assertConfirmedSuccess(record);
    }

    @Test
    void confirmedSuccessSurvivesLeaseReleaseFailure() {
        var record = registerManagedOrders();
        lease.failRelease = true;

        assertThatThrownBy(this::compactOrders)
                .isInstanceOfSatisfying(MaintenancePostSettlementException.class, failure -> {
                    assertThat(failure.terminalState()).isEqualTo(MaintenanceRunState.SUCCEEDED);
                    assertThat(failure).hasMessageContaining("lease release");
                });

        assertConfirmedSuccess(record);
    }

    @Test
    void unknownTerminalAcknowledgementNeverCausesAnOppositeSettlement() {
        var record = registerManagedOrders();
        failAfterSettlement = true;

        assertThatThrownBy(this::compactOrders)
                .isInstanceOf(TableControlException.class)
                .hasMessageContaining("controlled terminal acknowledgement failure");

        assertConfirmedSuccess(record);
        assertThat(lease.released).isTrue();
    }

    @Test
    void mismatchedTerminalAcknowledgementCannotReverseConfirmedRun() {
        var record = registerManagedOrders();
        mismatchedReceipt = true;

        assertThatThrownBy(this::compactOrders)
                .isInstanceOf(TableControlException.class)
                .hasMessageContaining("does not match transition");

        assertConfirmedSuccess(record);
        assertThat(lease.released).isTrue();
    }

    @Test
    void cleanupFailureDoesNotReplaceTheOriginalExecutionFailure() {
        var record = registerManagedOrders();
        lease.failRelease = true;
        metadata.onExecute = () -> {
            throw new IllegalStateException("controlled procedure failure");
        };

        assertThatThrownBy(this::compactOrders)
                .isInstanceOfSatisfying(IllegalStateException.class, failure -> {
                    assertThat(failure).hasMessage("controlled procedure failure");
                    assertThat(failure.getSuppressed()).singleElement()
                            .satisfies(cleanup -> assertThat(cleanup).hasMessage("controlled lease release failure"));
                });

        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.FAILED));
    }

    @Test
    void workerBindingRequiresAnExplicitConnectorCandidate() {
        var record = registerManagedOrders();
        var session = StatementTestSessions.connector("test_cat", "default");
        var source = new WorkerCompactionStatement.Source(
                new org.pangrova.connector.api.metadata.table.QualifiedTableName("test_cat", "default", "orders"),
                record, metadata, session, metadata.getTableHandle(session, new SchemaTableName("default", "orders")));
        var control = registry.tableControl();

        // The connector still declares its guarded procedure path, so no Worker run may be admitted for it.
        assertThat(WorkerCompactionStatement.bind(registry, control, source, MaintenanceOperation.COMPACT, "manual"))
                .isEmpty();
        assertThat(metadata.compactionCalls).isZero();

        metadata.optionalWorkerCompaction = true;
        assertThat(metadata.requiresQualifiedWorkerCompaction(session, source.handle())).isFalse();
        var optional = WorkerCompactionStatement.bind(registry, control, source, MaintenanceOperation.COMPACT, "manual");
        assertThat(optional).isPresent();
        assertThat(optional.orElseThrow().table().tableId()).isEqualTo(record.tableId());

        metadata.optionalWorkerCompaction = false;
        metadata.workerOnlyCompaction = true;
        var hosted = WorkerCompactionStatement.bind(registry, control, source, MaintenanceOperation.COMPACT, "manual");
        assertThat(hosted).isPresent();
        assertThat(hosted.orElseThrow().table().tableId()).isEqualTo(record.tableId());
    }

    @Test
    void workerAdmissionPinsTheNewlyObservedRevisionAndStillRejectsFutureChanges() {
        var record = registerManagedOrders();
        var session = StatementTestSessions.connector("test_cat", "default");
        var ref = new org.pangrova.connector.api.metadata.table.QualifiedTableName("test_cat", "default", "orders");
        var source = new WorkerCompactionStatement.Source(ref, record, metadata, session,
                metadata.getTableHandle(session, new SchemaTableName("default", "orders")));
        var next = TableVersionToken.of("ICEBERG", "uuid", "v2");
        metadata.maintenanceSource = new WorkerCompactionSource(identity("orders"), next, true);
        metadata.maintenanceOnlyLookup = true;
        var control = registry.tableControl();
        var selected = WorkerCompactionStatement.bind(registry, control, source,
                MaintenanceOperation.COMPACT, "manual").orElseThrow();
        assertThat(control.findById(record.tableId()).orElseThrow().versionToken()).isEqualTo(version().token());
        var admitted = maintenance.observeWorkerSource(control, source, selected, () -> {});
        assertThat(admitted.table().versionToken()).isEqualTo(next.token());
        assertThat(admitted.table().metadataRevision()).isEqualTo(record.metadataRevision() + 1);
        admitted.requireAuthority().run();
        assertThatThrownBy(selected.requireAuthority()::run).isInstanceOf(AccessDeniedException.class);
        control.observations().observeVersion(admitted.table(), Optional.of(identity("orders")),
                Optional.of(TableVersionToken.of("ICEBERG", "uuid", "v3")), "TEST", java.time.Instant.now());
        assertThatThrownBy(admitted.requireAuthority()::run).isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void workerAndStatusUseMaintenanceIdentityWithoutOrdinarySnapshotSelection() {
        var record = registerManagedOrders();
        var querySession = context();
        var session = StatementTestSessions.connector("test_cat", "default");
        var ref = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                "test_cat", "default", "orders");
        var source = new WorkerCompactionStatement.Source(ref, record, metadata, session,
                metadata.getTableHandle(session, new SchemaTableName("default", "orders")));
        metadata.maintenanceSource = new WorkerCompactionSource(identity("orders"), version(), true);
        metadata.version = () -> { throw new AssertionError("ordinary snapshot route opened"); };
        metadata.maintenanceOnlyLookup = true;

        var bound = WorkerCompactionStatement.bind(registry, registry.tableControl(), source,
                MaintenanceOperation.COMPACT, "manual").orElseThrow();
        assertThat(bound.version()).isEqualTo(version().token());
        assertThat(bound.physical()).isEqualTo(identity("orders"));
        bound.requireAuthority().run();
        assertThat(maintenance.readCompactionStatus(ref, Optional.empty(), querySession)).isEmpty();
        assertThat(metadata.maintenanceIdentityChecks).isEqualTo(2);

        metadata.maintenanceSource = new WorkerCompactionSource(
                new TableIdentity("ICEBERG", "replaced", identity("orders").location(), "schema"), version(), true);
        assertThatThrownBy(() -> bound.requireAuthority().run()).isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void uninstalledDistributedRouteKeepsEstablishedGuardedConnectorCompaction() {
        var record = registerManagedOrders();
        // An optional candidate still has its established guarded path if no Worker route is provisioned.
        metadata.optionalWorkerCompaction = true;
        var candidate = new PagedCompaction(3, ordinal -> 500);
        metadata.compaction = Optional.of(candidate);
        assertThat(compactOrders()).singleElement().satisfies(row ->
                assertThat(row.getString("result")).isEqualTo("compact succeeded"));
        assertThat(metadata.compactionCalls).isZero();
        assertThat(candidate.stages).isZero();
        assertThat(candidate.published).isNull();
        assertConfirmedSuccess(record);
    }

    @Test
    void compactionPublishesEveryDurablePageExactlyOnce() {
        var record = registerManagedOrders();
        var fixture = registerPagedCompaction(66, ordinal -> 500);
        var rows = compactOrders();

        assertThat(fixture.loads).isEqualTo(132);
        assertThat(fixture.stages).isEqualTo(66);
        assertThat(fixture.published).containsExactlyElementsOf(fixture.states.values().stream()
                .map(state -> new CompactionMaintenance.Settlement(
                        state.issued().page(), state.settled().orElseThrow()))
                .toList());
        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.getLong("pages")).isEqualTo(66);
            assertThat(row.getLong("groups")).isEqualTo(66);
            assertThat(row.getLong("input_files")).isEqualTo(132);
            assertThat(row.getLong("input_bytes")).isEqualTo(33_000);
            assertThat(row.getLong("output_files")).isEqualTo(66);
            assertThat(row.getLong("output_bytes")).isEqualTo(16_896);
            assertThat(row.getLong("published_input_files")).isEqualTo(132);
            assertThat(row.getLong("published_output_files")).isEqualTo(66);
        });
        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.SUCCEEDED));
    }

    @Test
    void unrepresentableStagingStatisticsRemainUnknownAfterSubsequentPages() {
        var record = registerManagedOrders();
        var fixture = registerPagedCompaction(130, ordinal -> ordinal < 2 ? Long.MAX_VALUE / 2 + 1 : 500);
        var rows = compactOrders();

        assertThat(fixture.published).hasSize(130);
        assertThat(fixture.stages).isEqualTo(130);
        assertThat(rows).singleElement().satisfies(row -> {
            for (String name : List.of("pages", "groups", "input_files", "input_bytes",
                    "output_files", "output_bytes")) {
                assertThat(row.containsColumn(name)).isTrue();
                assertThat(row.getLong(name)).isNull();
            }
            assertThat(row.getLong("published_input_files")).isEqualTo(260);
            assertThat(row.getLong("published_output_files")).isEqualTo(130);
        });
        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.SUCCEEDED));
    }

    @Test
    void settledEmptyPageReportsMeasuredZeroWork() {
        registerManagedOrders();
        var fixture = registerPagedCompaction(0, ordinal -> 500);
        var rows = compactOrders();

        assertThat(fixture.published).singleElement()
                .satisfies(settlement -> assertThat(settlement.receipts()).isEmpty());
        assertThat(fixture.stages).isZero();
        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.getLong("pages")).isEqualTo(1);
            assertThat(row.getLong("groups")).isZero();
            assertThat(row.getLong("input_bytes")).isZero();
            assertThat(row.getLong("published_input_files")).isZero();
        });
    }

    @Test
    void compactionCannotPublishWithoutEveryDurableSettlement() {
        var record = registerManagedOrders();
        var fixture = registerPagedCompaction(3, ordinal -> 500);
        fixture.unsettledOrdinal = 1;

        assertThatThrownBy(this::compactOrders).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("settlement");
        assertThat(fixture.stages).isEqualTo(2);
        assertThat(fixture.published).isNull();
        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.FAILED));
    }

    @Test
    void publicationRequiresCompleteReplayOfDurableSettlements() {
        var record = registerManagedOrders();
        var fixture = registerPagedCompaction(3, ordinal -> 500);
        fixture.missingReplayOrdinal = 1;

        assertThatThrownBy(this::compactOrders).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("missing during publication replay");
        assertThat(fixture.stages).isEqualTo(3);
        assertThat(fixture.published).isNull();
        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.FAILED));
    }

    private PagedCompaction registerPagedCompaction(int groups, LongUnaryOperator inputBytes) {
        var fixture = new PagedCompaction(groups, inputBytes);
        metadata.compaction = Optional.of(fixture);
        maintenance.setCompactionPageAuthority(fixture);
        return fixture;
    }

    private TableControlRecord registerManagedOrders() {
        return registry.tableControl().registrations().registerCreated(
                "test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version())).orElseThrow();
    }

    private List<TypedRow> compactOrders() {
        return maintenance.execute(MaintenanceOperation.COMPACT,
                Identifier.of("test_cat", "default", "orders"), context());
    }

    private void assertConfirmedSuccess(TableControlRecord record) {
        assertThat(metadata.procedureCalls).containsExactly("compact|default.orders");
        assertThat(policies.listRuns(record.tableId(), 10)).singleElement()
                .satisfies(run -> assertThat(run.state()).isEqualTo(MaintenanceRunState.SUCCEEDED));
    }

    private TableControlStore observationStore(TableControlStore store) {
        return (TableControlStore) Proxy.newProxyInstance(TableControlStore.class.getClassLoader(),
                new Class<?>[]{TableControlStore.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("saveWithObservation") && failObservation) {
                        throw new TableControlException("controlled version observation failure");
                    }
                    return invoke(store, method, arguments);
                });
    }

    private TableControlMaintenanceStore settlementStore(TableControlMaintenanceStore store) {
        return (TableControlMaintenanceStore) Proxy.newProxyInstance(
                TableControlMaintenanceStore.class.getClassLoader(),
                new Class<?>[]{TableControlMaintenanceStore.class}, (proxy, method, arguments) -> {
                    Object result = invoke(store, method, arguments);
                    if (method.getName().equals("applyTerminalTransition")
                            && arguments[0] instanceof MaintenanceRunTransition transition
                            && transition.terminal().state() == MaintenanceRunState.SUCCEEDED) {
                        if (failAfterSettlement) {
                            throw new TableControlException("controlled terminal acknowledgement failure");
                        }
                        if (mismatchedReceipt) {
                            TableMaintenanceRun terminal = transition.terminal();
                            TableMaintenanceRun mismatch = transition.expected().finished(terminal.state(),
                                    terminal.versionAfter(), terminal.details(), terminal.finishedAt().plusSeconds(1));
                            return new MaintenanceRunTransition.Settlement(
                                    MaintenanceRunDisposition.APPLIED, mismatch);
                        }
                    }
                    return result;
                });
    }

    private static Object invoke(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private TableControlRecord adopt(String table) {
        return registry.tableControl().registrations().adopt("test_cat", "default", table, "alice",
                Optional.of(identity(table)), Optional.of(version()));
    }

    private static TableIdentity identity(String table) {
        return new TableIdentity("ICEBERG", "uuid-" + table, "s3://bucket/default." + table, "schema");
    }

    private static TableVersionToken version() {
        return TableVersionToken.of("ICEBERG", "uuid", "v1");
    }

    private static Supplier<Optional<TableVersionToken>> sequence(String first, String second) {
        AtomicInteger calls = new AtomicInteger();
        return () -> Optional.of(TableVersionToken.of("ICEBERG", "uuid",
                calls.getAndIncrement() == 0 ? first : second));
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

    private static final class TestMetadata implements ConnectorMetadata,
            CompactionMaintenanceProvider {

        private final Map<String, ConnectorTableMetadata> tables = new LinkedHashMap<>();
        private final Map<String, String> uuids = new LinkedHashMap<>();
        private final List<String> procedureCalls = new ArrayList<>();
        private Map<String, String> lastProcedureArguments;
        private Optional<SnapshotExpirationArgumentPolicy> expirationPolicy =
                Optional.of(SnapshotExpirationArgumentPolicy.countAndCutoff());
        private Runnable onExecute = () -> { };
        private Runnable beforeRetentionCommit = () -> { };
        private Optional<CompactionMaintenance> compaction = Optional.empty();
        private int compactionCalls;
        private boolean workerOnlyCompaction;
        private boolean optionalWorkerCompaction;
        private WorkerCompactionSource maintenanceSource;
        private int maintenanceIdentityChecks;
        private boolean maintenanceOnlyLookup;

        @Override
        public ConnectorTableHandle getCompactionTableHandle(ConnectorSession session, SchemaTableName table,
                String format, String id, String location) {
            if (!maintenanceOnlyLookup) return getTableHandle(session, table);
            assertThat(format).isEqualTo("ICEBERG");
            assertThat(id).isEqualTo(identity(table.table()).formatTableUuid());
            assertThat(location).isEqualTo(identity(table.table()).location());
            return new Handle(key(table));
        }
        private Supplier<Optional<TableVersionToken>> version =
                () -> Optional.of(TableVersionToken.of("ICEBERG", "uuid", "v1"));

        void create(String schema, String table, String uuid) {
            SchemaTableName name = new SchemaTableName(schema, table);
            tables.put(key(name), new ConnectorTableMetadata(name, List.of("id"), List.of(), Map.of()));
            uuids.put(key(name), uuid);
        }

        private static String key(SchemaTableName name) {
            return name.schema() + "." + name.table();
        }

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
            if (maintenanceOnlyLookup) throw new AssertionError("ordinary table lookup opened");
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
            return TableStatistics.UNKNOWN;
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
                    "ICEBERG", uuids.get(key), "s3://bucket/" + key, "schema"));
        }

        @Override
        public Optional<TableVersionToken> observeVersion(ConnectorSession session,
                ConnectorTableHandle handle) {
            return version.get();
        }

        @Override
        public TableCapabilities getTableCapabilities(ConnectorSession session, ConnectorTableHandle handle) {
            return new TableCapabilities(false, false, false, false, false, false, Set.of(),
                    Set.of("COMPACT", "OPTIMIZE", "VACUUM", "REMOVE_ORPHAN_FILES", "EXPIRE_SNAPSHOTS",
                            "REWRITE_MANIFESTS"), WriterFenceKind.NONE);
        }

        @Override
        public Optional<SnapshotExpirationArgumentPolicy> snapshotExpirationArgumentPolicy(
                ConnectorSession session, ConnectorTableHandle table) {
            return expirationPolicy;
        }

        @Override
        public boolean requiresQualifiedWorkerCompaction(ConnectorSession session, ConnectorTableHandle table) {
            return workerOnlyCompaction;
        }

        @Override
        public boolean supportsQualifiedWorkerCompaction(ConnectorSession session, ConnectorTableHandle table) {
            return optionalWorkerCompaction || ConnectorMetadata.super.supportsQualifiedWorkerCompaction(session, table);
        }

        @Override
        public Optional<WorkerCompactionSource> selectWorkerCompactionSource(
                ConnectorSession session, ConnectorTableHandle table) {
            return maintenanceSource == null ? ConnectorMetadata.super.selectWorkerCompactionSource(session, table)
                    : Optional.of(maintenanceSource);
        }

        @Override
        public Optional<TableIdentity> compactionTargetIdentity(ConnectorSession session, ConnectorTableHandle table) {
            if (maintenanceSource == null) return ConnectorMetadata.super.compactionTargetIdentity(session, table);
            maintenanceIdentityChecks++;
            return Optional.of(maintenanceSource.identity());
        }

        @Override
        public Optional<CompactionMaintenance> compactionMaintenance(ConnectorSession session,
                ConnectorTableHandle table, ConnectorMaintenanceRun run) {
            compactionCalls++;
            return compaction;
        }

        @Override
        public List<TypedRow> executeRetention(ConnectorSession session, String procedure,
                Map<String, String> arguments, ConnectorMaintenanceRun run, Runnable requireAuthority) {
            beforeRetentionCommit.run();
            return ConnectorMetadata.super.executeRetention(session, procedure, arguments, run, requireAuthority);
        }

        @Override
        public List<TypedRow> executeProcedure(ConnectorSession session, String procedureName,
                Map<String, String> arguments) {
            lastProcedureArguments = Map.copyOf(arguments);
            onExecute.run();
            procedureCalls.add(procedureName + "|" + arguments.get("arg0")
                    + (arguments.containsKey("arg1") ? "|" + arguments.get("arg1") : ""));
            return List.of(TypedRow.builder()
                    .putString("result", procedureName + " succeeded")
                    .putString("table", arguments.get("arg0"))
                    .build());
        }
    }

    // Exercises the real control-plane aggregation against a deterministic in-process authority.
    // It does not qualify provider commit semantics or physical Worker drainage.
    private static final class PagedCompaction implements CompactionMaintenance, CompactionPageAuthority {
        private final Map<CompactionPlanPage.Cursor, State> states = new LinkedHashMap<>();
        private final int groups;
        private final LongUnaryOperator inputBytes;
        private int loads;
        private int stages;
        private long unsettledOrdinal = -1;
        private long missingReplayOrdinal = -1;
        private List<Settlement> published;

        private PagedCompaction(int groups, LongUnaryOperator inputBytes) {
            this.groups = groups;
            this.inputBytes = inputBytes;
        }

        @Override
        public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity admittedTable,
                CompactionPlan.Budget budget, Runnable requireAuthority) {
            requireAuthority.run();
            return new CompactionPlan(run, admittedTable,
                    new TableVersionToken(admittedTable.format(), run.versionBefore()),
                    Sha256Digests.sha256Hex("plan"), budget);
        }

        @Override
        public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
            requireAuthority.run();
            if (groups == 0) {
                return new CompactionPlanPage(cursor, List.of(), Optional.empty());
            }
            long ordinal = cursor.ordinal();
            var scope = new CompactionPlan.Scope(Sha256Digests.sha256Hex("layout"),
                    Sha256Digests.sha256Hex("partition"), OptionalInt.empty());
            var group = new CompactionPlan.Group(ordinal, scope, Sha256Digests.sha256Hex("input-" + ordinal),
                    "input-" + ordinal, 2, inputBytes.applyAsLong(ordinal), 64);
            var next = ordinal + 1 < groups
                    ? Optional.of(new CompactionPlanPage.Cursor(cursor.plan(), ordinal + 1,
                            Optional.of("next-" + (ordinal + 1))))
                    : Optional.<CompactionPlanPage.Cursor>empty();
            return new CompactionPlanPage(cursor, List.of(group), next);
        }

        @Override
        public Optional<State> load(CompactionPlanPage.Cursor cursor) {
            loads++;
            if (loads > groups && cursor.ordinal() == missingReplayOrdinal) {
                return Optional.empty();
            }
            return Optional.ofNullable(states.get(cursor));
        }

        @Override
        public State issue(CompactionPlanPage page) {
            var attempts = page.groups().stream().map(group ->
                    new CompactionStage.Attempt(page.cursor().plan(), group, new UUID(0, group.ordinal())))
                    .toList();
            var state = new State(new Issued(page, attempts), Optional.empty());
            states.put(page.cursor(), state);
            return state;
        }

        @Override
        public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            requireActive.run();
            stages++;
            long ordinal = attempt.group().ordinal();
            return new CompactionStage.Receipt(attempt.identity(), Sha256Digests.sha256Hex("output-" + ordinal),
                    "receipt-" + ordinal, 1, 256);
        }

        @Override
        public State settleAfterDrains(Issued issued, List<CompactionStage.Receipt> receipts) {
            var cursor = issued.page().cursor();
            if (cursor.ordinal() == unsettledOrdinal) {
                return states.get(cursor);
            }
            var settled = new State(issued, Optional.of(receipts));
            states.put(cursor, settled);
            return settled;
        }

        @Override
        public Publication publish(CompactionPlan plan, SettlementSource settlements, Runnable requireAuthority) {
            requireAuthority.run();
            var verified = new ArrayList<Settlement>();
            settlements.visit(verified::add);
            requireAuthority.run();
            published = List.copyOf(verified);
            long inputs = published.stream().flatMap(settlement -> settlement.page().groups().stream())
                    .mapToLong(CompactionPlan.Group::inputFiles).sum();
            long outputs = published.stream().flatMap(settlement -> settlement.receipts().stream())
                    .mapToLong(CompactionStage.Receipt::outputFiles).sum();
            return new Publication(inputs, outputs, false);
        }
    }

    private record Handle(String key) implements ConnectorTableHandle { }

    private static final class RecordingAuditWriter implements AuditEventWriter {
        private final List<AuditEvent> events =
                new java.util.concurrent.CopyOnWriteArrayList<>();

        @Override
        public void write(AuditEvent event) {
            events.add(event);
        }
    }

    private static final class TestLease implements DistributedLease {
        private final Map<String, LeaseEntry> active = new java.util.concurrent.ConcurrentHashMap<>();
        private final AtomicInteger renewals = new AtomicInteger();
        private volatile boolean renewalAllowed = true;
        private boolean busy;
        private boolean released;
        private boolean failRelease;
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
        public boolean tryRenew(String leaseKey, String holderId, long leaseEpoch, Duration duration) {
            renewals.incrementAndGet();
            LeaseEntry entry = active.get(leaseKey);
            return renewalAllowed && entry != null && entry.holderId().equals(holderId)
                    && entry.epoch() == leaseEpoch;
        }

        @Override
        public boolean release(String leaseKey, String holderId, long leaseEpoch) {
            if (failRelease) {
                throw new IllegalStateException("controlled lease release failure");
            }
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
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String n) { return Optional.ofNullable(descriptors.get(n)); }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) { return descriptors.entrySet().removeIf(entry -> entry.getValue().identity().equals(expected)); }
        @Override public java.util.List<CatalogDescriptor> listAllCatalogDescriptors() { return java.util.List.of(); }

    }
}
