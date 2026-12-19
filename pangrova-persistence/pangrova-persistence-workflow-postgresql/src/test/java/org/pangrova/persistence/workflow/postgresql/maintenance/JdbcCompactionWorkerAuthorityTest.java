package org.pangrova.persistence.workflow.postgresql.maintenance;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("integration")
class JdbcCompactionWorkerAuthorityTest extends ContainerTestBase {
    // Existing registry-only fixture; no Native or COMPACT capability advertisement.
    private static final String REGISTRY_ONLY_INVENTORY =
            "CjIIAhogRdVbleB2e7KyN0ENsyhXMAxZ2xaezSU0lUC4Od3Gd8giDGFpLW5hdGl2ZS1y"
                    + "MigBMhZtZXRhZGF0YS1yZWdpc3RyeS10ZXN0";

    private DataSource dataSource;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = MigratedPostgres.create();
    }

    @ParameterizedTest
    @EnumSource(value = MaintenanceOperation.class, names = {"COMPACT", "OPTIMIZE"})
    void originalTaskJournalAndSeparateJoinedDrainSurviveAuthorityReopen(MaintenanceOperation operation)
            throws Exception {
        verifyOriginalWorkerPage(dataSource, operation);
    }

    static void verifyOriginalWorkerPage(DataSource dataSource, MaintenanceOperation operation) throws Exception {
        var source = new TableVersionToken("fixture", "1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
        var anchor = new JdbcExecutionAnchorStore(dataSource).tryAcquire(run.runId().toString(),
                "leader", "coordinator-incarnation", Duration.ofMinutes(5)).orElseThrow();
        try (var connection = dataSource.getConnection(); var lease = connection.prepareStatement("""
                INSERT INTO distributed_lease(lease_key,holder_id,epoch,acquired_at,expires_at,version)
                VALUES(?,'leader',1,clock_timestamp(),clock_timestamp()+interval '5 minutes',1)
                """)) {
            lease.setString(1, "table-maintenance:" + run.tableId());
            lease.executeUpdate();
        }
        new JdbcTableControlMaintenanceStore(dataSource).createRun(new TableMaintenanceRun(run.runId(), run.tableId(),
                operation, "MANUAL", MaintenanceRunState.RUNNING, source.token(), "",
                Map.of("compaction_execution", "WORKER", "maintenance_tenant", "tenant",
                        "lease_holder", run.holder(), "lease_epoch", Long.toString(run.epoch()),
                        "compaction_owner_id", anchor.ownerId(), "compaction_owner_incarnation", anchor.ownerIncarnation(),
                        "compaction_execution_fence", Long.toString(anchor.fencingToken()),
                        "compaction_deadline_ms", Long.toString(anchor.expiresAt().toEpochMilli())),
                "leader", Instant.now(), null));
        var plan = new CompactionPlan(run, new TableIdentity("fixture", "physical-id", "/tmp/fixture", "schema"),
                source, "a".repeat(64), new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var group = new CompactionPlan.Group(0,
                new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), OptionalInt.of(0)),
                "d".repeat(64), "input-inventory", 1, 10, 4096);
        var next = new CompactionPlanPage.Cursor(plan, 1, Optional.of("next-input-inventory"));
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan), List.of(group), Optional.of(next));
        var pages = new JdbcCompactionPageAuthority(dataSource);
        var issued = pages.issue(page).issued();
        assertTrue(unstartedEvidence(dataSource, run.runId()));
        var work = new CompactionStageCodec.Work(CatalogExecutionBinding.newBuilder()
                .setCatalogName("catalog").setConnectorProvider("fixture")
                .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build(),
                "schema", "table", 0, issued.attempts().get(0));
        var worker = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(UUID.randomUUID().toString())
                .setIncarnationId(UUID.randomUUID().toString()).build();
        String workerId = UUID.randomUUID().toString();
        registerWorker(dataSource, workerId, worker);
        var request = request(work, worker, anchor.fencingToken());
        var seal = CanonicalTaskAdmissionSeals.create(request);
        String attemptSha = Sha256Digests.sha256Hex(seal.getAttempt().toByteArray());
        var event = new TaskStateEvent(new JournalEventContext(work.attempt().attemptId(), System.currentTimeMillis(), "leader"),
                run.runId().toString(), request.getAttempt().getTaskId(), workerId, "SCHEDULED", 0, 0,
                new TaskIssuance("worker", 8081, "coordinator-incarnation", anchor.fencingToken(),
                        seal.toByteArray(), null, null, new TaskIssuance.DrainIdentity(attemptSha, false)));
        var authority = new JdbcCompactionWorkerAuthority(dataSource);
        var stageReceipt = new CompactionStage.Receipt(work.attempt().identity(), "e".repeat(64),
                "staged-receipt", 1, 10);

        try (var journal = new JdbcQueryStateJournal(dataSource,
                new StateJournalConfig("JDBC", null, 50, 20, 24, 50_000))) {
            // A journal-only attempt is rejected at commit; the actual workflow transaction retains both facts.
            assertThrows(org.pangrova.persistence.query.api.exception.JournalWriteException.class,
                    () -> journal.appendTaskIssuancesSync(List.of(event)));
            assertTrue(authority.original(run.runId(), 0, 0, work.attempt().attemptId()).isEmpty());
            // Failure after insertion but before association must roll back the entire transaction.
            var unmatchedEndpoint = new TaskStateEvent(event.context(), event.queryId(), event.taskId(),
                    event.workerId(), event.state(), event.stageId(), event.reportSequence(),
                    new TaskIssuance("unregistered-endpoint", 8081, "coordinator-incarnation",
                            anchor.fencingToken(), seal.toByteArray(), null, null,
                            new TaskIssuance.DrainIdentity(attemptSha, false)));
            assertThrows(TableControlException.class, () -> authority.enroll(unmatchedEndpoint, request.toByteArray()));
            assertTrue(authority.original(run.runId(), 0, 0, work.attempt().attemptId()).isEmpty());
            assertTrue(authority.enroll(event, request.toByteArray()));
            assertFalse(unstartedEvidence(dataSource, run.runId()));
            var original = authority.original(run.runId(), 0, 0, work.attempt().attemptId()).orElseThrow();
            assertTrue(original.rowId() > 0);
            assertEquals(event, original.issuance().orElseThrow());
            assertTrue(original.bound());
            var originalRequest = authority.originalRequest(run.runId(), 0, 0, work.attempt().attemptId());
            assertEquals(request, TaskRequest.parseFrom(originalRequest.orElseThrow().bytes()));
            assertEquals(originalRequest, new JdbcCompactionWorkerAuthority(dataSource)
                    .originalRequest(run.runId(), 0, 0, work.attempt().attemptId()));
            assertFalse(new JdbcCompactionWorkerAuthority(dataSource).enroll(event, request.toByteArray()));
            var enrolled = authority.original(run.runId(), 0, 0, work.attempt().attemptId()).orElseThrow();
            assertTrue(enrolled.bound());
            assertFalse(enrolled.drained());
            assertPageObservation(dataSource, run, new WorkerCompactionStatus.Page(0, 1, 1, 0, 0, false));
            assertThrows(TableControlException.class, () -> pages.settleAfterDrains(issued, List.of(stageReceipt)));
            assertTrue(pages.load(page.cursor()).orElseThrow().settled().isEmpty());

            // Retain the full original stage-only result in the sole durable task journal.
            var stageReport = CompactionStageCodec.stageReport(request, stageReceipt);
            assertEquals(ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED, stageReport.getExecutionDrainState());
            var output = new TaskStateEvent.CompactionOutput(event.context().eventId(),
                    stageReceipt.outputInventorySha256(), stageReceipt.receiptReference(),
                    stageReceipt.outputFiles(), stageReceipt.outputBytes(), stageReport.toByteArray());
            var terminal = new TaskStateEvent(
                    new JournalEventContext(UUID.randomUUID(), System.currentTimeMillis(), "leader"),
                    run.runId().toString(), request.getAttempt().getTaskId(), workerId, "FINISHED", 0, 1,
                    null, new TaskStateEvent.ReportAuthority("coordinator-incarnation", anchor.fencingToken(), output));
            journal.appendTaskEventSync(terminal);
            journal.appendTaskEventSync(terminal);
            var retained = new JdbcCompactionWorkerAuthority(dataSource)
                    .stageEvidence(run.runId(), 0, 0, work.attempt().attemptId()).orElseThrow();
            assertEquals(output, retained.output());
            assertEquals(request, TaskRequest.parseFrom(retained.canonicalRequest()));
            assertEquals(stageReceipt, CompactionStageCodec.requireStageReport(request,
                    TaskReport.parseFrom(retained.output().canonicalReport())));
            assertFalse(authority.original(run.runId(), 0, 0, work.attempt().attemptId()).orElseThrow().drained());

            // Normal positive drain fixture. This tests the persistence boundary,
            // not network Worker admission or the provider's physical rewrite.
            var report = TaskReport.newBuilder().setAttempt(seal.getAttempt())
                    .setState(TaskState.TASK_STATE_FINISHED)
                    .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                    .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
            var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report).toByteArray();
            CanonicalExecutionDrainReports.decode(compact, seal.getAttempt());
            journal.retainJoinedTaskDrain(run.runId().toString(), request.getAttempt().getTaskId(),
                    "coordinator-incarnation", anchor.fencingToken(), attemptSha, compact);
            assertFalse(new JdbcCompactionWorkerAuthority(dataSource).enroll(event, request.toByteArray()));
            assertTrue(authority.original(run.runId(), 0, 0, work.attempt().attemptId()).orElseThrow().drained());
            assertPageObservation(dataSource, run, new WorkerCompactionStatus.Page(0, 1, 1, 1, 0, false));
            var settled = new JdbcCompactionPageAuthority(dataSource).settleAfterDrains(issued, List.of(stageReceipt));
            assertEquals(Optional.of(List.of(stageReceipt)), settled.settled());
            assertEquals(settled, pages.load(page.cursor()).orElseThrow());
            assertEquals(settled, new JdbcCompactionPageAuthority(dataSource).load(page.cursor()).orElseThrow());
            assertPageObservation(dataSource, run, new WorkerCompactionStatus.Page(0, 1, 1, 1, 1, true));
            journal.appendTaskEventSync(terminal);
            assertEquals(retained, authority.stageEvidence(run.runId(), 0, 0, work.attempt().attemptId())
                    .orElseThrow());
        }
        verifyContinuation(dataSource, run, page, work, worker, workerId, anchor.fencingToken(), stageReceipt);
    }

    private static void verifyContinuation(DataSource dataSource, ConnectorMaintenanceRun run,
            CompactionPlanPage firstPage, CompactionStageCodec.Work firstWork, WorkerExecutionIdentity worker,
            String workerId, long token, CompactionStage.Receipt firstReceipt) throws Exception {
        // Simulate a normal Coordinator restart between fully drained pages.
        // The exact successor cursor comes only from the reopened durable page.
        var pages = new JdbcCompactionPageAuthority(dataSource);
        var first = pages.load(firstPage.cursor()).orElseThrow();
        assertEquals(Optional.of(List.of(firstReceipt)), first.settled());
        var cursor = first.issued().page().next().orElseThrow();
        var group = new CompactionPlan.Group(cursor.ordinal(), firstWork.attempt().group().scope(),
                Sha256Digests.sha256Hex("second-inventory"), "second-inventory", 1, 12, 4096);
        var page = new CompactionPlanPage(cursor, List.of(group), Optional.empty());
        var issued = pages.issue(page).issued();
        assertEquals(issued, new JdbcCompactionPageAuthority(dataSource).issue(page).issued());
        var attempt = issued.attempts().get(0);
        assertFalse(firstWork.attempt().attemptId().equals(attempt.attemptId()));
        var work = new CompactionStageCodec.Work(firstWork.catalog(), firstWork.schemaName(),
                firstWork.tableName(), cursor.ordinal(), attempt);
        var request = request(work, worker, token);
        var seal = CanonicalTaskAdmissionSeals.create(request);
        String digest = Sha256Digests.sha256Hex(seal.getAttempt().toByteArray());
        var event = new TaskStateEvent(new JournalEventContext(attempt.attemptId(), System.currentTimeMillis(), "leader"),
                run.runId().toString(), request.getAttempt().getTaskId(), workerId, "SCHEDULED", 0, 0,
                new TaskIssuance("worker", 8081, "coordinator-incarnation", token, seal.toByteArray(),
                        null, null, new TaskIssuance.DrainIdentity(digest, false)));
        var authority = new JdbcCompactionWorkerAuthority(dataSource);
        assertTrue(authority.enroll(event, request.toByteArray()));
        assertPageObservation(dataSource, run, new WorkerCompactionStatus.Page(1, 1, 1, 0, 0, false));
        var receipt = new CompactionStage.Receipt(attempt.identity(), Sha256Digests.sha256Hex("second-output"),
                "second-receipt", 1, 12);
        try (var journal = new JdbcQueryStateJournal(dataSource,
                new StateJournalConfig("JDBC", null, 50, 20, 24, 50_000))) {
            var stageReport = CompactionStageCodec.stageReport(request, receipt);
            var output = new TaskStateEvent.CompactionOutput(event.context().eventId(),
                    receipt.outputInventorySha256(), receipt.receiptReference(),
                    receipt.outputFiles(), receipt.outputBytes(), stageReport.toByteArray());
            var terminal = new TaskStateEvent(
                    new JournalEventContext(UUID.randomUUID(), System.currentTimeMillis(), "leader"),
                    run.runId().toString(), request.getAttempt().getTaskId(), workerId, "FINISHED", 0, 1,
                    null, new TaskStateEvent.ReportAuthority("coordinator-incarnation", token, output));
            journal.appendTaskEventSync(terminal);
            var reopened = new JdbcCompactionWorkerAuthority(dataSource);
            var retained = reopened.stageEvidence(run.runId(), cursor.ordinal(), group.ordinal(),
                    attempt.attemptId()).orElseThrow();
            assertEquals(output, retained.output());
            assertEquals(receipt, CompactionStageCodec.requireStageReport(request,
                    TaskReport.parseFrom(retained.output().canonicalReport())));
            var report = TaskReport.newBuilder().setAttempt(seal.getAttempt())
                    .setState(TaskState.TASK_STATE_FINISHED)
                    .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                    .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
            var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report).toByteArray();
            CanonicalExecutionDrainReports.decode(compact, seal.getAttempt());
            journal.retainJoinedTaskDrain(run.runId().toString(), request.getAttempt().getTaskId(),
                    "coordinator-incarnation", token, digest, compact);
            assertTrue(reopened.original(run.runId(), cursor.ordinal(), group.ordinal(),
                    attempt.attemptId()).orElseThrow().drained());
        }
        var recovered = new JdbcCompactionPageAuthority(dataSource);
        var second = recovered.settleAfterDrains(issued, List.of(receipt));
        assertEquals(Optional.of(List.of(receipt)), second.settled());
        assertTrue(second.issued().page().next().isEmpty());
        assertEquals(first, recovered.load(firstPage.cursor()).orElseThrow());
        assertEquals(second, recovered.load(cursor).orElseThrow());
        assertEquals(second, recovered.issue(page));
        assertPageObservation(dataSource, run, new WorkerCompactionStatus.Page(1, 1, 1, 1, 1, true));
    }

    private static boolean unstartedEvidence(DataSource dataSource, UUID runId) throws Exception {
        try (var connection = dataSource.getConnection();
                var query = connection.prepareStatement("SELECT unstarted_worker_compaction_evidence(?)")) {
            query.setObject(1, runId);
            try (var rows = query.executeQuery()) {
                assertTrue(rows.next());
                return rows.getBoolean(1);
            }
        }
    }

    private static void assertPageObservation(DataSource dataSource, ConnectorMaintenanceRun run,
            WorkerCompactionStatus.Page expected) {
        var status = new JdbcTableControlMaintenanceStore(dataSource)
                .findWorkerCompactionStatus(run.tableId(), "tenant", Optional.of(run.runId())).orElseThrow();
        // This existing protocol/journal fixture verifies only observation of durable evidence.
        assertEquals(MaintenanceRunState.RUNNING, status.run().state());
        assertEquals(Optional.of(expected), status.observation().orElseThrow().latestPage());
    }

    private static void registerWorker(DataSource dataSource, String workerId, WorkerExecutionIdentity worker) throws Exception {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO worker_registry(worker_id,host,http_port,transport_port,last_heartbeat_ms,registered_at_ms,
                    admission_domain_id,incarnation_id,capability_inventory_proto) VALUES (?,'worker',8081,8082,?,?,?,?,?)
                """)) {
            statement.setString(1, workerId);
            statement.setLong(2, System.currentTimeMillis());
            statement.setLong(3, System.currentTimeMillis());
            statement.setString(4, worker.getAdmissionDomainId());
            statement.setString(5, worker.getIncarnationId());
            statement.setString(6, REGISTRY_ONLY_INVENTORY);
            statement.executeUpdate();
        }
    }

    private static TaskRequest request(CompactionStageCodec.Work work, WorkerExecutionIdentity worker, long token) {
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(work.attempt().plan().run().runId().toString())
                .setTaskId(CompactionWorkerTaskAuthority.taskId(work.attempt().attemptId()))
                .setPlanEpoch(1).setFencingToken(token).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("leader")
                        .setOwnerIncarnation("coordinator-incarnation").setFencingToken(token))
                .setWorkerExecutionIdentity(worker);
        return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setAttempt(attempt)
                .setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setJvmHeapBytes(4096).setObjectStoreReadBytes(4096).setObjectStoreWriteBytes(4096))
                .setDeadlineEpochMs(Instant.now().plusSeconds(600).toEpochMilli())
                .setCompactionStage(CompactionStageCodec.encode(work)).build();
    }
}
