package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldOutcome;
import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.coordinator.query.execution.MaterializationSchedulerOracle;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.context.TaskDispatchAuthority;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Base;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Scope;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal.DrainReceipt;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcCoordinatorWorkRecovery;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.shuffle.JdbcShuffleCleanupIntentStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Actual SDK/PG scheduler, original task issuance, compact joined callback and
 * exact retirement transactions. Worker reports are bounded ordinary protocol
 * fixtures; they do not assert real Native execution or a successful output.
 */
final class MaterializationRetainedExecutionDrainFixture implements AutoCloseable {
    private static final StateJournalConfig CONFIG = new StateJournalConfig("JDBC", null, 10, 16, 24, 1024);
    private final DataSource db;
    private final MaterializationRuntimeQualification mode;
    private final Path processDirectory;
    private final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
    private final org.pangrova.coordinator.worker.WorkerInfo worker;
    private final List<SubmitTaskRequest> issued = new ArrayList<>();
    private final HashMap<String, byte[]> positive = new HashMap<>();
    private ProcessIncarnationStore process;
    private JdbcQueryStateJournal states;
    private ExecutionAnchor original;
    private Scope scope;
    private org.pangrova.query.api.error.QueryFailure allocationFailure;

    static MaterializationRetainedExecutionDrainFixture open(DataSource db, MaterializationRuntimeQualification mode)
            throws java.io.IOException {
        return mode.drainRuntime() ? new MaterializationRetainedExecutionDrainFixture(db, mode) : null;
    }

    private MaterializationRetainedExecutionDrainFixture(DataSource db, MaterializationRuntimeQualification mode)
            throws java.io.IOException {
        this.db = db;
        this.mode = mode;
        worker = mode.zeroTasks() || mode.journalOnly() ? null
                : TestWorkerInfoBuilder.active("drain-worker", "localhost", 8001, 8002);
        processDirectory = Files.createTempDirectory("materialization-coordinator-proof-");
        process = ProcessIncarnationStore.open(processDirectory);
        states = new JdbcQueryStateJournal(db, CONFIG, process.identity());
    }

    String incarnation() { return process.identity().incarnationId(); }

    void acquire(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            AffectedKeyInsertReadFenceIntegrationTest.Reserved next, Generation published,
            IcebergMaterializationSourceProvider provider, PinnedSource target, PinnedSource before, PinnedSource base) {
        initialize(next, java.util.Optional.of(new Base(published.id(), published.producingAttempt())),
                target.tenant());
        var store = new JdbcMaterializationRetainedReadHolds(db);
        var edge = new CoordinatorRetainedReadHolds(fixture.registry(), store);
        var reservation = new MaterializationRetainedReadHolds(scope, List.of(
                edge.capture(scope, RetainedReadRole.TARGET, target.source(), target.snapshot(), provider.resolveExactSnapshot(target)),
                edge.capture(scope, RetainedReadRole.BEFORE, before.source(), before.snapshot(), provider.resolveExactSnapshot(before)),
                edge.capture(scope, RetainedReadRole.BASE_PHYSICAL, base.source(), base.snapshot(), provider.resolveExactSnapshot(base))));
        assertThat(edge.reserve(reservation)).isEqualTo(RetainedReadHoldOutcome.RESERVED);
        for (var role : RetainedReadRole.values()) assertThat(edge.acquire(scope, role).matches(scope, reservation.selection(role))).isTrue();
        openIssuance();
    }

    PinnedSource acquireFull(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            AffectedKeyInsertReadFenceIntegrationTest.Reserved full, IcebergMaterializationSourceProvider provider,
            SourceRef source, SourceSnapshotRef observed, ConnectorReadSelection selected) {
        initialize(full, java.util.Optional.empty(), full.attempt().object().tenant().value());
        var store = new JdbcMaterializationRetainedReadHolds(db);
        var edge = new CoordinatorRetainedReadHolds(fixture.registry(), store);
        var selection = edge.capture(scope, RetainedReadRole.TARGET, source, observed, selected);
        var reservation = new MaterializationRetainedReadHolds(scope, List.of(selection));
        assertThat(edge.reserve(reservation)).isEqualTo(RetainedReadHoldOutcome.RESERVED);
        assertThat(store.find(scope.attempt()).orElseThrow().states())
                .containsExactlyEntriesOf(java.util.Map.of(RetainedReadRole.TARGET, RetainedReadHoldState.RESERVED));
        if (mode == MaterializationRuntimeQualification.ALLOCATION_UNKNOWN) {
            // Lose the actual provider receipt before durable HELD confirmation.
            assertThat(store.begin(scope, RetainedReadRole.TARGET)).isEqualTo(RetainedReadHoldState.ACQUIRING);
            var prior = provider.pin(source, scope.tenant(), observed, scope.pinOwner(RetainedReadRole.TARGET));
            openIssuance();
            return prior;
        }
        var receipt = edge.acquire(scope, RetainedReadRole.TARGET);
        assertThat(receipt.matches(scope, selection)).isTrue();
        assertThat(edge.acquire(scope, RetainedReadRole.TARGET)).isEqualTo(receipt);
        openIssuance();
        return receipt.pin();
    }

    java.util.Map<RetainedReadRole, PinnedSource> acquireInterval(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            AffectedKeyInsertReadFenceIntegrationTest.Reserved next, Generation published) {
        initialize(next, java.util.Optional.of(new Base(published.id(), published.producingAttempt())),
                next.attempt().object().tenant().value());
        var store = new JdbcMaterializationRetainedReadHolds(db);
        var edge = new CoordinatorRetainedReadHolds(fixture.registry(), store);
        var authority = new CoordinatorSourceSnapshotPinner.OriginalRetentionAuthority(edge, query -> next.anchor());
        var pinner = new CoordinatorSourceSnapshotPinner(fixture.registry(), java.util.Optional.of(authority),
                java.util.Optional.of((attempt, base) -> RetainedIncrementalReadFixture.originalBase(fixture, base)));
        assertThat(pinner.selectRetention(next.attempt())).isEqualTo(
                org.pangrova.materialization.api.enums.SourceRetentionMode.ORIGINAL_INTERVAL_ROLES);
        var now = java.time.Instant.now();
        var reader = new org.pangrova.materialization.api.domain.ReaderPin(published.id(),
                org.pangrova.materialization.api.domain.ReaderId.refreshAttempt(next.attempt().id()),
                "materialization-attempt:" + next.attempt().id().value(), now.plusSeconds(900), now);
        var acquired = pinner.acquireOriginalInterval(next.attempt(), published, reader);
        var replay = pinner.acquireOriginalInterval(next.attempt(), published, reader);
        assertThat(replay).isEqualTo(acquired);
        var result = new java.util.EnumMap<RetainedReadRole, PinnedSource>(RetainedReadRole.class);
        for (var role : scope.roles()) {
            result.put(role, acquired.reservation().selection(role).expectedPin(scope));
        }
        openIssuance();
        return java.util.Map.copyOf(result);
    }

    private void initialize(AffectedKeyInsertReadFenceIntegrationTest.Reserved next,
            java.util.Optional<Base> base, String tenant) {
        original = next.anchor();
        assertThat(states.reserveCoordinatorStatement(original)).isTrue();
        states.appendFencedAdmissionSync(queryEvent(original, "QUEUED", null), original);
        scope = new Scope(next.attempt().id(), new Owner(original.executionId(), original.ownerId(),
                original.ownerIncarnation(), original.fencingToken()), next.attempt().fence().controlEpoch(), next.attempt().refreshKind(), base, tenant);
    }

    private void openIssuance() {
        tracker.openQueryIssuance(original.executionId());
        tracker.addExecutionDrainListener(actual -> {
            var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(actual);
            var attempt = compact.getAttempt();
            var owner = attempt.getExecutionOwner();
            states.retainJoinedTaskDrain(attempt.getQueryOrJobId(), attempt.getTaskId(), owner.getOwnerIncarnation(),
                    owner.getFencingToken(), Sha256Digests.sha256Hex(attempt.toByteArray()), compact.toByteArray());
        });
    }

    void issue(MaterializationSchedulerOracle.Prepared prepared) {
        assertThat(prepared.scope().attemptId()).isEqualTo(scope.attempt().value());
        assertThat(count("SELECT count(*) FROM materialization.retained_execution_enrollments WHERE attempt_id=?"))
                .isEqualTo(1);
        if (mode.zeroTasks()) return;
        if (mode.journalOnly()) {
            issueJournalFixture(prepared);
            return;
        }
        TaskDispatcher transport = (request, target) -> {
            throw new AssertionError("This fixture does not send Worker HTTP");
        };
        List<TaskStateEvent> facts = new ArrayList<>();
        for (var request : prepared.requests()) {
            var bound = TaskDispatchAuthority.bind(transport.bindWorkerIdentity(request, worker), null, null);
            tracker.prepareTaskDispatch(bound, worker);
            facts.add(tracker.issuanceFact(bound, worker));
            issued.add(bound);
        }
        states.appendTaskIssuancesSync(List.copyOf(facts));
        states.appendTaskIssuancesSync(List.copyOf(facts)); // exact retry, no new membership
        for (var request : issued) tracker.enterTaskDispatch(request);
        assertThat(count("SELECT count(*) FROM materialization.retained_execution_tasks WHERE attempt_id=?"))
                .isEqualTo(issued.size());
    }

    /** Uses the real journal wire independently of Worker catalogue admission and HTTP scheduling. */
    private void issueJournalFixture(MaterializationSchedulerOracle.Prepared prepared) {
        var workerIdentity = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var facts = new ArrayList<TaskStateEvent>();
        for (var request : prepared.requests()) {
            var canonical = request.taskRequest();
            var bound = TaskDispatchAuthority.bind(request.withBoundTask(canonical.toBuilder().setAttempt(
                    canonical.getAttempt().toBuilder().setWorkerExecutionIdentity(workerIdentity.toProto())).build()), null, null);
            var seal = CanonicalTaskAdmissionSeals.create(bound.taskRequest());
            var attempt = seal.getAttempt();
            var identity = new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(attempt.toByteArray()), false);
            var issuance = new TaskIssuance("localhost", 8001, original.ownerIncarnation(), original.fencingToken(),
                    seal.toByteArray(), null, null, identity);
            facts.add(new TaskStateEvent(JournalEventContext.create(System.currentTimeMillis(), original.ownerId()),
                    original.executionId(), attempt.getTaskId(), "drain-journal-worker", "SCHEDULED",
                    attempt.getStageId(), 0L, issuance));
            issued.add(bound);
        }
        states.appendTaskIssuancesSync(List.copyOf(facts));
        states.appendTaskIssuancesSync(List.copyOf(facts));
        assertThat(count("SELECT count(*) FROM materialization.retained_execution_tasks WHERE attempt_id=?"))
                .isEqualTo(issued.size());
    }

    void finish() throws Exception {
        if (mode.releaseRuntime()) {
            MaterializationRetainedReadReleaseFixture.requireNotReady(db, scope.attempt(),
                    mode == MaterializationRuntimeQualification.RELEASE_ZERO || mode.fullRetained() || mode.partitionRetained()
                            || mode.appendRetained() || mode.allocationOnly());
        }
        if (mode.allocationOnly()) {
            assertThat(count("SELECT count(*) FROM materialization.retained_read_holds WHERE attempt_id=?"
                    + " AND allocation_protocol='PREDISPATCH_FENCED_V1' AND state='HELD'"))
                    .isEqualTo(scope.roles().size());
            assertThat(count("SELECT count(*) FROM materialization.retained_execution_enrollments WHERE attempt_id=?"))
                    .isZero();
        }
        tracker.sealQueryIssuance(original.executionId());
        if (mode.recovered()) {
            finishRecovered();
        } else {
            finishLocal();
        }
        assertThat(new JdbcMaterializationRetainedReadHolds(db).find(scope.attempt()).orElseThrow().states().values())
                .containsOnly(RetainedReadHoldState.HELD);
        assertThat(count("""
                SELECT count(*) FROM materialization.reader_pins
                WHERE generation_id=(SELECT base_generation_id FROM materialization.retained_read_holds
                    WHERE attempt_id=? AND role='BASE_PHYSICAL') AND expires_at='infinity'::timestamptz
                """)).isEqualTo(scope.base().isPresent() ? 1 : 0);
    }

    void finishAllocationFailure(org.pangrova.query.api.error.QueryFailure failure) throws Exception {
        assertThat(mode.allocationOnly()).isTrue();
        allocationFailure = java.util.Objects.requireNonNull(failure);
        finish();
    }

    void finishUnknownAllocation() throws Exception {
        assertThat(mode).isEqualTo(MaterializationRuntimeQualification.ALLOCATION_UNKNOWN);
        assertThat(count("SELECT count(*) FROM materialization.retained_read_holds WHERE attempt_id=?"
                + " AND allocation_protocol='PREDISPATCH_FENCED_V1' AND state='ACQUIRING'")).isOne();
        tracker.sealQueryIssuance(original.executionId());
        var terminal = queryEvent(original, "CANCELLED", new QueryTerminalOutcome(ResultDisposition.NONE, null, null));
        states.appendOwnedTerminalSync(terminal, original);
        tracker.requireQueryExecutionDrained(original.executionId());
        assertThat(ready(original, true)).isFalse();
        assertThat(states.durableRetirement().orElseThrow().test(original)).isFalse();
        assertThat(new JdbcExecutionAnchorStore(db).isQueryRetired(original.executionId())).isFalse();
        assertThat(count("SELECT count(*) FROM materialization.retained_execution_terminals WHERE attempt_id=?")).isZero();
        assertThat(count("SELECT count(*) FROM materialization.retained_execution_drain_receipts WHERE attempt_id=?")).isZero();
        assertThat(new JdbcMaterializationRetainedReadHolds(db).find(scope.attempt()).orElseThrow().states().values())
                .containsOnly(RetainedReadHoldState.ACQUIRING);
    }

    private void finishLocal() throws Exception {
        boolean remote = mode == MaterializationRuntimeQualification.DRAIN_REMOTE_ZERO;
        JdbcShuffleCleanupIntentStore shuffle = null;
        if (remote) {
            MigratedPostgres.applyShuffleChain(db);
            shuffle = new JdbcShuffleCleanupIntentStore(db);
            // Exactly the existing remote query terminal no-allocation protocol.
            shuffle.markPending(original);
        }
        var terminal = queryEvent(original, allocationFailure == null ? "CANCELLED" : "FAILED",
                new QueryTerminalOutcome(ResultDisposition.NONE, allocationFailure, null));
        states.appendOwnedTerminalSync(terminal, original);
        if (!issued.isEmpty()) {
            acceptLocal(issued.get(0));
            assertThat(ready(original, true)).isFalse(); // second original issuance still has no positive exit
            for (int index = 1; index < issued.size(); index++) acceptLocal(issued.get(index));
        }
        tracker.requireQueryExecutionDrained(original.executionId());
        if (remote) {
            assertThat(ready(original, true)).isFalse(); // pending exact remote convergence is not absence proof
            assertThat(shuffle.completeWithoutScope(original)).isTrue();
        }
        assertThat(ready(original, true)).isTrue();
        assertThat(states.durableRetirement().orElseThrow().test(original)).isTrue();
        assertReceipt(original, terminal.context().eventId(), "LOCAL", remote);
        assertTaskReceipts("LOCAL");
        if (remote) {
            try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                    "SELECT count(*) FROM shuffle.shuffle_cleanup_intent WHERE query_id=?")) {
                statement.setString(1, original.executionId());
                try (var rows = statement.executeQuery()) {
                    rows.next();
                    assertThat(rows.getLong(1)).isZero(); // actual FK CASCADE, V204 kept the positive receipt
                }
            }
        }
    }

    private void acceptLocal(SubmitTaskRequest request) {
        var receipt = fixtureReceipt(request);
        var attempt = request.taskRequest().getAttempt();
        if (mode.journalOnly()) {
            // Independently validate the bounded cancelled receipt protocol before passing it to the actual journal.
            // This fixture never admits a real Worker, sends a request, or claims Native owner release.
            var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(receipt);
            positive.put(attempt.getTaskId(), compact.toByteArray());
            states.retainJoinedTaskDrain(attempt.getQueryOrJobId(), attempt.getTaskId(), original.ownerIncarnation(),
                    original.fencingToken(), Sha256Digests.sha256Hex(attempt.toByteArray()), compact.toByteArray());
            return;
        }
        var projection = new TaskStatusReport(attempt.getTaskId(), attempt.getQueryOrJobId(),
                attempt.getStageId(), attempt.getPartitionId(), "WRITE", worker.workerId(), "CANCELLED",
                null, null, null, 1L, System.currentTimeMillis(), null, null,
                TaskAttemptDescriptor.from(attempt), receipt.toByteArray());
        try (var publication = tracker.enterReportPublication(request, projection, false)) {
            tracker.recordExecutionDrain(request, receipt);
            publication.accepted();
        }
        assertThat(tracker.acknowledgesExecutionDrain(projection)).isTrue();
        positive.put(attempt.getTaskId(), CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(receipt).toByteArray());
    }

    private void finishRecovered() throws Exception {
        // Real process-incarnation lock handoff, without pretending old Worker tasks joined.
        states.close();
        process.closeAfterDrain(() -> { });
        process = ProcessIncarnationStore.open(processDirectory);
        JdbcCoordinatorWorkRecovery.publishRetired(db, process);
        var anchors = new JdbcExecutionAnchorStore(db);
        var successor = anchors.tryAcquire(original.executionId(), "drain-recovery", incarnation(),
                Duration.ofMinutes(5)).orElseThrow();
        states = new JdbcQueryStateJournal(db, CONFIG, process.identity());
        var pending = states.pendingTaskDrains(successor, 0);
        assertThat(pending).hasSize(issued.size());
        var receipts = new ArrayList<DrainReceipt>();
        for (var task : pending) {
            var seal = TaskAdmissionSealRequest.parseFrom(task.event().issuance().admissionSeal());
            CanonicalTaskAdmissionSeals.validate(seal, task.event().taskId());
            var request = issued.stream().filter(value ->
                    value.taskRequest().getAttempt().getTaskId().equals(task.event().taskId())).findFirst().orElseThrow();
            assertThat(seal).isEqualTo(CanonicalTaskAdmissionSeals.create(request.taskRequest()));
            var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(fixtureReceipt(request));
            assertThat(compact.getAttempt()).isEqualTo(seal.getAttempt());
            positive.put(task.event().taskId(), compact.toByteArray());
            receipts.add(new DrainReceipt(task.rowId(), compact.toByteArray()));
        }
        if (!receipts.isEmpty()) {
            assertThat(states.retainTaskDrains(successor, List.of(receipts.get(0)))).isTrue();
            assertThat(states.confirmRecoveredTaskDrains(successor)).isEqualTo(RecoveredTaskDrainOutcome.PENDING_RECEIPTS);
            assertThat(anchors.releaseDrainedQuery(successor, false)).isFalse();
            assertThat(states.retainTaskDrains(successor, receipts.subList(1, receipts.size()))).isTrue();
        } else {
            assertThat(mode).isEqualTo(MaterializationRuntimeQualification.ALLOCATION_AFFECTED_RECOVERED);
            assertThat(ready(successor, false)).isFalse();
        }
        assertThat(count("SELECT count(*) FROM materialization.retained_execution_drain_receipts WHERE attempt_id=?"))
                .isZero();
        assertThat(states.confirmRecoveredTaskDrains(successor)).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
        var terminal = states.latestQueryEvent(original.executionId()).orElseThrow();
        assertThat(terminal.state()).isEqualTo("FAILED");
        assertThat(anchors.releaseDrainedQuery(successor, false)).isTrue();
        assertReceipt(successor, terminal.context().eventId(), "RECOVERED", false);
        assertTaskReceipts("RECOVERED");
    }

    private TaskReport fixtureReceipt(SubmitTaskRequest request) {
        if (mode.journalOnly()) {
            // The journal fixture never creates a Worker owner; exercise the ordinary no-owner receipt.
            return CanonicalTaskAdmissionSeals.closedWithoutOwner(CanonicalTaskAdmissionSeals.create(request.taskRequest()));
        }
        // The actual wire receipt in this control-plane fixture certifies only a cancelled joined task,
        // never a Native write-success or a committed snapshot.
        return TaskReport.newBuilder().setAttempt(request.taskRequest().getAttempt())
                .setState(TaskState.TASK_STATE_CANCELLED).setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
    }

    private void assertReceipt(ExecutionAnchor owner, UUID terminal, String kind, boolean remote) throws SQLException {
        assertThat(new JdbcExecutionAnchorStore(db).isQueryRetired(original.executionId())).isTrue();
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT * FROM materialization.retained_execution_drain_receipts WHERE attempt_id=?
                """)) {
            statement.setObject(1, scope.attempt().value());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getObject("terminal_event_id", UUID.class)).isEqualTo(terminal);
                assertThat(rows.getString("retirement_kind")).isEqualTo(kind);
                assertThat(rows.getString("retirement_owner")).isEqualTo(owner.ownerId());
                assertThat(rows.getLong("retirement_fencing_token")).isEqualTo(owner.fencingToken());
                assertThat(rows.getLong("coordinator_work_token")).isEqualTo(original.fencingToken());
                assertThat(rows.getLong("task_count")).isEqualTo(issued.size());
                if (mode.allocationOnly()) {
                    assertThat(rows.getString("scope_kind")).isEqualTo("ALLOCATION_ONLY");
                    assertThat(rows.getObject("admitted_attempt_id")).isNull();
                    assertThat(rows.getObject("allocation_attempt_id", UUID.class)).isEqualTo(scope.attempt().value());
                } else {
                    assertThat(rows.getString("scope_kind")).isNull();
                    assertThat(rows.getObject("allocation_attempt_id")).isNull();
                    assertThat(rows.getObject("admitted_attempt_id", UUID.class)).isEqualTo(scope.attempt().value());
                }
                if (remote) {
                    assertThat(rows.getLong("remote_revocation_generation")).isEqualTo(original.fencingToken());
                    assertThat(rows.getObject("remote_converged_at")).isNotNull();
                } else {
                    assertThat(rows.getObject("remote_revocation_generation")).isNull();
                }
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private void assertTaskReceipts(String kind) throws SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT task_id,receipt,receipt_sha256,drain_kind FROM materialization.retained_execution_tasks
                WHERE attempt_id=?
                """)) {
            statement.setObject(1, scope.attempt().value());
            try (var rows = statement.executeQuery()) {
                int found = 0;
                while (rows.next()) {
                    byte[] originalReceipt = positive.get(rows.getString("task_id"));
                    assertThat(originalReceipt).isNotNull();
                    assertThat(rows.getBytes("receipt")).containsExactly(originalReceipt);
                    assertThat(rows.getString("receipt_sha256")).isEqualTo(Sha256Digests.sha256Hex(originalReceipt));
                    assertThat(rows.getString("drain_kind")).isEqualTo(kind);
                    found++;
                }
                assertThat(found).isEqualTo(issued.size());
            }
        }
    }

    private boolean ready(ExecutionAnchor grant, boolean local) throws SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT ready FROM materialization.retained_execution_retirement_proof(?,?,?,?,?)
                """)) {
            statement.setString(1, grant.executionId());
            statement.setString(2, grant.ownerId());
            statement.setString(3, grant.ownerIncarnation());
            statement.setLong(4, grant.fencingToken());
            statement.setBoolean(5, local);
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getBoolean(1);
            }
        }
    }

    private long count(String sql) {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(sql)) {
            statement.setObject(1, scope.attempt().value());
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot observe original retained execution evidence", failure);
        }
    }

    private static QueryStateEvent queryEvent(ExecutionAnchor grant, String state, QueryTerminalOutcome terminal) {
        return new QueryStateEvent(JournalEventContext.create(System.currentTimeMillis(), grant.ownerId()),
                grant.executionId(), null, null, state, null, null, terminal);
    }

    @Override
    public void close() {
        try {
            states.close();
        } finally {
            process.closeAfterDrain(() -> { });
        }
    }
}
