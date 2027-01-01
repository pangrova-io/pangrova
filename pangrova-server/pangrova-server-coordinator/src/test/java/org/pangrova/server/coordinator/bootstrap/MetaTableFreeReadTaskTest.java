package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.coordinator.query.security.SecurityPolicySignatureProvider;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.execution.api.deadline.StageTaskDeadline;
import org.pangrova.execution.api.enums.TaskPurpose;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.api.stage.TaskStage;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.TableFreeReadTaskContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaTableFreeReadTaskTest {
    private static final String SQL = "SELECT 1 + 2 AS result";
    private static final String QUERY = "query-constant";
    private static final String TENANT = "tenant-a";
    private static final String PRINCIPAL = "alice";
    private static final String POLICY = "pangrova.policy_context_hash";
    private static final ExecutionAnchor ANCHOR = new ExecutionAnchor(QUERY, "coordinator", "process", 5,
            Instant.now(), Instant.now().plusSeconds(30));

    @Test
    void originalReadAdmissionUsesOnlyTheOriginalBoundedStatementWindow() {
        var start = Instant.parse("2026-09-20T01:02:03Z");
        var read = "SELECT COUNT(*) FROM lake.sales.orders";
        var raw = QueryRequestFingerprint.request(new SubmitQueryRequest(read, Map.of()));
        var timeout = Duration.ofMinutes(2);
        assertThat(MetaReadAdmission.originalReadDeadline(read, raw, start, timeout, 300_000))
                .contains(start.plus(timeout));
        assertThat(MetaReadAdmission.originalReadDeadline(read, raw, start, timeout, 9_000))
                .contains(start.plusSeconds(9));
        assertThat(MetaReadAdmission.originalReadDeadline(read + " ", raw, start, timeout, 300_000)).isEmpty();
        assertThat(MetaReadAdmission.originalReadDeadline(read, raw, start, Duration.ZERO, 300_000)).isEmpty();
        var insert = "INSERT INTO lake.sales.orders VALUES (1)";
        var write = QueryRequestFingerprint.request(new SubmitQueryRequest(insert, Map.of()));
        assertThat(MetaReadAdmission.originalReadDeadline(insert, write, start, timeout, 300_000)).isEmpty();
    }

    @Test
    void managedReadMustKeepExactlyTheSessionOriginallyAccepted() {
        String sql = "SELECT COUNT(*) FROM lake.sales.orders";
        var subject = new SourceIssuerIntentCodec.Owner(TENANT, PRINCIPAL);
        var revision = new SqlSessionState.Selection(UUID.randomUUID(), 1);
        var origin = new SourceIssuerIntentCodec.Session(revision.sessionId(), revision.revision());
        var event = accepted(sql, sql, origin, Map.of()).journalEvent(QueryState.QUEUED,
                () -> { throw new AssertionError(); });
        MetaReadAdmission.requireFingerprint(event, subject, Optional.of(revision));
        assertThatThrownBy(() -> MetaReadAdmission.requireFingerprint(event, subject, Optional.empty()))
                .isInstanceOf(IllegalStateException.class);
        for (var other : List.of(new SqlSessionState.Selection(revision.sessionId(), 2),
                new SqlSessionState.Selection(UUID.randomUUID(), 1))) {
            assertThatThrownBy(() -> MetaReadAdmission.requireFingerprint(event, subject, Optional.of(other)))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void emptyReadPassGrantsNoAccessToAnyRelationOrPolicy() {
        var access = new CoordinatorMetaAccessControl(new CoordinatorMetaCatalogAuthority(() -> {
            throw new AssertionError("A catalog ACL cannot authorize table data");
        }));
        var user = new UserIdentity(PRINCIPAL, Set.of(), Map.of(), Instant.now());
        var pass = access.beginReadAuthorization(user, Set.of());
        assertThatThrownBy(() -> pass.requireSelect("c", "s", "t"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> pass.requireUnfilteredMetadata("c", "s", "t"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> pass.rowFilter("c", "s", "t"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> pass.columnMasks("c", "s", "t"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> access.checkCanSelectFromColumns(user, "c", "s", "t", Set.of("x")))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void approvalFollowsOnlyTheSameGrantAndNeverOutlivesIt() {
        var now = Instant.ofEpochMilli(Instant.now().toEpochMilli());
        var start = now.minusSeconds(30);
        var limit = now.plusSeconds(5);
        var original = new ExecutionAnchor(QUERY, "owner", "pid", 5, start, now.minusSeconds(1));
        var renewed = new ExecutionAnchor(QUERY, "owner", "pid", 5, start, now.plusSeconds(10));
        assertThat(CoordinatorReadTaskApproval.approvalExpiry(original, renewed, limit)).isEqualTo(limit);
        var shortLease = new ExecutionAnchor(QUERY, "owner", "pid", 5, start, now.plusSeconds(3));
        assertThat(CoordinatorReadTaskApproval.approvalExpiry(original, shortLease, limit))
                .isEqualTo(shortLease.expiresAt());
        for (var changed : java.util.List.of(original,
                new ExecutionAnchor(QUERY, "owner", "pid", 6, start, limit),
                new ExecutionAnchor(QUERY, "owner", "other", 5, start, limit),
                new ExecutionAnchor(QUERY, "owner", "pid", 5, start.plusSeconds(1), limit),
                new ExecutionAnchor(QUERY, "other", "pid", 5, start, limit),
                new ExecutionAnchor("other", "owner", "pid", 5, start, limit))) {
            assertThatThrownBy(() -> CoordinatorReadTaskApproval.approvalExpiry(original, changed, limit))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void realOutputStageRequiresItsOwnRetainedOrdinaryAcceptance() {
        var task = output(SQL);
        var state = accepted(SQL, SQL);
        assertThat(select(state, task)).isSameAs(state.journalEvent(QueryState.QUEUED, () -> {
            throw new AssertionError("cannot create a missing acceptance");
        }));
        var one = output("SELECT 1");
        assertThat(select(accepted("SELECT 1", "SELECT 1"), one).sql()).isEqualTo("SELECT 1");
        var samePlan = output("SELECT 3 AS result");
        assertThat(samePlan.getSubstraitPlan()).isEqualTo(task.getSubstraitPlan());
        assertThatThrownBy(() -> select(accepted(SQL, "SELECT 3 AS result"), task))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> select(new QueryStateMachine(), task)).isInstanceOf(IllegalStateException.class);
        for (String other : List.of("SELECT 4 AS result", "SELECT 3 AS wrong", "SELECT 3 AS result FROM data",
                "SELECT count(*) FROM data", "SELECT 1; DELETE FROM data", "INSERT INTO data VALUES (1)",
                "SELECT 2147483647 + 1 AS result", "SELECT 1 + 2 AS result -- discarded")) {
            assertThatThrownBy(() -> select(accepted(other, other), task)).as(other)
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void originalScopeAndPhaseRemainMandatoryEvenWhenThePlanAndSealMatch() {
        var task = output(SQL);
        var session = new SourceIssuerIntentCodec.Session(UUID.randomUUID(), 1);
        assertThatThrownBy(() -> select(accepted(SQL, SQL, session, Map.of()), task))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> select(accepted(SQL, SQL, new SourceIssuerIntentCodec.Ordinary(),
                Map.of("catalog", "other")), task)).isInstanceOf(IllegalStateException.class);
        var state = accepted(SQL, SQL);
        assertThat(state.tryTransition(QueryState.CANCELLED)).isTrue();
        assertThatThrownBy(() -> select(state, task)).isInstanceOf(IllegalStateException.class);
        for (String sql : List.of("select 0", "SELECT 2147483647 AS " + "x".repeat(64))) {
            var bounded = output(sql);
            assertThat(select(accepted(sql, sql), bounded).sql()).isEqualTo(sql);
            assertThat(TableFreeReadTaskContract.require(bounded))
                    .isEqualTo(CanonicalTaskAdmissionSeals.create(bounded));
        }
    }

    @Test
    void validSealAloneCannotSubstituteAnUntrackedTaskOrAnotherOwner() {
        var task = output(SQL);
        var request = SubmitTaskRequest.from(task);
        var seal = CanonicalTaskAdmissionSeals.create(task);
        var state = accepted(SQL, SQL);
        var tracker = new CoordinatorTaskTracker();
        assertThatThrownBy(() -> MetaTableFreeReadTask.requireOriginal(state, tracker, request, seal))
                .isInstanceOf(IllegalStateException.class);
        tracker.registerTask(task.getAttempt().getQueryOrJobId(), task.getAttempt().getTaskId());
        tracker.registerTaskRequest(task.getAttempt().getTaskId(), request);
        var changed = task.toBuilder().setDeadlineEpochMs(task.getDeadlineEpochMs() + 1).build();
        var otherSeal = CanonicalTaskAdmissionSeals.create(changed);
        assertThatThrownBy(() -> MetaTableFreeReadTask.requireOriginal(state, tracker, request, otherSeal))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> MetaTableFreeReadTask.requireOriginal(
                state, tracker, SubmitTaskRequest.from(changed), otherSeal)).isInstanceOf(IllegalStateException.class);
        var attempt = task.getAttempt();
        var owner = attempt.getExecutionOwner();
        var security = task.getSecurity();
        for (var different : List.of(
                task.toBuilder().setAttempt(attempt.toBuilder().setQueryOrJobId("another-query")),
                task.toBuilder().setAttempt(attempt.toBuilder().setExecutionOwner(owner.toBuilder()
                        .setOwnerIncarnation("another-process"))),
                task.toBuilder().setAttempt(attempt.toBuilder().setExecutionOwner(owner.toBuilder()
                        .setFencingToken(owner.getFencingToken() + 1))),
                task.toBuilder().setSecurity(security.toBuilder().setTenantId("other-tenant")),
                task.toBuilder().setSecurity(security.toBuilder().setPrincipal("another-user")))) {
            assertThatThrownBy(() -> select(state, different.build())).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void unknownPlansAndNonOutputPrivilegesAreNeverAdmitted() {
        var task = output(SQL);
        var plan = task.getSubstraitPlan();
        var extraField = UnknownFieldSet.newBuilder().mergeVarintField(999, 1).build();
        var options = task.getExecutionOptions();
        var attempt = task.getAttempt();
        for (var changed : List.of(
                task.toBuilder().setTaskKind(TaskKind.TASK_KIND_WRITE),
                task.toBuilder().addSplits(DataSplit.getDefaultInstance()),
                task.toBuilder().addOperatorBindings(OperatorBinding.getDefaultInstance()),
                task.toBuilder().setBudgetReservationId("separate-reservation"),
                task.toBuilder().setUnknownFields(extraField),
                task.toBuilder().setSubstraitPlanChecksum(task.getSubstraitPlanChecksum().toBuilder()
                        .setUnknownFields(extraField)),
                task.toBuilder().setAttempt(attempt.toBuilder().clearWorkerExecutionIdentity()),
                task.toBuilder().setAttempt(attempt.toBuilder().setPartitionId(1)),
                task.toBuilder().setExecutionOptions(options.toBuilder().setDirectResultOutput(false)),
                task.toBuilder().setExecutionOptions(options.toBuilder().setUnknownFields(extraField)),
                task.toBuilder().setExecutionOptions(options.toBuilder().putSessionProperties("catalog", "other")),
                task.toBuilder().setExecutionOptions(options.toBuilder().putSessionProperties(POLICY, "a".repeat(64))),
                task.toBuilder().setExecutionOptions(options.toBuilder().setWrite(
                        org.pangrova.protocol.v2.WriteTaskOptions.getDefaultInstance())),
                task.toBuilder().setExecutionOptions(options.toBuilder().setShuffle(
                        org.pangrova.protocol.v2.ShuffleTaskOptions.getDefaultInstance())))) {
            reject(changed.build());
        }
        for (ByteString bytes : List.of(plan.concat(extraField.toByteString()), plan.concat(plan),
                plan.substring(0, plan.size() - 1), namedRead(plan))) {
            reject(task.toBuilder().setSubstraitPlan(bytes)
                    .setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).build());
        }
    }

    private static ByteString namedRead(ByteString bytes) {
        try {
            var plan = io.substrait.proto.Plan.parseFrom(bytes).toBuilder();
            plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getReadBuilder()
                    .getNamedTableBuilder().addNames("secret_table");
            return plan.build().toByteString();
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new AssertionError(invalid);
        }
    }

    private static void reject(TaskRequest task) {
        assertThatThrownBy(() -> TableFreeReadTaskContract.require(task)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TableFreeReadTaskContract.require(task, 3, "result"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static QueryStateEvent select(QueryStateMachine state, TaskRequest task) {
        var tracker = new CoordinatorTaskTracker();
        var request = SubmitTaskRequest.from(task);
        tracker.registerTask(task.getAttempt().getQueryOrJobId(), task.getAttempt().getTaskId());
        tracker.registerTaskRequest(task.getAttempt().getTaskId(), request);
        return MetaTableFreeReadTask.requireOriginal(state, tracker, request, CanonicalTaskAdmissionSeals.create(task));
    }

    private static QueryStateMachine accepted(String sql, String committed) {
        return accepted(sql, committed, new SourceIssuerIntentCodec.Ordinary(), Map.of());
    }

    private static QueryStateMachine accepted(String sql, String committed,
            SourceIssuerIntentCodec.QueryOrigin origin, Map<String, String> properties) {
        var state = new QueryStateMachine(true, PRINCIPAL);
        state.setTenantId(TENANT);
        state.bindSql(sql);
        state.bindJournalGrant(ANCHOR);
        var raw = QueryRequestFingerprint.request(new SubmitQueryRequest(committed, properties));
        var scope = SourceIssuerIntentCodec.scopedRequestCommitment(
                new SourceIssuerIntentCodec.Owner(TENANT, PRINCIPAL), origin, raw);
        var acceptance = QueryAcceptance.pending(
                new QueryAcceptanceRequest(PRINCIPAL, "a".repeat(64), scope), QUERY, 30000);
        var event = new QueryStateEvent(JournalEventContext.create(Instant.now().toEpochMilli(), ANCHOR.ownerId()),
                QUERY, sql, null, QueryState.QUEUED.name(), null, acceptance);
        state.bindJournalPublisher(event, ignored -> false, ignored -> {}, ignored -> {});
        state.resolveOwnership(true);
        assertThat(state.tryTransition(QueryState.PLANNING)).isTrue();
        assertThat(state.tryTransition(QueryState.SCHEDULING)).isTrue();
        return state;
    }

    private static TaskRequest output(String sql) {
        var compiler = new SqlCompiler();
        var query = compiler.compileToPlannedQuery(sql);
        var plan = compiler.fragmentQueryForCluster(query, 1, ignored -> 1, true);
        assertThat(plan.stages()).hasSize(1);
        var stage = plan.stages().get(0);
        assertThat(stage.stageId()).isZero();
        assertThat(stage.taskType()).isEqualTo("OUTPUT");
        var fragment = stage.fragment();
        assertThat(fragment.splitSources()).isEmpty();
        byte[] planBytes = fragment.compileStagePlan(compiler, query.columnNames()).plan().toByteArray();
        var user = new UserIdentity(PRINCIPAL, Set.of(), Map.of(), Instant.now());
        String policy = SecurityPolicySignatureProvider.computeEffectiveSignature(user, query);
        var session = new QuerySession(QUERY, Map.of(POLICY, policy), user, TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var grant = StageResourceGrant.newBuilder().setGrantId("output").setNativeMemoryBytes(1048576)
                .setShuffleBufferBytes(65536).setCpuSlots(1).build();
        var leaf = new TaskRequestFactory.LeafTask(new StageExecutionContext.Live(session),
                new TaskRequestFactory.FrozenStagePlan(planBytes),
                new TaskStage(stage.stageId(), TaskPurpose.valueOf(stage.taskType())), 0, grant,
                List.of(), null, List.of(), StageTaskDeadline.after(Duration.ofSeconds(30), Instant.now()),
                TaskAttemptDescriptor.of(1, 0), List.of(), null, fragment.resultColumnTypes());
        var task = TaskRequestFactory.buildLeafTaskRequest(leaf).taskRequest();
        var attempt = task.getAttempt().toBuilder().setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(ANCHOR.ownerId())
                        .setOwnerIncarnation(ANCHOR.ownerIncarnation()).setFencingToken(ANCHOR.fencingToken()))
                .setWorkerExecutionIdentity(new WorkerExecutionIdentity(
                        UUID.randomUUID().toString(), UUID.randomUUID().toString()).toProto());
        return task.toBuilder().setAttempt(attempt).build();
    }
}
