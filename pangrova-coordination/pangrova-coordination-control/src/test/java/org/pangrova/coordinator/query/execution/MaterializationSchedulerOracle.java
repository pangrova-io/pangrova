package org.pangrova.coordinator.query.execution;

import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.coordinator.query.execution.dispatch.MaterializationInsertAdmission;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.context.TaskDispatchAuthority;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.execution.authority.MaterializationScanScope;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.write.WriteAuthorityResolver;

import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Runs the actual scheduler's protected compilation, write reservation and durable admission. No Worker is simulated. */
public final class MaterializationSchedulerOracle {
    private MaterializationSchedulerOracle() {}

    public record Prepared(PlannedQuery insert, SqlCompiler compiler,
            NativeWriteCommitTracker.WriteCommitState write, MaterializationScanScope scope, List<QuerySplit> splits,
            List<SubmitTaskRequest> requests) {}

    public static Prepared prepare(CatalogRegistry catalog, QuerySession session, SqlCompiler compiler,
            SecurityPolicyApplier security, Statement statement, WriteAuthorityResolver authority,
            MaterializationInsertAdmission admission) {
        var actual = QueryPipelineExecutor.compileProtectedDml(security, compiler, statement, session);
        var prepared = admission.prepare(session, actual.plan(), compiler);
        var dml = actual.context().dmlWriteContext().orElseThrow();
        var tracker = new NativeWriteCommitTracker();
        var engine = engine(catalog, authority, tracker);
        var scope = engine.ensureWriteContextRegistered(session, dml, Optional.of(prepared)).orElseThrow();
        var write = tracker.peekWriteState(session.queryId());
        assertThat(write).isNotNull();
        var config = new WriteConfig(dml.targetTable().toString(), dml.writeMode(), dml.partitionSpec(), "parquet", 0,
                Base64.getEncoder().encodeToString(write.writeOutputBinding()));
        var live = new StageExecutionContext.Live(session, Optional.of(scope));
        var context = new QueryExecutionScope(live, Map.of(), actual.context().originalSql(), List.of(), config,
                List.of(), Optional.empty(), Optional.empty());
        assertThat(context.materializationScan()).contains(scope);
        var splits = SplitFetcher.fetchAdmittedMaterializationSplits(actual.plan().insertReadInput().splitSources(),
                catalog, List.of("id", "group_key", "amount"), session, FileGranularity.WHOLE_OBJECT, scope);
        var requests = List.of(verifyTaskOwner(actual.plan(), compiler, session, config, scope, splits),
                verifyTaskOwner(actual.plan(), compiler, session, config, scope, splits));
        // An ordinary repeated query reservation must not re-admit from an existing write context.
        assertThatThrownBy(() -> engine.ensureWriteContextRegistered(session, dml, Optional.of(prepared)))
                .hasRootCauseMessage("Existing write context cannot grant another materialization dispatch");
        // A fresh coordinator write tracker sees persisted history, never a new worker permission.
        var restarted = new NativeWriteCommitTracker();
        var fresh = engine(catalog, authority, restarted);
        assertThatThrownBy(() -> fresh.ensureWriteContextRegistered(session, dml, Optional.of(prepared)))
                .hasRootCauseMessage("Original materialization admission is history, not a new dispatch");
        assertThat(restarted.peekWriteState(session.queryId())).isNull();
        return new Prepared(actual.plan(), compiler, write, scope, splits, requests);
    }

    private static SubmitTaskRequest verifyTaskOwner(PlannedQuery plan, SqlCompiler compiler, QuerySession session,
            WriteConfig config, MaterializationScanScope scope, List<QuerySplit> splits) {
        var grant = StageResourceGrant.newBuilder().setGrantId("fixture-materialization")
                .setNativeMemoryBytes(64 * 1024 * 1024).setCpuSlots(1).build();
        var request = TaskRequestFactory.buildDmlWriteRequest(new TaskRequestFactory.DmlWriteTask(session,
                new TaskRequestFactory.FrozenStagePlan(plan.serializeValidated(compiler)), grant,
                List.of(), List.of(), splits.stream().map(QuerySplit::data).toList(), config, 30,
                TaskAttemptDescriptor.of(1, 0)));
        var stamped = TaskDispatchAuthority.bindMaterialization(request, scope);
        var bound = stamped.taskRequest();
        var ordinary = TaskDispatchAuthority.bind(request, scope::controlEpoch, ignored -> scope.owner()).taskRequest();
        assertThat(bound.toByteArray()).containsExactly(ordinary.toByteArray());
        var attempt = bound.getAttempt();
        assertThat(attempt.getControlEpoch()).isEqualTo(scope.controlEpoch());
        assertThat(org.pangrova.protocol.rest.task.ExecutionOwnerIdentity.from(attempt.getExecutionOwner()))
                .isEqualTo(scope.owner());
        return stamped;
    }

    private static QuerySchedulingEngine engine(CatalogRegistry catalog, WriteAuthorityResolver authority,
            NativeWriteCommitTracker tracker) {
        var engine = new QuerySchedulingEngine(new QuerySchedulingEngine.SchedulingDependencies(
                null, null, null, null, catalog, null, 0), authority);
        engine.setWriteCommitTracker(tracker);
        return engine;
    }
}
