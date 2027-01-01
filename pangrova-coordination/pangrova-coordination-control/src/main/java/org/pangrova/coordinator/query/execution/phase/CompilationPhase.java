/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.query.execution.phase;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.coordinator.query.audit.QueryLineageCapture;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.PlanResult;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.parser.syntax.TimeTravelSqlClauses.Analysis;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.CteQuery;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Phase 2: Captures compiler snapshot, extracts time-travel clauses,
 * compiles SQL through security policy applier, and captures lineage.
 * Produces a compiled plan in the context for downstream phases.
 *
 * <p>Preserves pre-optimization column names so that downstream phases
 * (Substrait conversion) can use original SQL aliases instead of
 * synthetic names produced by HEP rules like PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW.</p>
 */
public final class CompilationPhase implements QueryExecutionPhase {

    /** Applies security policies (access control, column masking, row filtering) to a compiled plan. */
    @FunctionalInterface
    public interface SecurityPolicyEnforcer {
        ProtectedPlan applyPolicies(PlannedQuery plan, QuerySession session);
    }

    /**
     * One protected plan and the exact policy observations made during its authenticated compilation.
     *
     * @param plan authorized and policy-protected plan
     * @param policies actual compiler observations, never a current authorization lease
     */
    public record ProtectedPlan(PlannedQuery plan, Map<String, PolicySnapshot> policies) {
        public ProtectedPlan {
            checkNotNull(plan, "plan");
            policies = Map.copyOf(policies);
        }
    }

    /** Extracts time-travel specs from SQL, returning stripped SQL and snapshot overrides. */
    @FunctionalInterface
    public interface TimeTravelExtractor {
        TimeTravelResult extract(Analysis input, QuerySession session);
    }

    /** Result of time-travel extraction. */
    public record TimeTravelResult(Analysis parsedSql, Map<String, Long> snapshotOverrides,
            Map<QualifiedTableName, ConnectorReadDiscovery> discoveries) {
        public TimeTravelResult {
            snapshotOverrides = Map.copyOf(snapshotOverrides);
            discoveries = Map.copyOf(discoveries);
        }

        public String strippedSql() {
            return parsedSql.strippedSql();
        }
    }

    /** The same authenticated table SELECT check used before resolving branch/time-travel selectors. */
    @FunctionalInterface
    public interface ExternalSelectAuthorizer {
        void require(QualifiedTableName table, QuerySession session);
    }

    private final ExternalSelectAuthorizer externalSelectAuthorizer;
    private final SecurityPolicyEnforcer securityPolicyEnforcer;
    private final TimeTravelExtractor timeTravelExtractor;
    private final QueryLineageCapture lineageCapture;
    private final Function<SqlCompiler, SqlCompiler> compilerSnapshotFn;

    /** Creates the authenticated bind, policy and optimization phase. */
    public CompilationPhase(
            SecurityPolicyEnforcer securityPolicyEnforcer,
            TimeTravelExtractor timeTravelExtractor,
            QueryLineageCapture lineageCapture,
            Function<SqlCompiler, SqlCompiler> compilerSnapshotFn) {
        this(securityPolicyEnforcer, timeTravelExtractor, lineageCapture, compilerSnapshotFn, null);
    }

    /** Installs the optional pre-I/O SELECT check for independently qualified external planning. */
    public CompilationPhase(SecurityPolicyEnforcer securityPolicyEnforcer, TimeTravelExtractor timeTravelExtractor,
            QueryLineageCapture lineageCapture, Function<SqlCompiler, SqlCompiler> compilerSnapshotFn,
            ExternalSelectAuthorizer externalSelectAuthorizer) {
        this.externalSelectAuthorizer = externalSelectAuthorizer;
        this.securityPolicyEnforcer = checkNotNull(securityPolicyEnforcer, "securityPolicyEnforcer");
        this.timeTravelExtractor = checkNotNull(timeTravelExtractor, "timeTravelExtractor");
        this.lineageCapture = checkNotNull(lineageCapture, "lineageCapture");
        this.compilerSnapshotFn = checkNotNull(compilerSnapshotFn, "compilerSnapshotFn");
    }

    @Override
    public PhaseResult execute(QueryExecutionContext context) {
        var compiled = compile(context);
        verifySnapshotReadFence(context.session(), compiled.compiledPlan(), compiled.compiler());
        var lineage = lineageCapture.captureLineageInfo(context.session().queryId(), compiled.compiledPlan());
        var emptyTarget = lineage.inputs().size() == 1 && lineage.outputs().isEmpty()
                ? emptyReadTarget(compiled.compiledPlan()) : java.util.Optional.<QualifiedTableName>empty();
        context.stateMachine().bindLineageMetadata(lineage, emptyTarget);
        lineageCapture.captureColumnNames(
                context.session().queryId(), compiled.preOptColumnNames(), compiled.compiledPlan());
        return new PhaseResult.Continue(compiled);
    }

    /** Classify an original SQL statement before granting any retained read lifetime. */
    public static boolean canRetainRead(Analysis sql) {
        return sql != null && ordinaryRead(sql.statement()) && sql.sql().equals(sql.strippedSql());
    }

    /** Repeats the same protected compiler for an exact retained read, without durable effects or Worker authority. */
    public QueryExecutionContext recompileRetainedRead(QueryExecutionContext fresh, SnapshotReadFence original) {
        var sql = fresh.parsedSql();
        var session = fresh.session();
        if (!canRetainRead(sql)
                || session.userIdentity() == null || session.sqlSessionAdmission().isPresent()
                || session.internalMaterializationExecution() || !session.sourceSnapshots().isEmpty()
                || !session.sourceSelection().discoveries().isEmpty()
                || !session.sourceSelection().emptySources().isEmpty()
                || !session.sourceIncrementalRanges().isEmpty() || session.snapshotReadFence().isPresent()) {
            throw new IllegalArgumentException("Recovery requires the matching authenticated ordinary SELECT");
        }
        var selectors = new java.util.HashMap<String, Long>();
        selectors.put(original.source(), original.snapshot());
        original.additionalSources().forEach((source, member) -> selectors.put(source, member.snapshot()));
        var bound = QueryExecutionContext.initial(fresh.stateMachine(), sql,
                session.withSourceSnapshots(Map.copyOf(selectors)), fresh.compiler());
        var compiled = compile(bound);
        verifyRetainedRead(compiled, original);
        return compiled;
    }

    private static void verifyRetainedRead(QueryExecutionContext compiled, SnapshotReadFence original) {
        if (compiled.compiledPlan().dmlWriteTarget().isPresent()
                || !compiled.compiledPlan().physicalToLogicalDynamicTables().isEmpty()) {
            throw new IllegalArgumentException("Recovery cannot compile a write or a dynamic materialized read");
        }
        org.pangrova.coordinator.query.execution.split.RetainedScanEvidence.requirePlan(
                original, compiled.compiledPlan(), compiled.compiler());
    }

    private static boolean ordinaryRead(Statement statement) {
        if (statement instanceof CteQuery cte) return !cte.recursive() && ordinaryRead(cte.body());
        return statement instanceof Query || statement instanceof SetQuery;
    }

    private QueryExecutionContext compile(QueryExecutionContext context) {
        SqlCompiler snapshot = compilerSnapshotFn.apply(context.compiler());
        var session = org.pangrova.coordinator.query.session.SessionContextConverter
                .toConnectorSession(context.session());
        TimeTravelResult timeTravel = context.metadataQuery() == null
                ? timeTravelExtractor.extract(context.parsedSql(), context.session()) : null;
        Map<String, Long> overrides = mergeSnapshotOverrides(context.session().sourceSnapshots(),
                timeTravel == null ? Map.of() : timeTravel.snapshotOverrides());
        var selectedSession = overrides.isEmpty() ? session
                : org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors.bind(
                        session, overrides, timeTravel == null ? Map.of() : timeTravel.discoveries());
        boolean hasOriginalExternalSelect = externalSelectAuthorizer != null && timeTravel != null
                && ordinaryRead(timeTravel.parsedSql().statement()) && context.session().userIdentity() != null
                && !context.session().internalMaterializationExecution() && session.getQueryAuthority().isPresent();
        if (hasOriginalExternalSelect) {
            var original = session.getQueryAuthority().orElseThrow();
            selectedSession = org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors
                    .withExternalSelectCheck(selectedSession, (caller, table) -> {
                        if (caller.getQueryAuthority().orElse(null) != original || original.isClosed()
                                || !context.stateMachine().hasConnectorAuthority()
                                || context.stateMachine().connectorAuthority() != original
                                || !session.getUser().equals(caller.getUser())
                                || !java.util.Objects.equals(session.getProperties().get("tenant_id"),
                                        caller.getProperties().get("tenant_id"))) {
                            throw new SecurityException("External SELECT lost its original live query");
                        }
                        externalSelectAuthorizer.require(table, context.session());
                    });
        }
        SqlCompiler currentCompiler = snapshot.forSession(selectedSession, context.session().publicationRevision());

        // Schema, name caches and statistics belong to this authenticated query.
        // Authorize and transform expressions before optimization; policy results must never be cached.
        var take = timeTravel == null ? java.util.Optional.<StableTakeSql>empty()
                : StableTakeSql.match(timeTravel.parsedSql());
        if (take.isPresent() && (!hasOriginalExternalSelect || overrides.size() != 1
                || !overrides.containsValue(take.orElseThrow().version()))) {
            throw new IllegalArgumentException("STABLE_TAKE requires one authenticated, explicit snapshot");
        }
        PlanResult planResult = timeTravel == null
                ? currentCompiler.compileForPolicyApplication(context.metadataQuery())
                : currentCompiler.compileForPolicyApplication(
                        take.map(StableTakeSql::projection).orElse(timeTravel.parsedSql()));
        List<String> preOptNames = planResult.preOptimizationColumnNames();
        PlannedQuery plannedQuery = planResult.toPlannedQuery();

        // Apply security policies to this authenticated query's plan.
        ProtectedPlan protectedPlan = securityPolicyEnforcer.applyPolicies(
                plannedQuery, context.session());
        plannedQuery = currentCompiler.optimizeProtectedQuery(protectedPlan.plan(),
                take.isEmpty() && rewriteIsProven(protectedPlan, overrides, context.session()));
        if (take.isPresent()) {
            var request = take.orElseThrow();
            plannedQuery = plannedQuery.withStableTake(request.ids(), request.version(), request.ordinal());
            preOptNames = plannedQuery.queryOutputColumns();
        }
        if (hasOriginalExternalSelect) bindProtectedExternalReads(context, plannedQuery);
        return context.withCompilation(currentCompiler, plannedQuery, preOptNames,
                timeTravel == null ? null : timeTravel.parsedSql(), overrides, protectedPlan.policies());
    }

    // SplitFetcher validates this exact selection and skips enumeration only for a connector-declared EMPTY
    // (or an unsatisfiable scan constraint, which by itself proves nothing about the selected source).
    private static java.util.Optional<QualifiedTableName> emptyReadTarget(PlannedQuery plan) {
        var sources = plan.splitSources();
        if (sources.size() != 1) return java.util.Optional.empty();
        var source = sources.get(0);
        if (source.relationAuthority().relation().metadataKind().isPresent()) return java.util.Optional.empty();
        return source.readBinding().filter(binding ->
                binding.state() == org.pangrova.connector.api.enums.ReadSnapshotState.EMPTY
                        && (binding.physicalOwner().isPresent() || source.relationAuthority().empty().isPresent())
                        && binding.snapshotId().isEmpty())
                .map(ignored -> source.relationAuthority().base());
    }

    private static void bindProtectedExternalReads(QueryExecutionContext context, PlannedQuery protectedPlan) {
        var bindings = new java.util.LinkedHashMap<QualifiedTableName,
                org.pangrova.connector.api.metadata.table.ConnectorReadSelection>();
        for (var source : protectedPlan.splitSources()) {
            var selected = source.readBinding();
            if (selected.isPresent() && (org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot
                    .isExternalRead(selected.orElseThrow())
                    || org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery
                            .isExternalRead(selected.orElseThrow()))) {
                var table = source.relationAuthority().base();
                var binding = selected.orElseThrow();
                var previous = bindings.putIfAbsent(table, binding);
                if (previous != null && !previous.equals(binding)) {
                    throw new SecurityException("One external Iceberg table has unequal protected selections");
                }
            }
        }
        if (!bindings.isEmpty()) {
            var owner = context.stateMachine();
            if (context.session().queryAuthority().orElse(null) != owner.connectorAuthority()) {
                throw new SecurityException("Protected external read compilation does not own the original query");
            }
            owner.bindProtectedExternalReads(bindings);
        }
    }

    static Map<String, Long> mergeSnapshotOverrides(Map<String, Long> trusted, Map<String, Long> sql) {
        var merged = new java.util.HashMap<>(trusted);
        sql.forEach((source, snapshot) -> {
            Long existing = merged.putIfAbsent(source, snapshot);
            if (existing != null && !existing.equals(snapshot)) {
                throw new IllegalArgumentException("SQL cannot override an engine-pinned source snapshot");
            }
        });
        return Map.copyOf(merged);
    }

    private static void verifySnapshotReadFence(QuerySession session, PlannedQuery plan, SqlCompiler compiler) {
        session.snapshotReadFence().ifPresent(fence ->
                org.pangrova.coordinator.query.execution.split.RetainedScanEvidence.requirePlan(fence, plan, compiler));
    }

    @Override
    public String name() {
        return "compilation";
    }

    /**
     * A published snapshot may only replace source scans when the query is an
     * unfiltered, unmasked read of the current generation without a snapshot selector.
     */
    private static boolean rewriteIsProven(ProtectedPlan protectedPlan,
            Map<String, Long> overrides, QuerySession session) {
        return protectedPlan.policies().isEmpty() && overrides.isEmpty()
                && session.sourceSnapshots().isEmpty() && session.sourceIncrementalRanges().isEmpty();
    }
}
