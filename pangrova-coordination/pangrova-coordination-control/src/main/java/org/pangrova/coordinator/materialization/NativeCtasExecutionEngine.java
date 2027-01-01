package org.pangrova.coordinator.materialization;

import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import java.util.Locale;
import java.util.Map;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.coordinator.query.execution.dispatch.task.CtasTask;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.RefreshPlan;
import org.pangrova.materialization.api.port.ExecutionEngine;
import org.pangrova.materialization.api.port.ExecutionRequest;
import org.pangrova.materialization.api.port.ExecutionResult;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.CommitEvidence;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.security.api.identity.UserIdentity;

/**
 * Native CTAS execution adapter for one coordinator command.
 *
 * <p>The adapter writes only the reserved candidate table under the internal
 * schema, waits until the native commit has completed, and then reads the exact
 * commit evidence captured from the durable write journal. It never exposes
 * rows to the kernel.</p>
 */
public final class NativeCtasExecutionEngine implements ExecutionEngine {

    private final StatementExecutionContext context;
    private final CatalogRegistry catalogs;
    private final CtasTask ctas;
    private final NativeMaterializationCommits commits;
    private final java.util.function.Supplier<org.pangrova.planner.analysis.SqlCompiler> compiler;
    private final MaterializationRetainedAdmission.RuntimeAuthority admissionAuthority;

    /**
     * Creates a native CTAS execution engine for one statement.
     *
     * @param context statement execution context
     * @param catalogs connector catalog registry
     * @param ctas native CTAS task
     * @param commits original Native publication captures
     */
    public NativeCtasExecutionEngine(StatementExecutionContext context, CatalogRegistry catalogs,
            CtasTask ctas, NativeMaterializationCommits commits,
            java.util.function.Supplier<org.pangrova.planner.analysis.SqlCompiler> compiler) {
        this(context, catalogs, ctas, commits, compiler, null);
    }

    NativeCtasExecutionEngine(StatementExecutionContext context, CatalogRegistry catalogs,
            CtasTask ctas, NativeMaterializationCommits commits,
            java.util.function.Supplier<org.pangrova.planner.analysis.SqlCompiler> compiler,
            MaterializationRetainedAdmission.RuntimeAuthority admissionAuthority) {
        this.context = context;
        this.catalogs = catalogs;
        this.ctas = ctas;
        this.commits = commits;
        this.compiler = compiler;
        this.admissionAuthority = admissionAuthority;
    }

    @Override
    public ExecutionResult execute(ExecutionRequest request) {
        Instant now = Instant.now();
        requireOriginalCapability(request, now);
        // Revalidate durable attempts as well as newly planned definitions before any Native dispatch.
        request.attempt().sourceVector().snapshots().forEach((source, snapshot) -> {
            if (snapshot.isEmptySource()) {
                requireEmptyHold(request, source, snapshot);
            } else {
                MaterializationSourceReadAdmission.requireSource(source, snapshot);
            }
        });
        String queryId = request.attempt().fence().executionAnchor();
        if (!queryId.equals(context.queryId())) {
            throw MaterializationException.fenceRejected(
                    "materialization attempt anchor " + queryId + " does not own this query");
        }
        String catalog = request.attempt().candidateTable().catalog();
        var qualified = MaterializationRetainedAdmission.selectForCtas(
                request, context.queryId(), context.session(), catalogs, admissionAuthority);
        if (qualified.isEmpty()) {
            request.attempt().sourceVector().snapshots().forEach((source, snapshot) -> {
                if (!snapshot.isEmptySource()) {
                    MaterializationSourceReadAdmission.requireNumericCtas(source, snapshot);
                }
            });
        }
        StatementExecutionContext scoped = scopedContext(request, qualified);
        RefreshPlan plan = request.plan().orElseThrow(() -> MaterializationException.requestRejected(
                "materialization execution requires a resolved refresh plan"));
        Statement parsed = compiler.get().parseToAst(plan.canonicalSql());
        if (!(parsed instanceof Query) && !(parsed instanceof org.pangrova.parser.api.ast.SetQuery)) {
            throw MaterializationException.invalidDefinition(
                    "materialization definition must be a query: " + request.attempt().object().canonicalName());
        }
        // Compilation/planning can outlast the initial authority. Re-check immediately
        // before the first catalog effect; a rejected command must not create a schema.
        requireOriginalCapability(request, Instant.now());
        ensureInternalSchema(catalog);
        QueryStateMachine state = context.stateMachine();
        state.deferTerminalUntilControlPlaneResult();
        var statement = new CreateTableAsSelectStatement(candidateIdentifier(request), false, parsed);
        if (qualified.isPresent()) {
            ctas.executeMaterialization(statement, scoped, qualified.orElseThrow());
        } else {
            ctas.execute(statement, scoped);
        }
        QueryState completion = state.nativeWriteCompletionReady()
                .getNow(QueryState.FAILED);
        if (completion != QueryState.FINISHED) {
            throw new IllegalStateException(
                    "native materialization did not commit before publication: " + completion);
        }
        return new ExecutionResult(readEvidence(request, catalog),
                java.util.OptionalLong.empty(), context.queryId());
    }

    /** The original issuer takes these fields from one fenced reservation, not from user options. */
    static void requireOriginalCapability(ExecutionRequest request, Instant now) {
        var permit = request.capability();
        var attempt = request.attempt();
        permit.requireValidAt(now);
        permit.requireCandidate(attempt.candidateTable());
        if (now.isBefore(permit.issuedAt()) || permit.issuedAt().isBefore(attempt.createdAt())
                || permit.expiresAt().isAfter(attempt.fence().leaseExpiresAt())
                || !permit.object().equals(attempt.object()) || !permit.incarnation().equals(attempt.incarnation())
                || permit.definitionRevision() != attempt.definitionRevision()
                || !permit.attempt().equals(attempt.id())
                || !permit.definer().equals(attempt.definer())
                || !permit.definer().equals(request.definition().definer())
                || permit.controlEpoch() != attempt.fence().controlEpoch()
                || !permit.sourceVectorHash().equals(attempt.sourceVector().canonicalHash())) {
            throw MaterializationException.writeCapabilityInvalid(
                    "Native CTAS capability differs from its original reservation");
        }
    }

    /**
     * Binds the attempt's pinned source vector into the execution session.
     *
     * <p>The session carries only trusted selectors derived from the planned
     * source vector and the resolved refresh plan: exact snapshots for
     * sources read in full or recomputed partition-by-partition and
     * {@code (from, to]} ranges for sources read as an append stream. Client
     * session properties can never reach these maps: the converter strips both
     * selector prefixes before binding.</p>
     */
    StatementExecutionContext scopedContext(ExecutionRequest request,
            java.util.Optional<MaterializationRetainedAdmission> qualified) {
        Map<SourceRef, ChangeSetPlan> changeSets = request.plan()
                .map(RefreshPlan::changeSets).orElse(Map.of());
        UserIdentity definer = new UserIdentity(request.definition().definer().name(),
                request.definition().definerGroups(), Map.of(), Instant.now());
        QuerySession session = CoordinatorMaterializationPlanner.withDefinitionProperties(
                context.session().withUserIdentity(definer).withInternalMaterializationExecution(),
                request.definition().sessionProperties());
        if (qualified.isPresent()) {
            return new StatementExecutionContext(context.stateMachine(), context.queryId(),
                    qualified.orElseThrow().bindReadSession(session));
        }
        requireQualifiedSelection(changeSets);
        var selection = exactSnapshots(request, rangedSources(changeSets));
        var ranges = incrementalRanges(changeSets);
        session = session.withSourceSelection(selection);
        if (!ranges.isEmpty()) {
            session = session.withSourceIncrementalRanges(ranges);
        }
        return new StatementExecutionContext(context.stateMachine(), context.queryId(), session);
    }

    /** Inventory of scan semantics; a logical key replacement is never an append fragment scan. */
    static boolean usesAppendRange(ChangeSetMode mode) {
        return switch (mode) {
            case APPEND_ONLY -> true;
            case PARTITION_REPLACE, AFFECTED_KEY, CDC -> false;
        };
    }

    private static void requireQualifiedSelection(Map<SourceRef, ChangeSetPlan> changeSets) {
        if (changeSets.values().stream().anyMatch(plan -> plan.mode() == ChangeSetMode.AFFECTED_KEY
                || plan.mode() == ChangeSetMode.CDC)) {
            // Existing Native selectors transport numeric snapshots only. Do not strip the
            // private exact physical token or substitute a latest/numeric source identity.
            throw MaterializationException.capabilityUnavailable(
                    "Keyed refresh Native target snapshot authority is not qualified");
        }
    }

    private static java.util.Set<SourceRef> rangedSources(
            Map<SourceRef, ChangeSetPlan> changeSets) {
        java.util.Set<SourceRef> ranged = new java.util.LinkedHashSet<>();
        for (Map.Entry<SourceRef, ChangeSetPlan> entry : changeSets.entrySet()) {
            if (usesAppendRange(entry.getValue().mode())) {
                ranged.add(entry.getKey());
            }
        }
        return ranged;
    }

    private static void requireEmptyHold(ExecutionRequest request, SourceRef source, SourceSnapshotRef snapshot) {
        MaterializationSourceReadAdmission.emptyIdentity(source, snapshot);
        if (request.attempt().refreshKind() != org.pangrova.materialization.api.enums.RefreshKind.FULL
                || request.retainedRead().isPresent()
                || request.heldSources().stream().filter(pin -> pin.source().equals(source)
                        && pin.snapshot().equals(snapshot)).count() != 1) {
            throw MaterializationException.capabilityUnavailable(
                    "Native materialization requires an exact empty-source selection for " + source.canonicalName());
        }
    }

    private QuerySession.SourceSelection exactSnapshots(ExecutionRequest request,
            java.util.Set<SourceRef> rangedSources) {
        Map<String, Long> snapshots = new LinkedHashMap<>();
        Map<String, String> empty = new LinkedHashMap<>();
        for (Map.Entry<SourceRef, SourceSnapshotRef> entry
                : request.attempt().sourceVector().snapshots().entrySet()) {
            SourceRef source = entry.getKey();
            if (rangedSources.contains(source)) {
                continue;
            }
            requireOwningProvider(source);
            String key = PlanningSnapshotSelectors.tableKey(
                    source.catalog(), source.schema(), source.table());
            if (entry.getValue().isEmptySource()) {
                if (empty.putIfAbsent(key, MaterializationSourceReadAdmission.emptyIdentity(
                        source, entry.getValue())) != null) {
                    throw MaterializationException.evidenceMismatch("Duplicate empty source " + key);
                }
                continue;
            }
            long snapshot = MaterializationSourceReadAdmission.requireNumericCtas(source, entry.getValue());
            Long previous = snapshots.putIfAbsent(key, snapshot);
            if (previous != null && previous != snapshot) {
                throw MaterializationException.capabilityUnavailable(
                        "conflicting planned snapshots for " + source.canonicalName());
            }
        }
        return new QuerySession.SourceSelection(snapshots, Map.of(), empty);
    }

    private Map<String, SnapshotRange> incrementalRanges(Map<SourceRef, ChangeSetPlan> changeSets) {
        Map<String, SnapshotRange> ranges = new LinkedHashMap<>();
        for (Map.Entry<SourceRef, ChangeSetPlan> entry : changeSets.entrySet()) {
            SourceRef source = entry.getKey();
            ChangeSetPlan changeSet = entry.getValue();
            long from = MaterializationSourceReadAdmission.requireNumericCtas(source, changeSet.fromSnapshot());
            long to = MaterializationSourceReadAdmission.requireNumericCtas(source, changeSet.toSnapshot());
            if (!changeSet.source().equals(source)) {
                throw MaterializationException.capabilityUnavailable(
                        "change set does not belong to " + source.canonicalName());
            }
            if (!usesAppendRange(changeSet.mode())) {
                // Replacement strategies recompute from the exact complete target
                // snapshot. An append range would omit unchanged contributing rows.
                continue;
            }
            requireOwningProvider(source);
            SnapshotRange range;
            try {
                range = new SnapshotRange(from, to);
            } catch (IllegalArgumentException invalid) {
                throw MaterializationException.capabilityUnavailable(
                        "source " + source.canonicalName()
                                + " has an invalid snapshot interval: " + from + ".." + to, invalid);
            }
            String key = PlanningSnapshotSelectors.tableKey(
                    source.catalog(), source.schema(), source.table());
            SnapshotRange previous = ranges.putIfAbsent(key, range);
            if (previous != null && !previous.equals(range)) {
                throw MaterializationException.capabilityUnavailable(
                        "conflicting planned ranges for " + source.canonicalName());
            }
        }
        return ranges;
    }

    private void requireOwningProvider(SourceRef source) {
        String providerId = catalogs.getCatalog(source.catalog()).getDescriptor().provider()
                .toLowerCase(Locale.ROOT);
        if (!providerId.equals(source.connectorId())) {
            throw MaterializationException.capabilityUnavailable(
                    "source " + source.canonicalName() + " connector " + source.connectorId()
                            + " does not own catalog " + source.catalog() + " (" + providerId + ")");
        }
    }

    private void ensureInternalSchema(String catalog) {
        ConnectorSession session = org.pangrova.coordinator.query.session.SessionContextConverter
                .toConnectorSession(context.session(), catalog, InternalNamespace.SCHEMA_NAME);
        var metadata = catalogs.getCatalog(catalog).getMetadata(session);
        if (!metadata.listSchemaNames(session).contains(InternalNamespace.SCHEMA_NAME)) {
            metadata.createSchema(session, InternalNamespace.SCHEMA_NAME, Map.of());
        }
    }

    private static Identifier candidateIdentifier(ExecutionRequest request) {
        return new Identifier(List.of(
                request.attempt().candidateTable().catalog(),
                request.attempt().candidateTable().schema(),
                request.attempt().candidateTable().table()));
    }

    private CommitEvidence readEvidence(ExecutionRequest request, String catalog) {
        var capture = commits.capture(context.queryId()).orElseThrow(() -> MaterializationException.evidenceMismatch(
                "native commit capture is missing for query " + context.queryId()));
        if (!capture.belongsTo(request.attempt())) {
            throw MaterializationException.evidenceMismatch("native commit does not match the reserved candidate");
        }
        return capture.evidence(catalogProviderId(catalog));
    }

    private String catalogProviderId(String catalog) {
        return catalogs.getCatalog(catalog).getDescriptor().provider().toLowerCase(Locale.ROOT);
    }
}
