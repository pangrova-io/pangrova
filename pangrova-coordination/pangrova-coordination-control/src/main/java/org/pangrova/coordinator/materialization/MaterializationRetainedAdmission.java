package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.enums.PlanAdmissionOutcome;
import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.coordinator.query.execution.dispatch.MaterializationInsertAdmission;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.api.stage.MaterializationReadScope;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.execution.authority.MaterializationScanScope;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.refresh.RefreshContext;
import org.pangrova.materialization.extension.MaterializationExtensionRegistry;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.ExecutionRequest;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationPlanAdmissionStore;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.query.api.session.QuerySession;

import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiPredicate;
import java.util.function.Function;

/** Original exact retained Iceberg admission, shared by the qualified FULL and private incremental cohorts. */
final class MaterializationRetainedAdmission implements MaterializationInsertAdmission {
    record RuntimeAuthority(MaterializationPlanAdmissionStore store, MaterializationRetainedReadHoldStore holds,
            NativeMaterializationCommits commits, Function<GenerationId, Optional<Generation>> generation,
            Function<String, ExecutionAnchor> currentAnchor, BiPredicate<String, Long> durablyCurrent,
            MaterializationExtensionRegistry extensions, Function<QuerySession, SqlCompiler> definitionCompiler,
            AccessControl accessControl) {
        RuntimeAuthority {
            java.util.Objects.requireNonNull(store, "store");
            java.util.Objects.requireNonNull(holds, "holds");
            java.util.Objects.requireNonNull(commits, "commits");
            java.util.Objects.requireNonNull(generation, "generation");
            java.util.Objects.requireNonNull(currentAnchor, "currentAnchor");
            java.util.Objects.requireNonNull(durablyCurrent, "durablyCurrent");
            java.util.Objects.requireNonNull(extensions, "extensions");
            java.util.Objects.requireNonNull(definitionCompiler, "definitionCompiler");
            java.util.Objects.requireNonNull(accessControl, "accessControl");
        }
    }

    private final CatalogRegistry catalogs;
    private final RuntimeAuthority runtime;
    private final ExecutionRequest request;
    private final ExecutionAnchor owner;
    private final PinnedSource target;
    private final SourceProvider provider;
    private final Optional<MaterializationAdmissionEvidence.BaseRead> base;
    private final Optional<MaterializationRetainedReadHolds> roleHolds;
    private final MaterializationAdmissionEvidence.QualifiedReads qualified;

    private MaterializationRetainedAdmission(CatalogRegistry catalogs, RuntimeAuthority runtime,
            ExecutionRequest request, QuerySession requester, PinnedSource target, SourceProvider provider,
            Optional<MaterializationAdmissionEvidence.BaseRead> base,
            Optional<MaterializationRetainedReadHolds> roleHolds) {
        this.catalogs = catalogs;
        this.runtime = runtime;
        this.request = request;
        this.target = target;
        this.provider = provider;
        this.base = base;
        this.roleHolds = roleHolds;
        owner = runtime.currentAnchor().apply(request.attempt().fence().executionAnchor());
        requireCurrent();
        var input = new MaterializationAdmissionEvidence.RetainedInput(
                catalogs, requester, provider, target, base, roleHolds);
        qualified = MaterializationAdmissionEvidence.qualifyReads(
                request.attempt(), request.plan().orElseThrow(), owner, input);
        if (base.isPresent() && !MaterializationAdmissionEvidence.reopenPublishedBase(
                runtime.commits(), catalogs, requester, base.orElseThrow().generation())
                .equals(qualified.base().orElseThrow())) {
            throw MaterializationException.evidenceMismatch(
                    "Admitted base does not match the held physical generation");
        }
        requireCurrent();
    }

    /**
     * Enters the existing internal CTAS session only after the original attempt, its three durable holds,
     * its requesting definer and the live query owner have been positively confirmed. No grant is issued here.
     */
    static Optional<MaterializationRetainedAdmission> selectForCtas(ExecutionRequest request, String queryId,
            QuerySession requester, CatalogRegistry catalogs, RuntimeAuthority runtime) {
        var kind = request.attempt().refreshKind();
        if (kind == RefreshKind.INCREMENTAL_AFFECTED_KEY || kind == RefreshKind.INCREMENTAL_CDC) {
            return Optional.of(selectKeyed(request, queryId, requester, catalogs, runtime));
        }
        var requested = request.retainedRead();
        if (requested.isEmpty() || (kind != RefreshKind.INCREMENTAL_PARTITION_REPLACE
                && kind != RefreshKind.INCREMENTAL_APPEND_ONLY)) {
            return selectFull(request, requester, catalogs, runtime);
        }
        var attempt = request.attempt();
        requireDefiner(request, requester);
        if (runtime == null || !queryId.equals(attempt.fence().executionAnchor())
                || !queryId.equals(requester.queryId())
                || !attempt.object().tenant().value().equals(requester.tenantId())
                || !requester.userIdentity().groups().equals(request.definition().definerGroups())
                || !requester.sourceSnapshots().isEmpty() || !requester.sourceIncrementalRanges().isEmpty()
                || requester.snapshotReadFence().isPresent() || requester.stageImportWrite().isPresent()
                || requester.sqlSessionAdmission().isPresent()) {
            throw MaterializationException.fenceRejected("Interval requester differs from its original query");
        }
        var query = requester.queryAuthority().filter(value -> value.queryId().equals(queryId)).orElseThrow(() ->
                MaterializationException.fenceRejected("Original query owner is absent"));
        var recorded = runtime.holds().find(attempt.id()).filter(value ->
                requested.orElseThrow().equals(value.reservation()) && value.states().values().stream()
                        .allMatch(state -> state == RetainedReadHoldState.HELD)).orElseThrow(() ->
                MaterializationException.fenceRejected("Original interval holds are not confirmed"));
        var anchor = runtime.currentAnchor().apply(queryId);
        var owner = recorded.reservation().scope().owner();
        if (!queryId.equals(anchor.executionId()) || !owner.ownerId().equals(anchor.ownerId())
                || !owner.incarnation().equals(anchor.ownerIncarnation())
                || owner.fencingToken() != anchor.fencingToken()
                || !runtime.durablyCurrent().test(queryId, anchor.fencingToken())) {
            throw MaterializationException.fenceRejected("Original interval execution owner changed");
        }
        try (var permit = query.enterOperation()) {
            return Optional.of(qualifyInterval(request, requester,
                    catalogs, runtime, recorded.reservation()));
        }
    }

    private static MaterializationRetainedAdmission selectKeyed(ExecutionRequest request, String queryId,
            QuerySession requester, CatalogRegistry catalogs, RuntimeAuthority runtime) {
        var attempt = request.attempt();
        requireDefiner(request, requester);
        if (runtime == null || request.retainedRead().isPresent()
                || !queryId.equals(attempt.fence().executionAnchor()) || !queryId.equals(requester.queryId())
                || !attempt.object().tenant().value().equals(requester.tenantId())
                || !requester.userIdentity().groups().equals(request.definition().definerGroups())
                || !requester.sourceSnapshots().isEmpty() || !requester.sourceIncrementalRanges().isEmpty()
                || requester.snapshotReadFence().isPresent() || requester.stageImportWrite().isPresent()
                || requester.sqlSessionAdmission().isPresent()
                || attempt.sourceVector().snapshots().size() != 1 || attempt.baseGeneration().isEmpty()
                || request.plan().isEmpty() || request.plan().orElseThrow().changeSets().size() != 1) {
            throw MaterializationException.fenceRejected("Keyed requester differs from its original query");
        }
        var plan = request.plan().orElseThrow();
        var entry = attempt.sourceVector().snapshots().entrySet().iterator().next();
        var change = plan.changeSets().get(entry.getKey());
        var expectedMode = attempt.refreshKind() == RefreshKind.INCREMENTAL_CDC
                ? org.pangrova.connector.api.enums.ChangeSetMode.CDC
                : org.pangrova.connector.api.enums.ChangeSetMode.AFFECTED_KEY;
        if (change == null || change.mode() != expectedMode
                || !change.toSnapshot().equals(entry.getValue())) {
            throw MaterializationException.evidenceMismatch(
                    "Keyed change set differs from its original target");
        }
        var generation = runtime.generation().apply(attempt.baseGeneration().orElseThrow())
                .filter(value -> value.state() == org.pangrova.materialization.api.enums.GenerationState.PUBLISHED)
                .filter(value -> value.object().equals(attempt.object()))
                .filter(value -> value.incarnation().equals(attempt.incarnation()))
                .filter(value -> value.definitionRevision() == attempt.definitionRevision())
                .orElseThrow(() -> MaterializationException.evidenceMismatch(
                        "Keyed published base generation is absent"));
        var table = generation.physicalTable();
        var held = request.heldSources();
        var target = held.stream().filter(pin -> pin.source().equals(entry.getKey())
                && pin.snapshot().equals(entry.getValue())).toList();
        var before = held.stream().filter(pin -> pin.source().equals(entry.getKey())
                && pin.snapshot().equals(change.fromSnapshot())).toList();
        var physical = held.stream().filter(pin -> pin.tenant().equals(attempt.object().tenant().value())
                && pin.source().connectorId().equals(entry.getKey().connectorId())
                && pin.source().catalog().equals(table.catalog())
                && pin.source().schema().equals(table.schema())
                && pin.source().table().equals(table.table())).toList();
        if (target.size() != 1 || before.size() != 1 || physical.size() != 1) {
            throw MaterializationException.evidenceMismatch(
                    "Keyed requires its exact target, before and physical base holds");
        }
        var query = requester.queryAuthority().filter(value -> value.queryId().equals(queryId)).orElseThrow(() ->
                MaterializationException.fenceRejected("Original query owner is absent"));
        try (var permit = query.enterOperation()) {
            return qualifyKeyed(request, requester.withInternalMaterializationExecution(), catalogs, runtime,
                    new MaterializationAdmissionEvidence.BaseRead(
                            generation, physical.get(0), before.get(0)));
        }
    }

    /** Legacy numeric tokens use the existing route; an exact token never silently falls back. */
    static Optional<MaterializationRetainedAdmission> selectFull(ExecutionRequest request, QuerySession requester,
            CatalogRegistry catalogs, RuntimeAuthority runtime) {
        var exact = request.attempt().sourceVector().snapshots().entrySet().stream().filter(entry ->
                catalogs.getCatalog(entry.getKey().catalog()).getMaterializationSourceProvider()
                        .filter(p -> p.recognizesExactReadToken(entry.getValue())).isPresent()).toList();
        if (exact.isEmpty()) {
            if (request.retainedRead().isPresent()
                    || (runtime != null && runtime.holds().find(request.attempt().id()).isPresent())) {
                throw MaterializationException.capabilityUnavailable("Original retained FULL token is not recognized");
            }
            return Optional.empty();
        }
        if (runtime == null || exact.size() != 1 || request.attempt().sourceVector().snapshots().size() != 1
                || request.attempt().refreshKind() != RefreshKind.FULL || request.heldSources().size() != 1) {
            throw MaterializationException.capabilityUnavailable(
                    "Exact retained materialization supports only qualified FULL");
        }
        requireDefiner(request, requester);
        var selected = exact.get(0);
        var held = request.heldSources().get(0);
        if (!held.source().equals(selected.getKey()) || !held.snapshot().equals(selected.getValue())) {
            throw MaterializationException.capabilityUnavailable(
                    "Qualified FULL requires its actual exact SDK source hold");
        }
        var provider = catalogs.getCatalog(held.source().catalog()).getMaterializationSourceProvider().orElseThrow();
        MaterializationSourceReadAdmission.requireOriginalRetainedCtas(
                held.source(), held.snapshot(), provider);
        return Optional.of(new MaterializationRetainedAdmission(catalogs, runtime, request, requester, held,
                provider, Optional.empty(), requireOriginalFullHold(request, held, runtime)));
    }

    /** The role-owned FULL path requires its positively acquired durable set; ordinary pins are not reinterpreted. */
    private static Optional<MaterializationRetainedReadHolds> requireOriginalFullHold(ExecutionRequest request,
            PinnedSource held, RuntimeAuthority runtime) {
        var recorded = runtime.holds().find(request.attempt().id());
        if (recorded.isEmpty()) {
            if (request.retainedRead().isPresent()
                    || !request.attempt().id().value().toString().equals(held.pinOwner())) {
                throw MaterializationException.capabilityUnavailable("FULL source hold is not durably enrolled");
            }
            return Optional.empty();
        }
        var original = recorded.orElseThrow();
        var selection = original.reservation().selection(RetainedReadRole.TARGET);
        if (request.retainedRead().filter(original.reservation()::equals).isEmpty()
                || original.reservation().scope().kind() != RefreshKind.FULL
                || original.states().get(RetainedReadRole.TARGET)
                        != RetainedReadHoldState.HELD
                || !selection.expectedPin(original.reservation().scope()).equals(held)) {
            throw MaterializationException.capabilityUnavailable("FULL source differs from its original held target");
        }
        return Optional.of(original.reservation());
    }

    /** Private keyed cohort; production CTAS enters through selectKeyed. */
    static MaterializationRetainedAdmission qualifyKeyed(ExecutionRequest request, QuerySession requester,
            CatalogRegistry catalogs, RuntimeAuthority runtime, MaterializationAdmissionEvidence.BaseRead base) {
        requireKeyedRequest(request, requester, runtime);
        requireDefiner(request, requester);
        var selected = request.attempt().sourceVector().snapshots().entrySet().iterator().next();
        var provider = catalogs.getCatalog(selected.getKey().catalog())
                .getMaterializationSourceProvider().orElseThrow();
        MaterializationSourceReadAdmission.requireOriginalReadContract(selected.getKey(), provider);
        if (!provider.recognizesExactReadToken(selected.getValue())
                || !provider.recognizesExactReadToken(base.before().snapshot())
                || !provider.recognizesExactReadToken(base.physical().snapshot())) {
            throw MaterializationException.capabilityUnavailable("Keyed refresh requires original exact SDK tokens");
        }
        var target = request.heldSources().stream().filter(held -> held.source().equals(selected.getKey())
                && held.snapshot().equals(selected.getValue())).findFirst().orElseThrow(() ->
                MaterializationException.capabilityUnavailable("Keyed target hold is absent"));
        var remaining = new ArrayList<>(request.heldSources());
        if (!remaining.remove(target) || !remaining.remove(base.before()) || !remaining.remove(base.physical())
                || !remaining.isEmpty()) {
            throw MaterializationException.capabilityUnavailable(
                    "Keyed requires the actual target, before and physical base holds");
        }
        return new MaterializationRetainedAdmission(catalogs, runtime, request, requester, target,
                provider, Optional.of(base), Optional.empty());
    }

    /** Resolves the producing generation only inside the confirmed operation. */
    private static MaterializationRetainedAdmission qualifyInterval(ExecutionRequest request, QuerySession requester,
            CatalogRegistry catalogs, RuntimeAuthority runtime, MaterializationRetainedReadHolds reservation) {
        if (requester.internalMaterializationExecution() || requester.queryAuthority().isEmpty()
                || requester.snapshotReadFence().isPresent()
                || reservation.scope().kind() != request.attempt().refreshKind()) {
            throw MaterializationException.fenceRejected("Interval requires its confirmed internal execution");
        }
        var target = reservation.selection(RetainedReadRole.TARGET).expectedPin(reservation.scope());
        var provider = catalogs.getCatalog(target.source().catalog())
                .getMaterializationSourceProvider().orElseThrow();
        MaterializationSourceReadAdmission.requireOriginalReadContract(target.source(), provider);
        if (reservation.selections().stream().anyMatch(member ->
                !MaterializationSourceReadAdmission.supportsOriginalReadContract(member.source(), provider)
                        || !provider.recognizesExactReadToken(member.snapshot()))) {
            throw MaterializationException.capabilityUnavailable(
                    "Connector interval admission requires original exact SDK tokens");
        }
        var scope = reservation.scope();
        var reference = scope.base().orElseThrow();
        var generation = runtime.generation().apply(reference.generation())
                .filter(value -> value.producingAttempt().equals(reference.producingAttempt())).orElseThrow(() ->
                        MaterializationException.evidenceMismatch("Original retained base generation is absent"));
        var observed = PublishedMaterializationBaseRead.observe(generation, requester, catalogs, runtime.commits(),
                runtime.definitionCompiler(), runtime.accessControl());
        var physical = reservation.selection(RetainedReadRole.BASE_PHYSICAL);
        if (!physical.source().equals(observed.source()) || !observed.token().pinnable()
                || !physical.snapshot().connectorId().equals(observed.token().connectorId())
                || !physical.snapshot().snapshotToken().equals(observed.token().snapshotToken())
                || !physical.snapshot().hasSameShape(observed.token())
                || physical.selectedSnapshot() != observed.read().snapshotId().orElseThrow()
                || !physical.sourceIdentity().equals(observed.read().sourceIdentity())) {
            throw MaterializationException.evidenceMismatch(
                    "Original base hold differs from its protected logical read");
        }
        var base = new MaterializationAdmissionEvidence.BaseRead(generation,
                physical.expectedPin(scope),
                reservation.selection(RetainedReadRole.BEFORE).expectedPin(scope));
        return new MaterializationRetainedAdmission(catalogs, runtime, request,
                requester.withInternalMaterializationExecution(), target, provider, Optional.of(base),
                Optional.of(reservation));
    }

    private static void requireKeyedRequest(ExecutionRequest request, QuerySession requester,
            RuntimeAuthority runtime) {
        var kind = request.attempt().refreshKind();
        if (runtime == null
                || (kind != RefreshKind.INCREMENTAL_AFFECTED_KEY && kind != RefreshKind.INCREMENTAL_CDC)
                || request.attempt().sourceVector().snapshots().size() != 1
                || !requester.internalMaterializationExecution() || requester.queryAuthority().isEmpty()
                || requester.snapshotReadFence().isPresent()) {
            throw MaterializationException.capabilityUnavailable(
                    "Exact keyed admission requires one retained source and its internal query operation");
        }
    }

    private static void requireDefiner(ExecutionRequest request, QuerySession requester) {
        var attempt = request.attempt();
        if (requester.userIdentity() == null
                || !requester.userIdentity().principal().equals(attempt.requesting().name())
                || !attempt.requesting().equals(attempt.definer())
                || !attempt.definer().equals(request.definition().definer())) {
            throw MaterializationException.capabilityUnavailable(
                    "Qualified retained materialization requires the original requesting definer");
        }
    }

    /** Replace both selector sets with the exact members of this original protected execution. */
    QuerySession bindReadSession(QuerySession session) {
        return session.withSourceSnapshots(selectors()).withSourceIncrementalRanges(ranges());
    }

    Map<String, Long> selectors() {
        var selected = new java.util.HashMap<String, Long>();
        qualified.reads().forEach((name, read) -> {
            if (read instanceof MaterializationReadScope.SnapshotMember snapshot) {
                selected.put(name, snapshot.snapshot());
            }
        });
        return Map.copyOf(selected);
    }

    Map<String, SnapshotRange> ranges() {
        var selected = new java.util.HashMap<String, SnapshotRange>();
        qualified.reads().forEach((name, read) -> {
            if (read instanceof MaterializationReadScope.AppendMember append) {
                selected.put(name, new SnapshotRange(append.beforeSnapshot(), append.selected().snapshot()));
            }
        });
        return Map.copyOf(selected);
    }

    @Override
    public Prepared prepare(QuerySession session, PlannedQuery protectedInsert, SqlCompiler compiler) {
        requireCurrent();
        if (!session.internalMaterializationExecution() || session.queryAuthority().isEmpty()
                || session.snapshotReadFence().isPresent() || session.stageImportWrite().isPresent()
                || session.sqlSessionAdmission().isPresent() || !session.sourceIncrementalRanges().equals(ranges())
                || !session.queryId().equals(owner.executionId()) || !session.sourceSnapshots().equals(selectors())
                || session.userIdentity() == null
                || !request.attempt().definer().name().equals(session.userIdentity().principal())) {
            throw MaterializationException.fenceRejected(
                    "Qualified retained protected INSERT differs from its original owner");
        }
        if (qualified.interval().isPresent()) {
            var generation = base.orElseThrow().generation();
            var table = generation.physicalTable();
            var physical = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                    table.catalog(), table.schema(), table.table());
            var logical = org.pangrova.connector.api.metadata.table.QualifiedTableName.resolve(
                    generation.object().name().parts());
            if (!protectedInsert.physicalToLogicalDynamicTables().equals(Map.of(physical, logical))) {
                throw MaterializationException.fenceRejected("Retained base differs from its authorized logical read");
            }
            requireIntervalReplan(session);
        }
        var scope = RetainedScanEvidence.captureInsertInput(java.util.List.copyOf(qualified.reads().values()),
                protectedInsert, compiler);
        var input = new MaterializationAdmissionEvidence.ProtectedInput(catalogs, session,
                new MaterializationAdmissionEvidence.ReadInput(scope, protectedInsert, compiler),
                provider, target, base, roleHolds);
        return (handle, issued, authorization) -> {
            requireCurrent();
            if (qualified.interval().isPresent()) requireIntervalReplan(session);
            var value = MaterializationAdmissionEvidence.capture(request.attempt(), request.plan().orElseThrow(), owner,
                    input, new MaterializationAdmissionEvidence.AllocatedOutput(handle, issued, authorization));
            if (!value.connectorInterval().equals(qualified.interval().map(
                    MaterializationAdmissionEvidence.QualifiedInterval::evidence))) {
                throw MaterializationException.fenceRejected("Original verified connector interval changed");
            }
            if (runtime.store().admit(value) != PlanAdmissionOutcome.ADMITTED) {
                throw MaterializationException.fenceRejected(
                        "Original materialization admission is history, not a new dispatch");
            }
            requireCurrent();
            return new MaterializationScanScope(value.attempt().value(), owner.executionId(), target.tenant(),
                    request.attempt().definer().name(), request.attempt().candidateTable().qualifiedName(),
                    value.output().handleSha256(), new org.pangrova.protocol.rest.task.ExecutionOwnerIdentity(
                            owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken()),
                    request.attempt().fence().controlEpoch(), scope, appendAuthority());
        };
    }

    private Optional<MaterializationScanScope.AppendAuthority> appendAuthority() {
        var range = qualified.reads().values().stream()
                .filter(MaterializationReadScope.AppendMember.class::isInstance).findFirst();
        return range.map(member -> new MaterializationScanScope.AppendAuthority(member.name(),
                base.orElseThrow().before(), target, request.plan().orElseThrow().changeSets().get(target.source()),
                qualified.interval().orElseThrow().proof()));
    }

    /** Replan from the actual original definition and pinned target, including base-only refreshes. */
    private void requireIntervalReplan(QuerySession session) {
        var plan = request.plan().orElseThrow();
        var proof = qualified.interval().orElseThrow().proof();
        var previous = base.orElseThrow();
        var member = roleHolds.orElseThrow().selection(RetainedReadRole.TARGET);
        var key = member.readRelationKey().orElseThrow();
        var targetSession = session.withSourceIncrementalRanges(Map.of())
                .withSourceSnapshots(Map.of(key, member.selectedSnapshot()));
        var definitionCompiler = runtime.definitionCompiler().apply(targetSession);
        var security = new SecurityPolicyApplier(
                definitionCompiler, new AccessControlEnforcer(runtime.accessControl()),
                new ColumnMaskApplier(runtime.accessControl()),
                new RowFilterApplier(runtime.accessControl()));
        var authorized = security.applyPoliciesObserved(
                definitionCompiler.compileDefinitionQuery(request.definition().sql()), targetSession);
        if (authorized.policies().values().stream().anyMatch(policy -> policy.rowFilter().isPresent()
                || policy.columnMasks().values().stream().anyMatch(Optional::isPresent))) {
            throw MaterializationException.capabilityUnavailable(
                    "Connector interval definition has unqualified policy transforms");
        }
        var original = authorized.plan();
        var expected = QuerySession.SnapshotReadFence.forSources(Map.of(key,
                new QuerySession.RetainedReadSelection(member.selectedSnapshot(), member.sourceIdentity(),
                        member.identity().catalogSha256())),
                Sha256Digests.sha256Hex(original.serializeValidated(definitionCompiler)));
        RetainedScanEvidence.requirePlan(expected, original, definitionCompiler);
        if (!original.isResultCacheSafe()) {
            throw MaterializationException.capabilityUnavailable("Connector interval definition is not replay safe");
        }
        if (plan.kind() == RefreshKind.INCREMENTAL_APPEND_ONLY && !original.isAppendOnlyScanCompatible()) {
            throw MaterializationException.capabilityUnavailable(
                    "Append definition is not a replay-safe projection/filter");
        }
        var alignment = CoordinatorMaterializationPlanner.partitionAlignment(original);
        var context = new RefreshContext(request.definition(), Optional.of(previous.generation()),
                request.attempt().sourceVector(), request.attempt().candidateTable(),
                plan.changeSets(), Optional.of(proof), alignment, roleHolds.orElseThrow().scope().base());
        var strategy = runtime.extensions().strategy(plan.kind().strategyId());
        var replanned = strategy.plan(context);
        strategy.verify(replanned, proof);
        if (!replanned.equals(plan)) {
            throw MaterializationException.fenceRejected(
                    "Original connector interval strategy differs from exact replan");
        }
    }

    private void requireCurrent() {
        var live = runtime.currentAnchor().apply(owner.executionId());
        if (!live.executionId().equals(owner.executionId()) || !live.ownerId().equals(owner.ownerId())
                || !live.ownerIncarnation().equals(owner.ownerIncarnation())
                || live.fencingToken() != owner.fencingToken()
                || !runtime.durablyCurrent().test(owner.executionId(), owner.fencingToken())) {
            throw MaterializationException.fenceRejected(
                    "Original materialization execution owner is no longer current");
        }
    }
}
