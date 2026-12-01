package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.coordinator.query.execution.dispatch.MaterializationInsertAdmission;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.authority.MaterializationScanScope;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.ExecutionRequest;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationPlanAdmissionStore;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.query.api.session.QuerySession;

import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiPredicate;
import java.util.function.Function;

/** Original exact retained Iceberg admission, shared by the qualified FULL and private affected-key cohorts. */
final class MaterializationRetainedAdmission implements MaterializationInsertAdmission {
    record RuntimeAuthority(MaterializationPlanAdmissionStore store,
            Function<String, ExecutionAnchor> currentAnchor, BiPredicate<String, Long> durablyCurrent) {
        RuntimeAuthority {
            java.util.Objects.requireNonNull(store, "store");
            java.util.Objects.requireNonNull(currentAnchor, "currentAnchor");
            java.util.Objects.requireNonNull(durablyCurrent, "durablyCurrent");
        }
    }

    private final CatalogRegistry catalogs;
    private final RuntimeAuthority runtime;
    private final ExecutionRequest request;
    private final ExecutionAnchor owner;
    private final PinnedSource target;
    private final SourceProvider provider;
    private final Optional<MaterializationAdmissionEvidence.BaseRead> base;
    private final Map<String, QuerySession.RetainedReadSelection> reads;

    private MaterializationRetainedAdmission(CatalogRegistry catalogs, RuntimeAuthority runtime,
            ExecutionRequest request, QuerySession requester, PinnedSource target, SourceProvider provider,
            Optional<MaterializationAdmissionEvidence.BaseRead> base) {
        this.catalogs = catalogs;
        this.runtime = runtime;
        this.request = request;
        this.target = target;
        this.provider = provider;
        this.base = base;
        owner = runtime.currentAnchor().apply(request.attempt().fence().executionAnchor());
        requireCurrent();
        var input = new MaterializationAdmissionEvidence.RetainedInput(catalogs, requester, provider, target, base);
        reads = MaterializationAdmissionEvidence.qualifyReads(
                request.attempt(), request.plan().orElseThrow(), owner, input).reads();
        requireCurrent();
    }

    /** Legacy numeric tokens use the existing route; an exact token never silently falls back. */
    static Optional<MaterializationRetainedAdmission> selectFull(ExecutionRequest request, QuerySession requester,
            CatalogRegistry catalogs, RuntimeAuthority runtime) {
        var exact = request.attempt().sourceVector().snapshots().entrySet().stream().filter(entry ->
                catalogs.getCatalog(entry.getKey().catalog()).getMaterializationSourceProvider()
                        .filter(p -> p.recognizesExactReadToken(entry.getValue())).isPresent()).toList();
        if (exact.isEmpty()) return Optional.empty();
        if (runtime == null || exact.size() != 1 || request.attempt().sourceVector().snapshots().size() != 1
                || request.attempt().refreshKind() != RefreshKind.FULL || request.heldSources().size() != 1) {
            throw MaterializationException.capabilityUnavailable(
                    "Exact retained materialization supports only qualified FULL");
        }
        requireDefiner(request, requester);
        var selected = exact.get(0);
        var held = request.heldSources().get(0);
        if (!held.source().equals(selected.getKey()) || !held.snapshot().equals(selected.getValue())
                || !"iceberg".equals(held.source().connectorId())) {
            throw MaterializationException.capabilityUnavailable(
                    "Qualified FULL requires its actual exact SDK source hold");
        }
        var provider = catalogs.getCatalog(held.source().catalog()).getMaterializationSourceProvider().orElseThrow();
        return Optional.of(new MaterializationRetainedAdmission(catalogs, runtime, request, requester, held,
                provider, Optional.empty()));
    }

    /** Unregistered private affected-key cohort. The production CTAS route still only calls selectFull. */
    static MaterializationRetainedAdmission qualifyAffectedKey(ExecutionRequest request, QuerySession requester,
            CatalogRegistry catalogs, RuntimeAuthority runtime, MaterializationAdmissionEvidence.BaseRead base) {
        requireAffectedRequest(request, requester, runtime);
        requireDefiner(request, requester);
        var selected = request.attempt().sourceVector().snapshots().entrySet().iterator().next();
        var provider = catalogs.getCatalog(selected.getKey().catalog())
                .getMaterializationSourceProvider().orElseThrow();
        if (!"iceberg".equals(selected.getKey().connectorId())
                || !provider.recognizesExactReadToken(selected.getValue())
                || !provider.recognizesExactReadToken(base.before().snapshot())
                || !provider.recognizesExactReadToken(base.physical().snapshot())) {
            throw MaterializationException.capabilityUnavailable("Affected-key requires original exact SDK tokens");
        }
        var target = request.heldSources().stream().filter(held -> held.source().equals(selected.getKey())
                && held.snapshot().equals(selected.getValue())).findFirst().orElseThrow(() ->
                MaterializationException.capabilityUnavailable("Affected-key target hold is absent"));
        var remaining = new ArrayList<>(request.heldSources());
        if (!remaining.remove(target) || !remaining.remove(base.before()) || !remaining.remove(base.physical())
                || !remaining.isEmpty()) {
            throw MaterializationException.capabilityUnavailable(
                    "Affected-key requires the actual target, before and physical base holds");
        }
        return new MaterializationRetainedAdmission(catalogs, runtime, request, requester, target,
                provider, Optional.of(base));
    }

    private static void requireAffectedRequest(ExecutionRequest request, QuerySession requester,
            RuntimeAuthority runtime) {
        if (runtime == null || request.attempt().refreshKind() != RefreshKind.INCREMENTAL_AFFECTED_KEY
                || request.attempt().sourceVector().snapshots().size() != 1
                || !requester.internalMaterializationExecution() || requester.queryAuthority().isEmpty()
                || requester.snapshotReadFence().isPresent()) {
            throw MaterializationException.capabilityUnavailable(
                    "Exact affected-key admission requires one retained source and its internal query operation");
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

    Map<String, Long> selectors() {
        var selected = new java.util.HashMap<String, Long>();
        reads.forEach((name, read) -> selected.put(name, read.snapshot()));
        return Map.copyOf(selected);
    }

    @Override
    public Prepared prepare(QuerySession session, PlannedQuery protectedInsert, SqlCompiler compiler) {
        requireCurrent();
        if (!session.internalMaterializationExecution() || session.queryAuthority().isEmpty()
                || session.snapshotReadFence().isPresent() || session.stageImportWrite().isPresent()
                || session.sqlSessionAdmission().isPresent() || !session.sourceIncrementalRanges().isEmpty()
                || !session.queryId().equals(owner.executionId()) || !session.sourceSnapshots().equals(selectors())
                || session.userIdentity() == null
                || !request.attempt().definer().name().equals(session.userIdentity().principal())) {
            throw MaterializationException.fenceRejected(
                    "Qualified retained protected INSERT differs from its original owner");
        }
        var fence = RetainedScanEvidence.captureInsertInput(reads, protectedInsert, compiler);
        var input = new MaterializationAdmissionEvidence.ProtectedInput(catalogs, session,
                new MaterializationAdmissionEvidence.SnapshotInput(fence, protectedInsert, compiler),
                provider, target, base);
        return (handle, issued, authorization) -> {
            requireCurrent();
            var value = MaterializationAdmissionEvidence.capture(request.attempt(), request.plan().orElseThrow(), owner,
                    input, new MaterializationAdmissionEvidence.AllocatedOutput(handle, issued, authorization));
            if (runtime.store().admit(value) != MaterializationPlanAdmissionStore.Outcome.ADMITTED) {
                throw MaterializationException.fenceRejected(
                        "Original materialization admission is history, not a new dispatch");
            }
            requireCurrent();
            return new MaterializationScanScope(value.attempt().value(), owner.executionId(), target.tenant(),
                    request.attempt().definer().name(), request.attempt().candidateTable().qualifiedName(),
                    value.output().handleSha256(), new org.pangrova.protocol.rest.task.ExecutionOwnerIdentity(
                            owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken()),
                    request.attempt().fence().controlEpoch(), fence);
        };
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
