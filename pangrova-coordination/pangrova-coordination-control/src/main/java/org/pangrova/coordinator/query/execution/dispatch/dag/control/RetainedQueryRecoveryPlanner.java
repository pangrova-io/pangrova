package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.phase.QueryExecutionContext;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.FragmentedPlan;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;

import java.io.IOException;
import java.util.HashMap;
import java.util.Optional;
import java.util.function.Function;

/** Ties the authenticated replay, authoritative journal and the ordinary protected compiler together. */
@Internal
public final class RetainedQueryRecoveryPlanner {
    private RetainedQueryRecoveryPlanner() { }

    /** The source-free output and its matching durable issuance gate; no dispatch or repository changes yet. */
    public record Prepared(AuthorizedStageGraph.SerializedStage result, OriginalResultIssuanceGate issuance) {}

    /** Recompiles the exact retained input and checks the existing provider publication without granting execution. */
    public static Optional<Prepared> prepare(ExecutionAnchor claim, OrdinaryQueryRetry retry,
            LiveReadCheckpointJournal journal, CatalogRegistry catalogs, RecoverableShuffleControl provider,
            Function<SnapshotReadFence, QueryExecutionContext> recompile,
            Function<QueryExecutionContext, FragmentedPlan> fragment) throws IOException {
        var admission = LiveQueryRecoveryAdmission.fromAuthorizedObservation(retry, claim.executionId());
        var stored = journal.observeLiveReadCheckpoint(claim, admission.tenant(), retry.request());
        if (stored.isEmpty() || stored.orElseThrow().observedDrain() != RecoveredTaskDrainOutcome.CONFIRMED) {
            return Optional.empty();
        }
        var observed = stored.orElseThrow();
        var frozen = LiveQueryRecoveryCheckpoint.decode(observed.bytes());
        var fresh = recompile.apply(frozen.input());
        var deployments = new HashMap<String, RetainedCatalogDeployment>();
        var exact = RetainedScanEvidence.captureQueryInput(fresh.compiledPlan(), fresh.compiler(), scan ->
                deployments.computeIfAbsent(scan.catalogName(), name ->
                        RetainedCatalogDeployment.open(catalogs, name, admission.tenant())).fingerprint());
        var fragments = fragment.apply(fresh);
        if (!fragments.runtimeFilters().isEmpty()) return Optional.empty();
        var graph = AuthorizedStageGraph.compile(fragments, fresh.compiler(), fresh.preOptColumnNames(),
                StageTerminalPurpose.QUERY_RESULT);
        deployments.values().forEach(RetainedCatalogDeployment::verifyCurrent);
        var owner = new ShuffleExecutionOwner(claim.ownerId(), claim.ownerIncarnation(), claim.fencingToken());
        var verified = LiveQueryResultRecoveryPreparation.prepare(
                admission, observed, graph, exact, fresh.observedPolicies(), owner, provider);
        var issuance = new OriginalResultIssuanceGate(
                journal, claim, admission.tenant(), retry.request(), observed, verified, fresh.session());
        return Optional.of(new Prepared(verified.frontier().terminal(), issuance));
    }
}
