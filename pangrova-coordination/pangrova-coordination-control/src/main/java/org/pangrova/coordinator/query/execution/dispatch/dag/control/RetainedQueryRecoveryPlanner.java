package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.execution.split.StageSplitSource.ExchangeStage;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.FragmentedPlan;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShuffleHandle;
import org.pangrova.shuffle.api.ShuffleLifecycleManager;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence.Allocation;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/** Ties the authenticated replay, authoritative journal and the ordinary protected compiler together. */
@Internal
public final class RetainedQueryRecoveryPlanner {
    private RetainedQueryRecoveryPlanner() { }

    /** Protected compilation inputs needed to verify the retained stage graph. */
    public record Compilation(QuerySession session, SqlCompiler compiler, PlannedQuery compiledPlan,
            List<String> preOptColumnNames, Map<String, PolicySnapshot> observedPolicies) {
        public Compilation {
            preOptColumnNames = List.copyOf(preOptColumnNames);
            observedPolicies = Map.copyOf(observedPolicies);
        }
    }

    /** The source-free output and its matching durable issuance gate; no dispatch or repository changes yet. */
    public record Prepared(AuthorizedStageGraph.SerializedStage result, OriginalResultIssuanceGate issuance,
            VerifiedInputs inputs) {}

    /** Evidence for authorizing exchange consumers, never a new source stage. */
    public record VerifiedInputs(List<org.pangrova.planner.analysis.SplitSourceDescriptor> sources,
            QuerySession session, String planSha256, List<ExchangeStage> producers) {
        public VerifiedInputs {
            sources = List.copyOf(sources);
            producers = List.copyOf(producers);
            if (sources.size() > 1 && producers.size() != sources.size()) {
                throw new SecurityException("Incomplete exchange source mapping");
            }
        }
    }

    /** Recompiles the exact retained input and checks the existing provider publication without granting execution. */
    public static Optional<Prepared> prepare(ExecutionAnchor claim, OrdinaryQueryRetry retry,
            LiveReadCheckpointJournal journal, CatalogRegistry catalogs, RecoverableShuffleControl provider,
            Function<SnapshotReadFence, Compilation> recompile,
            Function<Compilation, FragmentedPlan> fragment) throws IOException {
        return prepareResult(claim, retry, journal, catalogs, provider, recompile, fragment, null);
    }

    /** Rechecks the frozen input and binds the exact provider receipt produced by this compute pass. */
    public static Optional<Prepared> prepareResult(ExecutionAnchor claim, OrdinaryQueryRetry retry,
            LiveReadCheckpointJournal journal, CatalogRegistry catalogs, RecoverableShuffleControl provider,
            Function<SnapshotReadFence, Compilation> recompile,
            Function<Compilation, FragmentedPlan> fragment, ShuffleCommitReceipt sameOwnerCompute)
            throws IOException {
        var execution = observeOriginal(claim, retry, journal, catalogs, recompile, fragment, true);
        if (execution.isEmpty()) {
            return Optional.empty();
        }
        var original = execution.orElseThrow();
        var verified = LiveQueryResultRecoveryPreparation.prepare(original.admission(), original.checkpoint(),
                original.graph(), original.exactInputs(), original.fresh().observedPolicies(), original.owner(),
                provider, sameOwnerCompute);
        var issuance = new OriginalResultIssuanceGate(journal, claim, original.admission().tenant(), retry.request(),
                original.checkpoint(), verified, original.fresh().session());
        return Optional.of(new Prepared(verified.frontier().terminal(), issuance, original.inputs()));
    }

    /** Uses the same original protected recompile; reserves a plan but never dispatches or issues a grant. */
    public static Optional<PreparedAdaptive> prepareAdaptive(ExecutionAnchor claim, OrdinaryQueryRetry retry,
            LiveReadCheckpointJournal journal, CatalogRegistry catalogs, RecoverableShuffleControl provider,
            Function<SnapshotReadFence, Compilation> recompile,
            Function<Compilation, FragmentedPlan> fragment) throws IOException {
        var execution = observeOriginal(claim, retry, journal, catalogs, recompile, fragment, false);
        if (execution.isEmpty()) {
            return Optional.empty();
        }
        var original = execution.orElseThrow();
        var optimizer = original.frozen().adaptivePolicy();
        if (!optimizer.enabled()) {
            return Optional.empty();
        }
        var issued = original.checkpoint().originalIssuances().stream().map(task -> task.stageId())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        try {
            UnissuedAdaptiveQuerySuffix.select(original.graph(), issued);
        } catch (IllegalArgumentException unsupportedShape) {
            return Optional.empty();
        }
        var observed = AdaptiveQueryRecoveryPreparation.observe(original.admission(), original.checkpoint(),
                original.graph(), original.exactInputs(), original.fresh().observedPolicies(), original.owner(),
                provider);
        if (observed.proposeLayout(optimizer).consumers().isEmpty()) {
            return Optional.empty();
        }
        String tenant = original.admission().tenant();
        var already = journal.reopenOriginalAdaptiveLayout(claim, tenant, retry.request());
        var decision = already.isPresent() ? AdaptiveComputeLayoutDecision.decode(already.orElseThrow())
                : AdaptiveComputeLayoutDecision.propose(observed, optimizer);
        decision.requireSameObservation(observed, optimizer);
        var tasks = new OriginalAdaptiveComputeTasks(observed, decision, optimizer, original.fresh().session(),
                retry.request(), claim);
        byte[] bytes = decision.encode();
        if (!journal.reserveOriginalAdaptiveLayout(claim, tenant, retry.request(), original.checkpoint(), bytes)) {
            throw new IOException("Original adaptive reservation was not confirmed under the active claim");
        }
        return Optional.of(new PreparedAdaptive(tasks, journal, claim, tenant, retry.request(),
                original.checkpoint(), decision.graphSha256(), bytes, original.inputs()));
    }

    /** Opaque qualified pieces of the original computation; no source/table writer is exposed. */
    public static final class PreparedAdaptive {
        private final OriginalAdaptiveComputeTasks tasks;
        private final LiveReadCheckpointJournal journal;
        private final ExecutionAnchor claim;
        private final String tenant;
        private final org.pangrova.query.api.journal.QueryAcceptanceRequest retry;
        private final LiveReadCheckpointJournal.Checkpoint checkpoint;
        private final String graphSha256;
        private final byte[] layout;
        private final VerifiedInputs inputs;

        public VerifiedInputs inputs() { return inputs; }

        private PreparedAdaptive(OriginalAdaptiveComputeTasks tasks, LiveReadCheckpointJournal journal,
                ExecutionAnchor claim, String tenant, org.pangrova.query.api.journal.QueryAcceptanceRequest retry,
                LiveReadCheckpointJournal.Checkpoint checkpoint, String graphSha256, byte[] layout, VerifiedInputs inputs) {
            this.inputs = inputs;
            this.tasks = tasks;
            this.journal = journal;
            this.claim = claim;
            this.tenant = tenant;
            this.retry = retry;
            this.checkpoint = checkpoint;
            this.graphSha256 = graphSha256;
            this.layout = layout.clone();
        }

        /** Registers only the observed gather through the same installed authority as its recovery reads. */
        public RegisteredAdaptiveCompute register(RecoverableShuffleControl provider) throws IOException {
            if (!(provider instanceof ShuffleLifecycleManager lifecycle)) {
                throw new IllegalArgumentException("Adaptive recovery requires the installed Shuffle lifecycle");
            }
            var observer = new OriginalAdaptiveShuffleEvidence(journal, claim, tenant, retry, graphSha256,
                    layout, registration());
            String executionId = claim.executionId();
            provider.bindDurableEvidence(executionId, observer);
            boolean registered = false;
            try {
                ShuffleHandle handle = lifecycle.registerShuffle(registration());
                Allocation allocation = observer.originalAllocation();
                var gate = issuance(allocation, handle);
                registered = true;
                return new RegisteredAdaptiveCompute(handle, allocation, gate,
                        () -> provider.releaseEvidence(executionId, observer));
            } finally {
                if (!registered) {
                    provider.releaseEvidence(executionId, observer);
                }
            }
        }

        public String tenant() { return tenant; }

        /** Renewal may change lease times but not the exact original recovery owner. */
        public boolean ownsExecution(ExecutionAnchor current) {
            return claim.executionId().equals(current.executionId()) && claim.ownerId().equals(current.ownerId())
                    && claim.ownerIncarnation().equals(current.ownerIncarnation())
                    && claim.fencingToken() == current.fencingToken();
        }

        public org.pangrova.execution.authority.StageExecutionContext.Live execution() {
            return tasks.execution();
        }

        /** Keeps the authorized result as a dependent stage, not an implicitly dispatchable result. */
        public org.pangrova.coordinator.query.stage.StageDAG originalAdaptiveDag() {
            return tasks.originalAdaptiveDag();
        }

        public long partitionWork(int partition) { return tasks.partitionWork(partition); }

        public org.pangrova.shuffle.api.ShuffleRegistration registration() { return tasks.registration(); }

        public org.pangrova.protocol.rest.task.SubmitTaskRequest request(int partition,
                org.pangrova.protocol.v2.StageResourceGrant resources,
                org.pangrova.execution.api.deadline.StageTaskDeadline deadline, java.time.Instant now,
                org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence.Allocation allocation,
                org.pangrova.shuffle.api.ShuffleHandle handle) {
            return tasks.preparePartition(partition, resources, deadline, now, allocation, handle);
        }

        public OriginalAdaptiveComputeIssuanceGate issuance(
                org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence.Allocation allocation,
                org.pangrova.shuffle.api.ShuffleHandle handle) throws IOException {
            return new OriginalAdaptiveComputeIssuanceGate(journal, claim, tenant, retry, checkpoint, layout,
                    tasks.registrationEvidence(allocation, handle), registration().planEpoch(),
                    registration().expectedProducerCount());
        }
    }

    /** Keeps the exact provider observer bound through publication; closing never removes Shuffle data. */
    public record RegisteredAdaptiveCompute(ShuffleHandle handle, Allocation allocation,
            OriginalAdaptiveComputeIssuanceGate issuance, Runnable release) implements AutoCloseable {
        @Override
        public void close() {
            release.run();
        }
    }

    private record Original(LiveQueryRecoveryAdmission admission, LiveReadCheckpointJournal.Checkpoint checkpoint,
            LiveQueryRecoveryCheckpoint frozen, Compilation fresh, AuthorizedStageGraph graph,
            SnapshotReadFence exactInputs, ShuffleExecutionOwner owner, FragmentedPlan fragments) {
        VerifiedInputs inputs() {
            var sources = fresh.compiledPlan().splitSources();
            if (sources.size() < 2) {
                return new VerifiedInputs(sources, fresh.session(), exactInputs.planSha256(), List.of());
            }
            // Binding follows the retained graph, never the order in which producers happened to finish.
            var dag = StageDAG.fromFragmentedPlan(fragments);
            var stages = new HashMap<org.pangrova.connector.api.metadata.SelectedTableRead, ExchangeStage>();
            for (var node : dag.stages()) {
                var scans = node.stagePlan().requireLiveFragment().prepareSplitSources();
                if (dag.edges().getOrDefault(node.stageId(), List.of()).isEmpty()) {
                    if (scans.descriptors().size() != 1 || stages.size() >= 16
                            || stages.putIfAbsent(scans.descriptors().get(0).relationAuthority().selected().orElseThrow(),
                                    ExchangeStage.from(node.stageId(), dag)) != null) {
                        throw new SecurityException("Incomplete original exchange producer");
                    }
                } else if (!scans.descriptors().isEmpty()) {
                    throw new SecurityException("Original consumer cannot restart a scan");
                }
                scans.requireCurrent();
            }
            var producers = sources.stream().map(scan -> java.util.Objects.requireNonNull(
                    stages.remove(scan.relationAuthority().selected().orElseThrow()), "Missing original source")).toList();
            if (!stages.isEmpty()) throw new SecurityException("Unexpected original producer");
            return new VerifiedInputs(sources, fresh.session(), exactInputs.planSha256(), producers);
        }
    }

    private static Optional<Original> observeOriginal(ExecutionAnchor claim, OrdinaryQueryRetry retry,
            LiveReadCheckpointJournal journal, CatalogRegistry catalogs,
            Function<SnapshotReadFence, Compilation> recompile,
            Function<Compilation, FragmentedPlan> fragment, boolean resultFrontier) throws IOException {
        var admission = LiveQueryRecoveryAdmission.fromAuthorizedObservation(retry, claim.executionId());
        var stored = resultFrontier ? journal.observeOriginalResultFrontier(claim, admission.tenant(), retry.request())
                : journal.observeLiveReadCheckpoint(claim, admission.tenant(), retry.request());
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
        if (!fragments.runtimeFilters().isEmpty()) {
            return Optional.empty();
        }
        var graph = AuthorizedStageGraph.compile(fragments, fresh.compiler(), fresh.preOptColumnNames(),
                StageTerminalPurpose.QUERY_RESULT);
        deployments.values().forEach(RetainedCatalogDeployment::verifyCurrent);
        var owner = new ShuffleExecutionOwner(claim.ownerId(), claim.ownerIncarnation(), claim.fencingToken());
        return Optional.of(new Original(admission, observed, frozen, fresh, graph, exact, owner, fragments));
    }
}
