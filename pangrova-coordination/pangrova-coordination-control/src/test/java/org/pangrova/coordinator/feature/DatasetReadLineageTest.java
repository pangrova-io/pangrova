package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.query.QueryManagerCollaborators;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.lineage.LineageBackend;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.testing.testkit.constants.TestObservability;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.testinfra.SourceFreeQueryFixture.withPolicies;

class DatasetReadLineageTest {
    @Test
    void directPhysicalPageRetainsItsActuallySelectedInputAtQueryTerminal() {
        var state = new QueryStateMachine();
        var split = DataSplit.newBuilder().setSourceId("lake.raw.frames")
                .setConnectorId("paimon").setSourceSnapshot("7").build();
        DatasetReadLineage.bindPhysical(state, TaskRequest.newBuilder().addSplits(split).build());
        terminal(state, new QueryLineageMetadata.Dataset("pangrova", "lake.raw.frames", List.of(),
                new SourceSnapshot("paimon", "7")));
    }

    @Test
    void materializedRangeRetainsLogicalDatasetAndOriginalManifestAtQueryTerminal() {
        var state = new QueryStateMachine();
        var key = new Key(new TrainingDatasetId("tenant", "lake", "ml", "training"), 3);
        String manifest = "a".repeat(64);
        DatasetReadLineage.bindMaterialized(state, key, manifest);
        terminal(state, new QueryLineageMetadata.Dataset("pangrova", "lake.ml.training", List.of(),
                new SourceSnapshot(null, manifest)));
    }

    @Test
    void ordinaryExternalMediaReadEmitsExactProofAndRangeIdentityWithoutRawCoordinates() {
        var key = new Key(new TrainingDatasetId("tenant", "lake", "ml", "training"), 3);
        var state = new QueryStateMachine();
        String manifest = "a".repeat(64);
        String root = "b".repeat(64);
        var next = mediaPart("second-camera", "label-from-caller", 9, (byte) 4);
        var prior = mediaPart("private-member", "request-label", 9, (byte) 3);
        var proved = List.of(next, prior);
        String identity = DatasetReadLineage.externalMediaIdentity(manifest, root, proved);
        assertThat(identity).startsWith("external-media-v1:" + manifest + ":" + root + ":")
                .doesNotContain("second-camera", "private-member", "request-label", "label-from-caller");
        assertThat(DatasetReadLineage.externalMediaIdentity(manifest, root, List.of(prior, next)))
                .isNotEqualTo(identity);
        assertThat(DatasetReadLineage.externalMediaIdentity(manifest, root, List.of(
                mediaPart("second-camera", "fresh-label", 9, (byte) 4), prior))).isEqualTo(identity);
        DatasetReadLineage.bindExternalMedia(state, key, manifest, root, proved);
        terminal(state, new QueryLineageMetadata.Dataset("pangrova", "lake.ml.training", List.of(),
                new SourceSnapshot(null, identity)));
    }

    private static DatasetExternalMediaWindowBatch.SelectedPart mediaPart(String member, String request,
            long offset, byte value) {
        byte[] bytes = {value};
        return new DatasetExternalMediaWindowBatch.SelectedPart(member, new DatasetExternalMediaWindowBatch.Part(
                request, offset, bytes.length, bytes, org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes),
                "complete"));
    }

    private static void terminal(QueryStateMachine state, QueryLineageMetadata.Dataset expected) {
        try (var dispatch = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING);
                var lineage = new LineageEventEmitter(new LineageBackend() {
                    @Override public void send(LineageEvent event) { }
                    @Override public void close() { }
                })) {
            var compiler = new SqlCompiler(new PangrovaPlanner(), new SubstraitConverter(),
                    new SubstraitPlanSerializer());
            var scheduler = new TaskScheduler(new LoadBalancedStrategy(), ignored -> Optional.empty());
            var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
            var dispatcher = new QueryDispatcher(withPolicies(QueryDispatcherContext.withDefaults(compiler,
                    null, null, null, dispatch, scheduler, workers, new CoordinatorTaskTracker(),
                    null, null, null, 0L)), null, null);
            var audit = QueryManagerCollaborators.audit(null, null, lineage, dispatcher, null);
            var fact = audit.terminalFact("read", state, QueryState.FINISHED);
            assertThat(fact.phase()).isEqualTo(LineageEventType.COMPLETE);
            assertThat(fact.lineage().inputs()).containsExactly(expected);
            assertThat(fact.lineage().outputs()).isEmpty();
            assertThat(audit.terminalFact("read", state, QueryState.FINISHED)).isSameAs(fact);
        }
    }
}
