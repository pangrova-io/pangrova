package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.deadline.StageTaskDeadline;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleEvidence;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShuffleRegistration;
import org.pangrova.shuffle.api.ShuffleServerEndpoint;
import org.pangrova.shuffle.api.ShuffleServiceAddress;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;
import org.pangrova.shuffle.api.coordinator.RecoveredShuffleRoutes;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence.Allocation;
import org.pangrova.shuffle.api.descriptor.ShuffleProviderDescriptor;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LiveQueryResultRecoveryPreparationTest {
    private static final RecoveredShuffleRoutes ROUTES = new RecoveredShuffleRoutes(
            new ShuffleServiceAddress("control", 1443, "control-tls"),
            List.of(new ShuffleServerEndpoint("data", 2443, 0, 1, "data-tls")));

    @Test
    void freshPlanAndPoliciesCanPrepareOnlyTheAlreadyPublishedOriginalInput() throws Exception {
        var graph = UnissuedQueryResultFrontierTest.frozenResult();
        var retry = UnissuedQueryResultFrontierTest.admission();
        var edge = graph.transfers().get(0);
        int stage = edge.upstreamStageId();
        var source = "lake.raw.source";
        var selected = new SnapshotReadFence(source, 17, "original", "1".repeat(64), "2".repeat(64));
        var observedPolicy = Map.of(source, PolicySnapshot.empty());
        var original = LiveQueryRecoveryCheckpoint.capture(UUID.randomUUID(), selected, graph, observedPolicy);
        var issued = OriginalQueryIssuedProducersTest.issued(retry.queryId(), stage, "producer", 0, 3, true);
        var originalOwner = new ShuffleExecutionOwner("leader", "incarnation", 4);
        var successor = new ShuffleExecutionOwner("successor", "replacement", 5);
        var request = new ShuffleRegistration(retry.queryId(), stage, 1, 0, false, 3, 1,
                ShuffleProducerSetChecksum.forContiguousPartitions(retry.queryId(), stage, 3, 1));
        var allocation = new Allocation("registered-original", ShuffleProviderDescriptor.of("pangrova", 1,
                new byte[] {1}));
        var record = LiveQueryShuffleWitness.registered(graph.sha256(), request, allocation, originalOwner);
        var finalization = receipt(record, "a".repeat(64));
        var slot = new AtomicReference<ShuffleEvidence>();
        new OriginalQueryShuffleJournal((s, epoch, registration, committed) -> {
            slot.set(new ShuffleEvidence(registration, committed));
            return true;
        }).recordPublication(record.finalized(originalOwner, finalization, new byte[] {1}));
        var checkpoint = new Checkpoint(original.admissionEvent(), original.encode(),
                Map.of(new ShuffleAttempt(stage, 3), slot.get()), List.of(issued), RecoveredTaskDrainOutcome.CONFIRMED);
        var current = new AtomicReference<>(finalization);
        var observations = new AtomicInteger();
        var provider = (RecoverableShuffleControl) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {RecoverableShuffleControl.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("originalReadRoutes")) {
                        assertThat(arguments).containsExactly(allocation, 1);
                        return ROUTES;
                    }
                    assertThat(method.getName()).isEqualTo("observeFinalized");
                    assertThat(arguments[2]).isEqualTo(allocation);
                    assertThat(arguments[3]).isEqualTo(originalOwner);
                    assertThat(arguments[4]).isEqualTo(successor);
                    observations.incrementAndGet();
                    return current.get();
                });
        var newSource = new SnapshotReadFence(source, 18, "latest", "1".repeat(64), "2".repeat(64));
        assertThatThrownBy(() -> LiveQueryResultRecoveryPreparation.prepare(
                retry, checkpoint, graph, newSource, observedPolicy, successor, provider))
                .hasMessageContaining("original protected plan");
        assertThat(observations.get()).isZero();
        var prepared = LiveQueryResultRecoveryPreparation.prepare(
                retry, checkpoint, graph, selected, observedPolicy, successor, provider);
        assertThat(prepared.frontier().terminal().stageId()).isEqualTo(edge.downstreamStageId());
        assertThat(prepared.frontier().inputs())
                .containsExactly(new UnissuedQueryResultFrontier.OriginalInput(edge, finalization));
        assertThat(prepared.routes()).containsExactlyEntriesOf(Map.of(edge.exchangeId(), ROUTES));
        assertThat(observations.get()).isOne();
        requireBoundOriginalOutput(retry, checkpoint, prepared, finalization, successor);

        current.set(receipt(record, "d".repeat(64)));
        assertThatThrownBy(() -> LiveQueryResultRecoveryPreparation.prepare(
                retry, checkpoint, graph, selected, observedPolicy, successor, provider))
                .hasMessageContaining("content differs");
    }

    @Test
    void coalescedProducerRosterAndLogicalShuffleWidthAreIndependentlyFrozen() throws Exception {
        var graph = UnissuedQueryResultFrontierTest.frozenResult();
        var retry = UnissuedQueryResultFrontierTest.admission();
        int stage = graph.transfers().get(0).upstreamStageId();
        String source = "lake.raw.source";
        var selected = new SnapshotReadFence(source, 17, "original", "1".repeat(64), "2".repeat(64));
        var original = LiveQueryRecoveryCheckpoint.capture(
                UUID.randomUUID(), selected, graph, Map.of(source, PolicySnapshot.empty()));
        var issued = OriginalQueryIssuedProducersTest.issued(retry.queryId(), stage, "coalesced", 0, 3, true);
        var originalOwner = new ShuffleExecutionOwner("leader", "incarnation", 4);
        byte[] roster = ShuffleProducerSetChecksum.forContiguousPartitions(retry.queryId(), stage, 3, 1);
        var registration = new ShuffleRegistration(retry.queryId(), stage, 4, 0, false, 3, 1, roster);
        var allocation = new Allocation("original-coalesced", ShuffleProviderDescriptor.of("pangrova", 1,
                new byte[] {1}));
        var witness = LiveQueryShuffleWitness.registered(graph.sha256(), registration, allocation, originalOwner);
        var receipt = adaptiveReceipt(witness, "a".repeat(64));
        var slot = new AtomicReference<ShuffleEvidence>();
        new OriginalQueryShuffleJournal((s, epoch, registered, committed) -> {
            slot.set(new ShuffleEvidence(registered, committed));
            return true;
        }).recordPublication(witness.finalized(originalOwner, receipt, new byte[] {1}));
        var checkpoint = new Checkpoint(original.admissionEvent(), original.encode(),
                Map.of(new ShuffleAttempt(stage, 3), slot.get()), List.of(issued), RecoveredTaskDrainOutcome.CONFIRMED);
        var cohort = OriginalQueryIssuedProducers.require(retry.queryId(), stage, checkpoint.originalIssuances());
        assertThat(cohort.count()).isEqualTo(1);

        var stored = OriginalQueryShuffleReplay.require(checkpoint, original, retry.queryId(), cohort, 4);
        assertThat(stored.registration().partitionCount()).isEqualTo(4);
        stored.requireRecoveredReceipt(receipt);
        assertThatThrownBy(() -> OriginalQueryShuffleReplay.require(
                checkpoint, original, retry.queryId(), cohort, 1)).hasMessageContaining("original producer attempt");
        assertThatThrownBy(() -> stored.requireRecoveredReceipt(adaptiveReceipt(witness, "e".repeat(64))))
                .hasMessageContaining("content differs");
    }

    private static ShuffleCommitReceipt adaptiveReceipt(LiveQueryShuffleWitness witness, String firstRange) {
        var split = new ShuffleCommitReceipt.Partition(1, 16, 2, "c".repeat(64), List.of(
                new ShuffleCommitReceipt.ReadRange(0, 1, 8, 1, firstRange),
                new ShuffleCommitReceipt.ReadRange(1, 2, 8, 1, "b".repeat(64))));
        var empty = new ShuffleCommitReceipt.Partition(-1, 0, 0, "d".repeat(64));
        return new ShuffleCommitReceipt(witness.publication(), 1, witness.producerSetSha256(),
                Map.of(0, split, 1, empty, 2, empty, 3, empty));
    }

    private static void requireBoundOriginalOutput(LiveQueryRecoveryAdmission retry, Checkpoint checkpoint,
            LiveQueryResultRecoveryPreparation.VerifiedInputs verified, ShuffleCommitReceipt finalized,
            ShuffleExecutionOwner successor) {
        var frontier = verified.frontier();
        var journal = (LiveReadCheckpointJournal) Proxy.newProxyInstance(
                LiveQueryResultRecoveryPreparationTest.class.getClassLoader(),
                new Class<?>[] {LiveReadCheckpointJournal.class}, (proxy, method, args) -> {
                    throw new AssertionError("Validation alone must never enter the journal");
                });
        var claim = new ExecutionAnchor(retry.queryId(), successor.ownerId(), successor.ownerIncarnation(),
                successor.fencingToken(), Instant.EPOCH, Instant.EPOCH.plusSeconds(60));
        var session = org.pangrova.coordinator.testinfra.SourceFreeQueryFixture.session("sql")
                .withQueryId(retry.queryId()).withTenantId(retry.tenant());
        var request = new QueryAcceptanceRequest(
                session.userIdentity().principal(), "e".repeat(64), retry.requestFingerprint());
        var gate = new OriginalResultIssuanceGate(
                journal, claim, retry.tenant(), request, checkpoint, verified, session);
        assertThat(gate.ownsExecution(claim)).isTrue();
        assertThat(gate.ownsExecution(new ExecutionAnchor(retry.queryId(), successor.ownerId(), "another-process",
                successor.fencingToken(), Instant.EPOCH, Instant.EPOCH.plusSeconds(60)))).isFalse();
        var dag = gate.originalResultDag();
        assertThat(dag.stageEdges()).isEmpty();
        assertThat(dag.stageEntities()).hasSize(1);
        var originalResult = dag.stageEntities().get(0);
        assertThat(originalResult.stageId()).isEqualTo(frontier.terminal().stageId());
        assertThat(originalResult.retryPolicy().canRetry(0)).isFalse();
        var grant = StageResourceGrant.newBuilder().setNativeMemoryBytes(1024).setCpuSlots(1).build();
        var workerDeadline = new StageTaskDeadline(90_000, Instant.EPOCH);
        var physical = gate.preparePartition(0, grant, workerDeadline, Instant.EPOCH);
        gate.requireCompleteCohort(List.of(physical));
        assertThat(physical.taskRequest().getAttempt().getPlanEpoch()).isEqualTo(1);
        assertThat(physical.taskRequest().getDeadlineEpochMs()).isEqualTo(60_000);
        assertThat(physical.taskRequest().getSecurity().getPrincipal()).isEqualTo(request.principal());
        assertThatThrownBy(() -> gate.preparePartition(0, grant, workerDeadline, claim.expiresAt()))
                .hasMessageContaining("lease expired");
        var bindings = gate.originalPartitionInputs(0);
        var original = bindings.get(0).getExternal();
        assertThat(original.hasReadCapability()).isFalse();
        assertThat(original.getExecutionOwner().getFencingToken()).isEqualTo(successor.fencingToken());
        assertThat(original.getShuffleId()).isEqualTo(finalized.publication().allocationId());
        assertThatThrownBy(() -> gate.originalPartitionInputs(1)).hasMessageContaining("outside published Shuffle");
        assertThatThrownBy(() -> gate.requireCompleteCohort(List.of()))
                .hasMessageContaining("every original result partition");
        assertThatThrownBy(() -> gate.requireBoundResult(physical))
                .hasMessageContaining("current Worker control identity");
        var controlled = physical.taskRequest().toBuilder();
        var attempt = controlled.getAttemptBuilder();
        attempt.setExecutionOwner(physical.taskRequest().getExchangeInputs(0).getExternal().getExecutionOwner())
                .setControlEpoch(1).setWorkerExecutionIdentity(
                        org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                                .setAdmissionDomainId(UUID.randomUUID().toString())
                                .setIncarnationId(UUID.randomUUID().toString()));
        assertThatThrownBy(() -> gate.requireBoundResult(SubmitTaskRequest.from(controlled.build())))
                .hasMessageContaining("bounded Worker read capability");
        var intent = gate.readIntent(List.of(SubmitTaskRequest.from(controlled.build())));
        assertThat(intent.covers(attempt.build(), original.getShuffleId(), 60_000)).isTrue();
        assertThat(intent.covers(attempt.build(), original.getShuffleId(), 60_001)).isFalse();
        assertThat(intent.covers(attempt.build(), "other-allocation", 60_000)).isFalse();
        var wrongWorker = attempt.clone();
        wrongWorker.getWorkerExecutionIdentityBuilder().setIncarnationId(UUID.randomUUID().toString());
        assertThat(intent.covers(wrongWorker.build(), original.getShuffleId(), 60_000)).isFalse();
        controlled.addBuildKeyOrdinals(0);
        assertThatThrownBy(() -> gate.requireResult(SubmitTaskRequest.from(controlled.build())))
                .hasMessageContaining("source-free original result");
        var nativeTask = physical.taskRequest().toBuilder();
        var bound = nativeTask.getExchangeInputsBuilder(0).getExternalBuilder();
        bound.setSourcePartitionStart(1);
        assertThatThrownBy(() -> gate.requireResult(SubmitTaskRequest.from(nativeTask.build())))
                .hasMessageContaining("original Shuffle binding");
        bound.setSourcePartitionStart(0);
        bound.getEndpointsBuilder(0).setTlsIdentity("different-tls");
        assertThatThrownBy(() -> gate.requireResult(SubmitTaskRequest.from(nativeTask.build())))
                .hasMessageContaining("original Shuffle binding");
        bound.getEndpointsBuilder(0).setTlsIdentity(ROUTES.data().get(0).tlsIdentity());
        bound.getPublicationsBuilder(0)
                .setManifestSha256(ByteString.copyFrom(new byte[32]));
        assertThatThrownBy(() -> gate.requireResult(SubmitTaskRequest.from(nativeTask.build())))
                .hasMessageContaining("original Shuffle binding");
    }

    private static ShuffleCommitReceipt receipt(LiveQueryShuffleWitness original, String manifest) {
        return new ShuffleCommitReceipt(original.publication(), original.producerCount(), original.producerSetSha256(),
                Map.of(0, new ShuffleCommitReceipt.Partition(0, 16, 1, manifest)));
    }
}
