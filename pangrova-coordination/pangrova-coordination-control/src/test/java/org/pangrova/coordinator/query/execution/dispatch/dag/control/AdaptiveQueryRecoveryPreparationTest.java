package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.coordinator.query.stage.ShuffleInputLayout;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleEvidence;
import org.pangrova.planner.adaptivequery.AdaptiveQueryConfig;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveLayoutHeader;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AdaptiveQueryRecoveryPreparationTest {
    @Test
    void frozenRecoveryDiscardsAnOversizedWholeCohortButKeepsTheExactLimit() throws Exception {
        int limit = org.pangrova.persistence.query.api.state.QueryStateJournal.MAX_TASK_ISSUANCE_BATCH;
        assertThat(layoutWithOneAdjacentMerge(limit + 1).consumers()).hasSize(limit);
        assertThat(layoutWithOneAdjacentMerge(limit + 2)).isEqualTo(ShuffleInputLayout.DEFAULT);
    }

    private static ShuffleInputLayout layoutWithOneAdjacentMerge(int width) throws Exception {
        var graph = UnissuedAdaptiveQuerySuffixTest.groupedQuery(width);
        var edge = graph.transfers().stream().filter(transfer -> transfer.partitionCount() == width)
                .findFirst().orElseThrow();
        var suffix = UnissuedAdaptiveQuerySuffix.select(graph, java.util.Set.of(edge.upstreamStageId()));
        var policy = AdaptiveQueryConfig.ENABLED;
        String digest = "a".repeat(64);
        var partitions = new java.util.HashMap<Integer, ShuffleCommitReceipt.Partition>();
        for (int id = 0; id < width; id++) {
            long bytes = id < 2 ? 1 : policy.targetPartitionBytes();
            partitions.put(id, new ShuffleCommitReceipt.Partition(0, bytes, 1, digest));
        }
        var publication = new org.pangrova.shuffle.api.ShufflePublication("test", edge.upstreamStageId(), 1,
                "original");
        var receipt = new ShuffleCommitReceipt(publication, 1, digest, partitions);
        return org.pangrova.coordinator.query.execution.dispatch.shuffle.AdaptiveShuffleInputs.proposeFromFrozen(
                suffix.compute(), Map.of(edge.exchangeId(), receipt), policy);
    }

    @Test
    void opensOnlyTheOriginalPublishedPredecessorAfterCheckingTheExactSuffixAndOwner() throws Exception {
        var graph = UnissuedAdaptiveQuerySuffixTest.groupedQuery();
        var retry = UnissuedQueryResultFrontierTest.admission();
        var edge = graph.transfers().stream().filter(transfer -> transfer.partitionCount() == 4)
                .findFirst().orElseThrow();
        int producerStage = edge.upstreamStageId();
        var exact = new SnapshotReadFence("lake.raw.source", 17, "original", "1".repeat(64), "2".repeat(64));
        var policies = Map.of(exact.source(), PolicySnapshot.empty());
        var frozen = LiveQueryRecoveryCheckpoint.capture(UUID.randomUUID(), exact, graph, policies,
                AdaptiveQueryConfig.ENABLED);
        var task = OriginalQueryIssuedProducersTest.issued(retry.queryId(), producerStage, "old", 0, 3, true);
        var old = new ShuffleExecutionOwner("leader", "incarnation", 4);
        var current = new ShuffleExecutionOwner("successor", "new", 5);
        var registration = new ShuffleRegistration(retry.queryId(), producerStage, 4, 0, false, 3, 1,
                ShuffleProducerSetChecksum.forContiguousPartitions(retry.queryId(), producerStage, 3, 1));
        var allocation = new Allocation("old-adaptive-input", ShuffleProviderDescriptor.of("pangrova", 1,
                new byte[] {1}));
        var witness = LiveQueryShuffleWitness.registered(graph.sha256(), registration, allocation, old);
        var empty = new ShuffleCommitReceipt.Partition(-1, 0, 0, "a".repeat(64));
        var completed = new ShuffleCommitReceipt(witness.publication(), 1, witness.producerSetSha256(),
                Map.of(0, new ShuffleCommitReceipt.Partition(0, 16, 1, "b".repeat(64)),
                        1, empty, 2, empty, 3, empty));
        var evidence = new AtomicReference<ShuffleEvidence>();
        var originalCommit = witness.finalized(old, completed, new byte[] {1});
        new OriginalQueryShuffleJournal((stage, epoch, registered, finalized) -> {
            evidence.set(new ShuffleEvidence(registered, finalized));
            return true;
        }).recordPublication(originalCommit);
        assertThat(LiveQueryRecoveryCheckpoint.decode(frozen.encode()).adaptivePolicy())
                .isEqualTo(AdaptiveQueryConfig.ENABLED);
        var predecessor = new ShuffleAttempt(producerStage, 3);
        var checkpoint = new Checkpoint(frozen.admissionEvent(), frozen.encode(),
                Map.of(predecessor, evidence.get()), List.of(task), RecoveredTaskDrainOutcome.CONFIRMED);
        var reads = new AtomicInteger();
        var routes = new RecoveredShuffleRoutes(new ShuffleServiceAddress("control", 1443, "control-tls"),
                List.of(new ShuffleServerEndpoint("data", 2443, 0, 4, "data-tls")));
        var provider = (RecoverableShuffleControl) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {RecoverableShuffleControl.class}, (proxy, method, args) -> {
                    if (method.getName().equals("originalReadRoutes")) {
                        assertThat(args).containsExactly(allocation, 4);
                        return routes;
                    }
                    assertThat(method.getName()).isEqualTo("observeFinalized");
                    assertThat(args[2]).isEqualTo(allocation);
                    assertThat(args[3]).isEqualTo(old);
                    assertThat(args[4]).isEqualTo(current);
                    reads.incrementAndGet();
                    return completed;
                });

        assertThatThrownBy(() -> AdaptiveQueryRecoveryPreparation.observe(
                retry, checkpoint, graph, exact, policies, old, provider)).hasMessageContaining("issuing fence");
        var registeredCompute = new ShuffleAttempt(edge.downstreamStageId(), 1);
        var changed = new Checkpoint(frozen.admissionEvent(), frozen.encode(),
                Map.of(predecessor, evidence.get(), registeredCompute, evidence.get()),
                List.of(task), RecoveredTaskDrainOutcome.CONFIRMED);
        assertThatThrownBy(() -> AdaptiveQueryRecoveryPreparation.observe(
                retry, changed, graph, exact, policies, current, provider))
                .hasMessageContaining("outgoing allocation");
        assertThat(reads.get()).isZero();

        var candidate = AdaptiveQueryRecoveryPreparation.observe(
                retry, checkpoint, graph, exact, policies, current, provider);
        assertThat(candidate.suffix().compute().stageId()).isEqualTo(edge.downstreamStageId());
        assertThat(candidate.inputs()).containsExactly(new AdaptiveQueryRecoveryPreparation.Input(
                edge, completed, routes, originalCommit.contentSha256(), originalCommit.wireSha256()));
        assertThat(reads.get()).isOne();
        assertThat(candidate.proposeLayout(AdaptiveQueryConfig.DISABLED)).isEqualTo(ShuffleInputLayout.DEFAULT);
        var layout = candidate.proposeLayout(AdaptiveQueryConfig.ENABLED);
        assertThat(layout.originalCount()).isEqualTo(4);
        assertThat(layout.consumers()).singleElement().satisfies(consumer -> {
            assertThat(consumer.partitions().startInclusive()).isZero();
            assertThat(consumer.partitions().endExclusive()).isEqualTo(4);
            assertThat(consumer.partitions().totalBytes()).isEqualTo(16);
        });
        assertFrozenLayout(candidate);
        var saved = AdaptiveComputeLayoutDecision.propose(candidate, AdaptiveQueryConfig.ENABLED);
        var original = AdaptiveComputeLayoutDecision.decode(saved.encode());
        var physical = candidate.bindInputs(original, AdaptiveQueryConfig.ENABLED, current);
        assertThat(physical).singleElement().satisfies(inputs -> assertThat(inputs).singleElement().satisfies(input -> {
            assertThat(input.getExchangeId()).isEqualTo(edge.exchangeId());
            var external = input.getExternal();
            assertThat(external.getShuffleId()).isEqualTo(allocation.shuffleId());
            assertThat(external.getExecutionOwner().getFencingToken()).isEqualTo(current.fencingToken());
            assertThat(external.getPublicationsCount()).isEqualTo(4);
            assertThat(external.hasReadCapability()).isFalse();
        }));
        assertThat(reads.get()).isOne();
        assertNativeComputeRequest(candidate, original, retry, current);
    }

    private static void assertNativeComputeRequest(AdaptiveQueryRecoveryPreparation.Observed candidate,
            AdaptiveComputeLayoutDecision layout, LiveQueryRecoveryAdmission retry, ShuffleExecutionOwner owner)
            throws Exception {
        var now = java.time.Instant.now();
        var claim = new org.pangrova.execution.api.ownership.ExecutionAnchor(retry.queryId(), owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken(), now, now.plusSeconds(30));
        var request = new org.pangrova.query.api.journal.QueryAcceptanceRequest(
                "reader", "e".repeat(64), retry.requestFingerprint());
        var session = new org.pangrova.query.api.session.QuerySession(retry.queryId(), Map.of(),
                new org.pangrova.security.api.identity.UserIdentity("reader", java.util.Set.of(), Map.of(), now),
                retry.tenant(), java.util.Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new org.pangrova.query.api.session.QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()),
                Map.of(), false, java.util.OptionalLong.empty(), java.util.Optional.empty(),
                java.util.Optional.empty(), java.util.Optional.empty());
        var tasks = new OriginalAdaptiveComputeTasks(candidate, layout, AdaptiveQueryConfig.ENABLED,
                session, request, claim);
        var registration = tasks.registration();
        assertThat(registration.numPartitions()).isOne();
        assertThat(registration.expectedProducerCount()).isOne();
        assertThat(tasks.partitionWork(0)).isEqualTo(16);
        var dag = tasks.originalAdaptiveDag();
        int computeId = candidate.suffix().compute().stageId();
        int resultId = candidate.suffix().output().stageId();
        assertThat(dag.stageEntities()).hasSize(2).allSatisfy(stage -> assertThat(stage.retryPolicy())
                .isEqualTo(org.pangrova.query.api.stage.StageRetryPolicy.NO_RETRY));
        assertThat(dag.findStageNode(computeId).parallelism()).isEqualTo(4);
        assertThat(dag.findStage(computeId).physicalTaskCount()).isOne();
        assertThat(dag.edges()).containsOnlyKeys(resultId);
        assertThat(dag.edges().get(resultId)).containsExactly(computeId);
        assertThat(dag.outgoingEdges(computeId)).singleElement().satisfies(edge ->
                assertThat(edge.downstreamStageId()).isEqualTo(resultId));
        var egress = new Allocation("new-only-gather", ShuffleProviderDescriptor.of("pangrova", 1, new byte[] {2}));
        var capability = new org.pangrova.shuffle.api.ShuffleAccess(new byte[] {1}, now.plusSeconds(60).toEpochMilli());
        var handle = new org.pangrova.shuffle.api.ShuffleHandle(egress.shuffleId(),
                List.of(new ShuffleServerEndpoint("producer", 2443, 0, 1, "producer-tls")),
                new ShuffleServiceAddress("control", 1443, "control-tls"), capability, capability, capability, capability,
                1, registration.expectedProducerSetChecksum());
        assertThat(new String(tasks.registrationEvidence(egress, handle), java.nio.charset.StandardCharsets.UTF_8))
                .contains(egress.shuffleId()).doesNotContain("producer-tls");
        var grant = org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                .setNativeMemoryBytes(1024).setCpuSlots(1).build();
        var deadline = new org.pangrova.execution.api.deadline.StageTaskDeadline(now.plusSeconds(60).toEpochMilli(), now);
        var compute = tasks.preparePartition(0, grant, deadline, now, egress, handle).taskRequest();
        assertThat(compute.getTaskKind()).isEqualTo(org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ);
        assertThat(compute.getSplitsCount()).isZero();
        assertThat(compute.getDeadlineEpochMs()).isEqualTo(claim.expiresAt().toEpochMilli());
        assertThat(compute.getExecutionOptions().getShuffle().getExecutionBinding().getShuffleId())
                .isEqualTo(egress.shuffleId());
        assertThat(compute.getExecutionOptions().getDirectResultOutput()).isFalse();
        assertThat(compute.getExchangeInputs(0).getExternal().getPublicationsCount()).isEqualTo(4);
        var stamped = compute.toBuilder().setAttempt(compute.getAttempt().toBuilder().setControlEpoch(1)
                .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                        .setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002"))).build();
        stamped = stampAdaptiveOutput(stamped);
        assertAdaptiveGrantIntent(stamped, egress.shuffleId());
        var source = stamped.getExchangeInputs(0);
        var read = org.pangrova.protocol.v2.ShuffleAccessCapability.newBuilder()
                .setToken(com.google.protobuf.ByteString.copyFromUtf8("read")).setExpiresAtEpochMs(deadline.epochMillis());
        var bound = stamped.toBuilder().setExchangeInputs(0,
                source.toBuilder().setExternal(source.getExternal().toBuilder().setReadCapability(read))).build();
        var reservations = new AtomicInteger();
        var journal = (org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal) Proxy.newProxyInstance(
                AdaptiveQueryRecoveryPreparationTest.class.getClassLoader(),
                new Class<?>[] {org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.class},
                (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("reserveOriginalAdaptiveShuffleIntent");
                    var abstractIntent = org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.decode(
                            (byte[]) args[6]);
                    assertThat(abstractIntent.outputAllocation()).isEqualTo(egress.shuffleId());
                    return reservations.incrementAndGet() == 1;
                });
        var witnessed = new Checkpoint(candidate.admission(), new byte[] {1}, Map.of(), List.of(),
                RecoveredTaskDrainOutcome.CONFIRMED);
        var gate = new OriginalAdaptiveComputeIssuanceGate(journal, claim, retry.tenant(), request, witnessed,
                layout.encode(), tasks.registrationEvidence(egress, handle), 1, 1);
        var initial = envelope(stamped);
        gate.reserveGrantScope(List.of(initial));
        assertThatThrownBy(() -> gate.reserveGrantScope(List.of(initial))).hasMessageContaining("not durably reserved");
        gate.requireBoundRequest(initial, envelope(bound));
        var different = bound.toBuilder().setExchangeInputs(0, bound.getExchangeInputs(0).toBuilder().setExternal(
                bound.getExchangeInputs(0).getExternal().toBuilder().setShuffleId("different-input"))).build();
        assertThatThrownBy(() -> gate.requireBoundRequest(initial, envelope(different)))
                .hasMessageContaining("exact frozen task");
        assertThatThrownBy(() -> gate.requireCount(0)).hasMessageContaining("exact physical task cohort");
        var wrong = new Allocation("unrelated", egress.descriptor());
        assertProviderPublication(candidate, layout, claim, request, registration, egress, wrong, handle, tasks);
        assertThatThrownBy(() -> tasks.preparePartition(0, grant, deadline, now, wrong, handle))
                .hasMessageContaining("gather roster");
    }

    private static org.pangrova.protocol.v2.TaskRequest stampAdaptiveOutput(
            org.pangrova.protocol.v2.TaskRequest stamped) {
        var options = stamped.getExecutionOptions();
        var shuffle = options.getShuffle();
        var writer = shuffle.getExecutionBinding().toBuilder()
                .setExecutionOwner(stamped.getAttempt().getExecutionOwner());
        return stamped.toBuilder().setExecutionOptions(options.toBuilder().setShuffle(
                shuffle.toBuilder().setExecutionBinding(writer))).build();
    }

    private static void assertAdaptiveGrantIntent(org.pangrova.protocol.v2.TaskRequest ready,
            String output) throws Exception {
        var intent = org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.fromBoundRequests(List.of(ready));
        var frozen = org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.decode(intent.encode());
        var attempt = ready.getAttempt();
        var deadline = ready.getDeadlineEpochMs();
        String input = ready.getExchangeInputs(0).getExternal().getShuffleId();
        assertThat(frozen.covers(attempt, input, deadline, false)).isTrue();
        assertThat(frozen.covers(attempt, output, deadline, true)).isTrue();
        assertThat(frozen.covers(attempt, input, deadline, true)).isFalse();
        assertThat(frozen.covers(attempt, output, deadline, false)).isFalse();
        assertThat(frozen.covers(attempt, output, deadline + 1, true)).isFalse();
        assertThat(frozen.covers(attempt.toBuilder().setTaskId("late-replacement").build(), output, deadline, true))
                .isFalse();
    }

    private static void assertProviderPublication(AdaptiveQueryRecoveryPreparation.Observed candidate,
            AdaptiveComputeLayoutDecision layout, org.pangrova.execution.api.ownership.ExecutionAnchor claim,
            org.pangrova.query.api.journal.QueryAcceptanceRequest request, ShuffleRegistration registration,
            Allocation egress, Allocation wrong, org.pangrova.shuffle.api.ShuffleHandle handle,
            OriginalAdaptiveComputeTasks tasks) throws Exception {
        var calls = new AtomicInteger();
        var expectedRegistration = tasks.registrationEvidence(egress, handle);
        var journal = (org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal) Proxy.newProxyInstance(
                AdaptiveQueryRecoveryPreparationTest.class.getClassLoader(),
                new Class<?>[] {org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.class},
                (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("publishOriginalAdaptiveCompute");
                    assertThat((byte[]) args[5]).containsExactly(expectedRegistration);
                    calls.incrementAndGet();
                    return true;
                });
        var observer = new OriginalAdaptiveShuffleEvidence(journal, claim, candidate.tenant(), request,
                candidate.graphSha256(), layout.encode(), registration);
        var owner = new ShuffleExecutionOwner(claim.ownerId(), claim.ownerIncarnation(), claim.fencingToken());
        assertThat(observer.restoredAllocation(registration)).isEmpty();
        observer.registered(registration, egress, owner);
        assertThat(observer.originalAllocation()).isEqualTo(egress);
        assertThat(observer.restoredAllocation(registration)).contains(egress);
        assertThatThrownBy(() -> observer.registered(registration, wrong, owner)).hasMessageContaining("replace");
        var publication = new org.pangrova.shuffle.api.ShufflePublication(registration.queryId(),
                registration.stageId(), registration.planEpoch(), egress.shuffleId());
        var receipt = new ShuffleCommitReceipt(publication, registration.expectedProducerCount(),
                java.util.HexFormat.of().formatHex(registration.expectedProducerSetChecksum()),
                Map.of(0, new ShuffleCommitReceipt.Partition(0, 16, 1, "b".repeat(64))));
        assertThatThrownBy(() -> observer.finalized(registration, wrong, owner, receipt, new byte[] {7}))
                .hasMessageContaining("exact output");
        assertThat(calls.get()).isZero();
        observer.finalized(registration, egress, owner, receipt, new byte[] {7});
        assertThat(calls.get()).isOne();
    }

    private static org.pangrova.protocol.rest.task.SubmitTaskRequest envelope(
            org.pangrova.protocol.v2.TaskRequest request) {
        return org.pangrova.protocol.rest.task.SubmitTaskRequest.from(request);
    }

    private static void assertFrozenLayout(AdaptiveQueryRecoveryPreparation.Observed candidate) throws Exception {
        var decision = AdaptiveComputeLayoutDecision.propose(candidate, AdaptiveQueryConfig.ENABLED);
        byte[] encoded = decision.encode();
        var recovered = AdaptiveComputeLayoutDecision.decode(encoded);
        var header = OriginalAdaptiveLayoutHeader.inspect(encoded);
        assertThat(header.admission()).isEqualTo(candidate.admission());
        assertThat(header.graphSha256()).isEqualTo(candidate.graphSha256());
        assertThat(header.computeStage()).isEqualTo(candidate.suffix().compute().stageId());
        assertThat(header.terminalStage()).isEqualTo(candidate.suffix().output().stageId());
        assertThat(header.consumerCount()).isOne();
        assertThatThrownBy(() -> AdaptiveComputeLayoutDecision.propose(candidate, AdaptiveQueryConfig.DISABLED))
                .hasMessageContaining("original observed input policy");
        var empty = (com.fasterxml.jackson.databind.node.ObjectNode) CanonicalJsonMapper.readTree(
                new String(encoded, java.nio.charset.StandardCharsets.UTF_8));
        empty.putArray("consumers");
        assertThatThrownBy(() -> OriginalAdaptiveLayoutHeader.inspect(CanonicalJsonMapper.writeValueAsBytes(empty)))
                .hasMessageContaining("invalid dimensions");
        assertThat(header.inputs()).singleElement().satisfies(input ->
                assertThat(input.originalWireSha256()).isEqualTo(candidate.inputs().get(0).originalWireSha256()));
        String json = new String(encoded, java.nio.charset.StandardCharsets.UTF_8);
        String unknown = "{\"unknown\":true," + json.substring(1);
        assertThatThrownBy(() -> OriginalAdaptiveLayoutHeader.inspect(
                unknown.getBytes(java.nio.charset.StandardCharsets.UTF_8))).hasMessageContaining("Invalid fields");
        assertThat(recovered).isEqualTo(decision);
        recovered.requireSameObservation(candidate, AdaptiveQueryConfig.ENABLED);
        assertThat(recovered.consumers()).hasSize(1);
        assertThat(recovered.originalPartitions()).isEqualTo(4);
        assertThat(recovered.inputs()).singleElement().satisfies(input -> {
            var original = candidate.inputs().get(0);
            assertThat(input.exchange()).isEqualTo(original.edge().exchangeId());
            assertThat(input.originalContentSha256()).isEqualTo(original.originalContentSha256());
            assertThat(input.originalWireSha256()).isEqualTo(original.originalWireSha256());
        });
        assertThat(new String(encoded, java.nio.charset.StandardCharsets.UTF_8))
                .doesNotContain("control-tls", "data-tls", "successor");
        assertThatThrownBy(() -> recovered.requireSameObservation(candidate, AdaptiveQueryConfig.DISABLED))
                .hasMessageContaining("original observed input");
        assertThatThrownBy(() -> AdaptiveComputeLayoutDecision.decode(
                (new String(encoded, java.nio.charset.StandardCharsets.UTF_8) + " ")
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                .hasMessageContaining("Noncanonical");
    }
}
