package org.pangrova.shuffle.server;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.meta.v1.RetainedShuffleTask;
import org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence;
import org.pangrova.protocol.shuffle.codec.ShufflePartitionManifestChecksum;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.shuffle.ObserveFinalizedShuffleRequest;
import org.pangrova.protocol.v2.shuffle.ShuffleServiceGrpc;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.shuffle.security.CoordinatorPeerInterceptor;
import org.pangrova.shuffle.security.enums.CapabilityOperation;
import org.pangrova.shuffle.server.ShuffleServiceModel.RegisterCommand;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.shuffle.server.ShuffleServiceModel.AllocationIdentity;
import static org.pangrova.shuffle.server.ShuffleServiceModel.AllocationShape;
import static org.pangrova.shuffle.server.ShuffleServiceModel.FinalizedObservation;

@Tag("integration")
class OriginalShuffleObservationIntegrationTest {
    @Test
    void readsOnlyExistingFinalizedContentsWithoutReconcilingOrExtendingTheAllocation(@TempDir Path work)
            throws Exception {
        try (var fixture = new ShuffleOwnerFixture(work); var store = fixture.connect()) {
            var previous = ShuffleOwnerFixture.identity(fixture.authority.admit("ordinary"));
            var sealed = ShuffleOwnerFixture.registration("ordinary", "sealed", previous, 3);
            var shape = sealed.shape();
            publish(store, sealed);
            var incomplete = ShuffleOwnerFixture.registration("ordinary", "pending", previous, 4);
            store.register(incomplete);
            var retained = store.findAllocation("sealed").orElseThrow();
            verifyReadPin(store, previous);
            var claimant = ShuffleOwnerFixture.identity(fixture.authority.successor("ordinary"));
            var exact = new FinalizedObservation(new AllocationIdentity("sealed", "ordinary", 2, 3), shape,
                    previous, claimant);
            var observed = store.observeFinalized(exact);
            assertThat(observed.partitions()).extracting(ShuffleServiceModel.FinalizedPartition::partitionId)
                    .containsExactly(0, 1);
            assertThat(observed.totalBytes()).isZero();
            var request = ObserveFinalizedShuffleRequest.newBuilder().setQueryId("ordinary").setShuffleId("sealed")
                    .setProducerStageId(2).setPlanEpoch(3).setExpectedPartitions(2).setExpectedProducerPartitions(2)
                    .setExpectedProducerSetChecksum(org.pangrova.protocol.v2.Checksum.newBuilder()
                            .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(com.google.protobuf.ByteString.copyFrom(shape.producerSetChecksum())))
                    .setOriginalOwner(previous).setObservingOwner(claimant).build();
            assertAuthenticatedTransport(store, request);
            var pending = new FinalizedObservation(new AllocationIdentity("pending", "ordinary", 2, 4), incomplete.shape(),
                    previous, claimant);
            assertThatThrownBy(() -> store.observeFinalized(pending)).hasMessageContaining("not finalized");
            var stale = new FinalizedObservation(exact.original(), shape, previous, claimant.toBuilder().setOwnerIncarnation("stale").build());
            assertThatThrownBy(() -> store.observeFinalized(stale)).isInstanceOf(SecurityException.class);
            var wrong = new FinalizedObservation(new AllocationIdentity("sealed", "ordinary", 2, 4), incomplete.shape(),
                    previous, claimant);
            assertThatThrownBy(() -> store.observeFinalized(wrong)).hasMessageContaining("differs");
            assertReservedReadGrant(fixture, store, claimant);
            var after = store.findAllocation("sealed").orElseThrow();
            assertThat(after.owner()).isEqualTo(previous);
            assertThat(after.capabilityExpiresAtMs()).isEqualTo(retained.capabilityExpiresAtMs());
            assertThat(after.cleanupExpiresAtMs()).isEqualTo(retained.cleanupExpiresAtMs());
            assertThat(after.metadataVersion()).isEqualTo(retained.metadataVersion());
            assertThat(after.state()).isEqualTo(retained.state());
            assertThatThrownBy(() -> MetaShuffleStore.requireRetention(after.cleanupExpiresAtMs(),
                    after.cleanupExpiresAtMs())).hasMessageContaining("retention expired");
        }
    }

    @Test
    void retriesExactRegistrationAfterLostReplyWithoutAllocatingASecondGeneration(@TempDir Path work)
            throws Exception {
        try (var fixture = new ShuffleOwnerFixture(work)) {
            ExecutionOwnerIdentity previous;
            String id;
            long expiry;
            RegisterCommand original;
            try (var store = fixture.connect()) {
                previous = ShuffleOwnerFixture.identity(fixture.authority.admit("lost-register"));
                expiry = System.currentTimeMillis() + 60_000;
                var shape = new AllocationShape(1, 2,
                        ShuffleProducerSetChecksum.forContiguousPartitions("lost-register", 2, 1, 2));
                var prior = new AllocationShape(2, 1,
                        ShuffleProducerSetChecksum.forContiguousPartitions("lost-register", 0, 1, 1));
                publish(store, new RegisterCommand("adaptive-prior", "lost-register", 0, 1, previous, prior, expiry));
                original = new RegisterCommand("", "lost-register", 2, 1, previous, shape, expiry);
                store.register(original); // Intentionally discard the returned allocation ID.
                id = store.activeIds("lost-register").stream().filter(key -> !key.equals("adaptive-prior"))
                        .findFirst().orElseThrow();
            }
            var successor = ShuffleOwnerFixture.identity(fixture.authority.successor("lost-register"));
            try (var store = fixture.connect()) {
                var prior = store.scope("lost-register").scope;
                var mismatch = new AllocationShape(2, 2, original.shape().producerSetChecksum());
                assertThatThrownBy(() -> store.register(new RegisterCommand(
                        "", "lost-register", 2, 1, successor, mismatch, expiry + 1000)))
                        .hasMessageContaining("conflict");
                assertThat(store.scope("lost-register").scope).isEqualTo(prior);
                assertThatThrownBy(() -> store.register(original)).isInstanceOf(SecurityException.class);
                assertThat(store.scope("lost-register").scope).isEqualTo(prior);
                var joined = store.register(new RegisterCommand(
                        "", "lost-register", 2, 1, successor, original.shape(), expiry + 1000));
                assertThat(joined.identity().shuffleId()).isEqualTo(id);
                assertThat(joined.owner()).isEqualTo(successor);
                assertThat(store.activeIds("lost-register")).containsExactlyInAnyOrder(id, "adaptive-prior");
                assertThat(store.findAllocation(id).orElseThrow().owner()).isEqualTo(successor);
                assertAdaptiveGrantScope(fixture, store, successor, id, expiry);
            }
        }
    }

    private static void publish(MetaShuffleStore store, RegisterCommand request) {
        var allocation = store.register(request);
        var shape = request.shape();
        String id = request.requestedShuffleId();
        for (int partition = 0; partition < shape.expectedProducerCount(); partition++) {
            var task = task(request.queryId(), request.owner(), request.stageId(), request.planEpoch(), partition);
            store.renewTaskAccess(id, request.owner(), request.capabilityExpiresAtMs(), task,
                    CapabilityOperation.WRITE, true);
            store.batchStore().commitAttempt(new ShuffleServiceModel.CommitCommand(id, task, List.of()));
        }
        var current = store.findAllocation(id).orElseThrow();
        var fence = new ShuffleServiceModel.FinalizeFence(allocation.identity().planEpoch(), request.owner(),
                shape.expectedProducerCount(), shape.producerSetChecksum(), current.metadataVersion());
        List<ShuffleServiceModel.PartitionPublication> partitions = new java.util.ArrayList<>();
        for (int partition = 0; partition < shape.partitionCount(); partition++) {
            var summary = new ShuffleServiceModel.FinalizedPartition(partition, 0, 0, -1,
                    ShufflePartitionManifestChecksum.accumulator().finish());
            partitions.add(new ShuffleServiceModel.PartitionPublication(summary, new byte[0]));
        }
        store.finalizeShuffle(new ShuffleServiceModel.FinalizeCommand(id, fence, partitions));
    }

    private static TaskAttemptId task(String query, ExecutionOwnerIdentity owner, int stage, long epoch, int partition) {
        return TaskAttemptId.newBuilder().setQueryOrJobId(query).setTaskId("task-" + stage + "-" + partition)
                .setStageId(stage).setPlanEpoch(epoch).setPartitionId(partition)
                .setFencingToken(1).setControlEpoch(1).setExecutionOwner(owner)
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
    }

    private static void verifyReadPin(MetaShuffleStore metadata, ExecutionOwnerIdentity owner) {
        var attempt = task("ordinary", owner, 3, 1, 0);
        long deadline = System.currentTimeMillis() + 10_000;
        metadata.renewTaskAccess("sealed", owner, deadline, attempt, CapabilityOperation.READ, true);
        var admitted = metadata.openTaskRead(attempt, "sealed", 0, 0, null, deadline, 1_000);
        assertThat(admitted.published().partition().committedLastSequence()).isEqualTo(-1);
        var pin = admitted.pin().id();
        assertThat(metadata.grantTaskReadWindow(attempt, "sealed", deadline, pin)).isPositive();
        metadata.releaseRead(pin);
        assertThatThrownBy(() -> metadata.grantTaskReadWindow(attempt, "sealed", deadline, pin))
                .hasMessageContaining("closed, expired or terminally fenced");
    }

    private static void assertAdaptiveGrantScope(ShuffleOwnerFixture fixture, MetaShuffleStore store,
            ExecutionOwnerIdentity owner, String output, long expiry) throws Exception {
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId("lost-register")
                .setTaskId("original-compute").setStageId(2).setPartitionId(0).setPlanEpoch(1)
                .setFencingToken(1).setControlEpoch(1).setExecutionOwner(owner)
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
        var original = ShuffleRecoveryAccess.load(store.client, store.scope("lost-register").scope.getOwner());
        var event = java.util.UUID.fromString(original.evidence().getCheckpoint().toStringUtf8());
        var input = java.util.Map.of("exchange", "source", "producerStage", 0, "generation", 1,
                "allocation", "adaptive-prior", "receiptSha256", "1".repeat(64),
                "originalContentSha256", "2".repeat(64), "originalWireSha256", "3".repeat(64));
        byte[] layout = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsBytes(java.util.Map.of(
                "admission", event.toString(), "graphSha256", "4".repeat(64), "requestSha256", "5".repeat(64),
                "computeStage", 2, "computeSha256", "6".repeat(64), "terminalStage", 3, "originalPartitions", 2,
                "optimizer", java.util.Map.of("enabled", true), "inputs", List.of(input),
                "consumers", List.of(java.util.Map.of("partitions", java.util.Map.of(
                                "startInclusive", 0, "endExclusive", 1), "ranges", List.of()),
                        java.util.Map.of("partitions", java.util.Map.of(
                                "startInclusive", 1, "endExclusive", 2), "ranges", List.of()))));
        long deadline = expiry - 5_000;
        var slot = new org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.PartitionIntent(0,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(attempt.toByteArray()), deadline,
                List.of("adaptive-prior"));
        var second = attempt.toBuilder().setTaskId("original-compute-second").setPartitionId(1).build();
        var slot2 = new org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.PartitionIntent(1,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(second.toByteArray()), deadline,
                List.of("adaptive-prior"));
        var intent = new org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent("lost-register",
                owner.getOwnerId(), owner.getOwnerIncarnation(), owner.getFencingToken(), 2, 1, output,
                List.of(slot, slot2));
        var evidence = ShuffleRecoveryEvidence.newBuilder().setAdaptiveLayout(ByteString.copyFrom(layout))
                .setAdaptiveIntent(ByteString.copyFrom(intent.encode())).build();
        fixture.authority.reserve("lost-register", evidence.toByteArray());
        var read = org.pangrova.shuffle.security.enums.CapabilityOperation.READ;
        var write = org.pangrova.shuffle.security.enums.CapabilityOperation.WRITE;
        var prior = store.scope("lost-register").scope;
        assertThat(store.renewTaskAccess(output, owner, expiry, attempt, write, true)).isEqualTo(deadline);
        assertThat(store.renewTaskAccess("adaptive-prior", owner, expiry, attempt, read, true)).isEqualTo(deadline);
        assertThatThrownBy(() -> store.renewTaskAccess(output, owner, expiry, attempt, write, false))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> store.renewTaskAccess(output, owner, expiry, attempt, read, true))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> store.renewTaskAccess(output, owner, expiry,
                attempt.toBuilder().setTaskId("different-compute").build(), write, true))
                .isInstanceOf(SecurityException.class);
        assertThat(store.scope("lost-register").scope).isEqualTo(prior);
        assertThatThrownBy(() -> store.batchStore().openWriteWindow(output, attempt, 1_000))
                .hasMessageContaining("not been durably issued");
        assertThatThrownBy(() -> store.openTaskRead(attempt, "adaptive-prior", 0, 0, null, deadline, 1_000))
                .hasMessageContaining("not been durably issued");
        var inputAllocation = store.findAllocation("adaptive-prior").orElseThrow();
        var outputAllocation = store.findAllocation(output).orElseThrow();
        var issued = exactExitFreeTask(evidence, attempt, deadline);
        var other = new ShuffleRecoveryAccess.ReadSelection(1, null);
        assertThatThrownBy(() -> issued.require(inputAllocation, attempt, read, System.currentTimeMillis(),
                deadline, true, other)).isInstanceOf(SecurityException.class);
        var first = new ShuffleRecoveryAccess.ReadSelection(0, null);
        assertThat(issued.require(inputAllocation, attempt, read, System.currentTimeMillis(), deadline, true, first))
                .isEqualTo(deadline);
        assertThat(issued.require(outputAllocation, attempt, write, System.currentTimeMillis(), deadline, true, null))
                .isEqualTo(deadline);
    }

    private static void assertReservedReadGrant(ShuffleOwnerFixture fixture, MetaShuffleStore metadata,
            ExecutionOwnerIdentity claimant) throws Exception {
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId("ordinary")
                .setTaskId("result-only").setStageId(3).setPartitionId(0).setPlanEpoch(1)
                .setFencingToken(1).setControlEpoch(1).setExecutionOwner(claimant)
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
        long deadline = Clock.systemUTC().millis() + 20_000;
        var slot = new org.pangrova.protocol.catalog.OriginalResultReadIntent.PartitionIntent(
                0, org.pangrova.common.crypto.Sha256Digests.sha256Hex(attempt.toByteArray()), deadline, List.of("sealed"));
        var intent = new org.pangrova.protocol.catalog.OriginalResultReadIntent(
                "ordinary", claimant.getOwnerId(), claimant.getOwnerIncarnation(), claimant.getFencingToken(),
                3, List.of(slot));
        var read = org.pangrova.shuffle.security.enums.CapabilityOperation.READ;
        var write = org.pangrova.shuffle.security.enums.CapabilityOperation.WRITE;
        long ttl = deadline + 10_000;
        assertThatThrownBy(() -> metadata.renewTaskAccess("sealed", claimant, ttl, attempt, read, true))
                .isInstanceOf(SecurityException.class);
        var evidence = ShuffleRecoveryEvidence.newBuilder().setResultIntent(ByteString.copyFrom(intent.encode()))
                .build();
        fixture.authority.reserve("ordinary", evidence.toByteArray());
        assertThat(metadata.renewTaskAccess("sealed", claimant, ttl, attempt, read, true)).isEqualTo(deadline);
        assertThatThrownBy(() -> metadata.renewTaskAccess("sealed", claimant, ttl, attempt, write, true))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.renewTaskAccess("sealed", claimant, ttl, attempt, read, false))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.renewTaskAccess(
                "sealed", claimant, ttl, attempt.toBuilder().setTaskId("different").build(), read, true))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.renewTaskAccess("pending", claimant, ttl, attempt, read, true))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.renewTaskAccess("sealed", claimant, deadline - 1, attempt, read, true))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.openTaskRead(attempt, "sealed", 0, 0, null, deadline, 1_000))
                .hasMessageContaining("not been durably issued");
        var issued = exactExitFreeTask(evidence, attempt, deadline);
        var allocation = metadata.findAllocation("sealed").orElseThrow();
        var other = new ShuffleRecoveryAccess.ReadSelection(1, null);
        assertThatThrownBy(() -> issued.require(allocation, attempt, read, System.currentTimeMillis(),
                deadline, true, other)).hasMessageContaining("only reopen its original whole partition");
        var first = new ShuffleRecoveryAccess.ReadSelection(0, null);
        assertThat(issued.require(allocation, attempt, read, System.currentTimeMillis(), deadline, true, first))
                .isEqualTo(deadline);
    }

    // Local intent and exact-seal contract only. This projection cannot issue a Worker task
    // or grant any Meta authority. The live service above must reject an unissued read.
    private static ShuffleRecoveryAccess exactExitFreeTask(ShuffleRecoveryEvidence evidence,
            TaskAttemptId attempt, long deadline) {
        var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(deadline)
                .setCanonicalRequestChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[] {1}))
                .build();
        var admitted = RetainedShuffleTask.newBuilder().setAdmissionSeal(seal.toByteString());
        return new ShuffleRecoveryAccess(1, deadline, evidence.toBuilder().addTasks(admitted).build());
    }

    private static void assertAuthenticatedTransport(MetaShuffleStore metadata,
            ObserveFinalizedShuffleRequest request) throws Exception {
        var engine = new ShuffleServiceEngine(null, metadata, metadata.batchStore(), null, null,
                Clock.systemUTC());
        var limits = new ShuffleServiceConfig.Limits(1024, 4096, 16384, 2, 2, 4);
        try (var transport = new CanonicalShuffleGrpcServer(engine, limits)) {
            assertPeer(transport, request, List.of("localhost"), true);
            assertPeer(transport, request, List.of("coordinator.example"), false);
        }
    }

    private static void assertPeer(CanonicalShuffleGrpcServer transport, ObserveFinalizedShuffleRequest request,
            List<String> permitted, boolean allowed) throws Exception {
        var certificate = Path.of(Objects.requireNonNull(
                OriginalShuffleObservationIntegrationTest.class.getResource("/tls/localhost-cert.pem")).toURI());
        var key = Path.of(Objects.requireNonNull(
                OriginalShuffleObservationIntegrationTest.class.getResource("/tls/localhost-key.pem")).toURI());
        var tls = new ShuffleServiceConfig.Security(
                certificate, key, certificate, key, permitted, Duration.ofMinutes(1));
        var server = NettyServerBuilder.forPort(0).sslContext(ShuffleServerRuntime.serverSslContext(tls))
                .addService(transport).intercept(new CoordinatorPeerInterceptor(permitted)).build().start();
        var channel = NettyChannelBuilder.forAddress("localhost", server.getPort())
                .sslContext(GrpcSslContexts.forClient().trustManager(certificate.toFile())
                        .keyManager(certificate.toFile(), key.toFile()).build())
                .build();
        try {
            var stub = ShuffleServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
            if (allowed) {
                assertThat(stub.observeFinalizedShuffle(request).getPartitionsCount()).isEqualTo(2);
            } else {
                assertThatThrownBy(() -> stub.observeFinalizedShuffle(request))
                        .isInstanceOfSatisfying(StatusRuntimeException.class, denied ->
                                assertThat(denied.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));
            }
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
            channel.awaitTermination(5, TimeUnit.SECONDS);
            server.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

}
