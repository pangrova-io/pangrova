package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceCompactionFinalJoinTest {
    private static final UUID RUN = new UUID(0, 1);
    private static final String INTENT = "a".repeat(64);
    private static final String REQUEST = "b".repeat(64);
    private static final String INVOCATION = "c".repeat(32);
    private static final String ROOT = "s3://bucket/table";
    private static final String MANIFEST = ROOT + "/_pangrova/prepared/" + INTENT + ".manifest";
    private static final String TXN = ROOT + "/_transactions/1-" + RUN + ".txn";
    private static final LanceCompactionAuthority.FinalIdentity IDENTITY =
            new LanceCompactionAuthority.FinalIdentity(RUN, INTENT, 1, ROOT, INTENT, MANIFEST, TXN);
    private static final SourcePrepareInvocation ISSUED = new SourcePrepareInvocation(RUN.toString(), INTENT,
            INVOCATION, 1, "_pangrova/maintenance/finalization/producer", "https://worker:8443/internal",
            HexFormat.of().parseHex(REQUEST));
    private static final LanceCompactionFinalWorkerLease.Target PRODUCER = worker("producer", 2);
    private static final LanceCompactionFinalWorkerLease.Target OBSERVER = worker("observer", 3);

    @Test
    void sameJoinedProducerReplaysExactDigestAndChangingFinalBytesChangesIt() {
        var first = joined(MANIFEST, 42);
        var lease = lease(50, LanceFinalizationRole.PRODUCER);
        var proof = first.verifyOriginal(ISSUED, lease, IDENTITY, PRODUCER.workerId(), PRODUCER.identity());
        assertThat(joined(MANIFEST, 42).verifyOriginal(ISSUED, lease, IDENTITY,
                PRODUCER.workerId(), PRODUCER.identity())).isEqualTo(proof);
        assertThat(joined(MANIFEST, 43).verifyOriginal(ISSUED, lease, IDENTITY,
                PRODUCER.workerId(), PRODUCER.identity())).isNotEqualTo(proof);
    }

    @Test
    void joinedProducerCannotSubstitutePathsOrExceedOriginalPhysicalGrant() {
        var lease = lease(50, LanceFinalizationRole.PRODUCER);
        assertThatThrownBy(() -> joined(ROOT + "/wrong.manifest", 42).verifyOriginal(ISSUED, lease, IDENTITY,
                PRODUCER.workerId(), PRODUCER.identity())).hasMessageContaining("metadata reservation");
        var smaller = lease(39, LanceFinalizationRole.PRODUCER);
        assertThatThrownBy(() -> joined(MANIFEST, 42).verifyOriginal(ISSUED, smaller, IDENTITY,
                PRODUCER.workerId(), PRODUCER.identity())).hasMessageContaining("original invocation or grant");
    }

    @Test
    void verificationUsesAuthenticatedLiveWorkerNotTheResponseTarget() {
        var lease = lease(50, LanceFinalizationRole.OBSERVER);
        var producer = joined(MANIFEST, 42);
        assertThatThrownBy(() -> producer.verifyOriginal(ISSUED, lease, IDENTITY, PRODUCER.workerId(),
                PRODUCER.identity())).hasMessageContaining("Worker incarnation");
        assertThatThrownBy(() -> producer.verifyOriginal(ISSUED, lease, IDENTITY, OBSERVER.workerId(),
                OBSERVER.identity())).hasMessageContaining("original invocation or grant");
    }

    @Test
    void boundedReplyPreservesOriginalProducerAndObserverDigests() throws IOException {
        var producer = joined(MANIFEST, 42);
        assertThat(decode(producer, LanceFinalizationRole.PRODUCER)).isEqualTo(producer);
        assertThatThrownBy(() -> decode(producer, LanceFinalizationRole.OBSERVER))
                .isInstanceOf(IOException.class).hasMessageContaining("Unexpected role");
        var observed = new LanceCompactionVerifiedClosure.Observed(2, 4, 1, INTENT, REQUEST, INTENT, REQUEST,
                List.of(), List.of(new CatalogObjectMembership.Required(ROOT + "/data/part.lance", 4)));
        var observer = new LanceCompactionFinalJoin(INVOCATION, REQUEST, OBSERVER, producer.reads(),
                new LanceCompactionFinalJoin.Observation(observed));
        assertThat(decode(observer, LanceFinalizationRole.OBSERVER)).isEqualTo(observer);
    }

    @Test
    void boundedReplyRejectsMissingWorkerOrReadEvidence() throws IOException {
        var producer = joined(MANIFEST, 42);
        var role = LanceFinalizationRole.PRODUCER;
        var outcome = (LanceCompactionFinalJoin.Frozen) producer.outcome();
        for (boolean missingWorker : new boolean[]{true, false}) {
            var malformed = new LanceCompactionFinalReply(1, producer.invocationId(), producer.requestSha256(),
                    missingWorker ? null : producer.worker(), missingWorker ? producer.reads() : null, outcome, null);
            var encoded = CompactionStageFrames.encode(malformed, CompactionStageFrames.MAX_REPLY_BYTES);
            assertThatThrownBy(() -> LanceCompactionFinalReply.decode(encoded, role))
                    .isInstanceOf(IOException.class).hasMessageContaining("Incomplete original");
        }
    }

    private static LanceCompactionFinalJoin decode(LanceCompactionFinalJoin join,
            LanceFinalizationRole role) throws IOException {
        var output = new ByteArrayOutputStream();
        LanceCompactionFinalReply.encode(join).writeTo(output);
        return LanceCompactionFinalReply.decode(new ByteArrayInputStream(output.toByteArray()), role);
    }

    @Test
    void boundedCommandRetainsTheOriginalRoleAndIssuedLocator() throws IOException {
        var role = LanceFinalizationRole.PRODUCER;
        var command = LanceCompactionFinalCommand.from(role, ISSUED);
        var output = new ByteArrayOutputStream();
        command.writeTo(output);
        var decoded = LanceCompactionFinalCommand.decode(new ByteArrayInputStream(output.toByteArray()));
        assertThat(decoded).isEqualTo(command);
        decoded.requireOriginal(role, ISSUED);
        assertThatThrownBy(() -> decoded.requireOriginal(LanceFinalizationRole.OBSERVER, ISSUED))
                .hasMessageContaining("original issuance");
        assertThatThrownBy(() -> LanceCompactionFinalCommand.decode(
                new ByteArrayInputStream(new byte[LanceCompactionFinalCommand.MAX_BYTES + 1])))
                .isInstanceOf(IOException.class).hasMessageContaining("exceeds its bound");
    }

    @Test
    void privateFinalizationSealBindsOriginalRoleInvocationAndWorker() throws IOException {
        var role = LanceFinalizationRole.PRODUCER;
        var command = LanceCompactionFinalCommand.from(role, ISSUED);
        var lease = lease(50, role);
        var owner = lease.owner();
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(RUN.toString()).setTaskId(command.taskId())
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(lease.controlEpoch())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(PRODUCER.identity().toProto()).build();
        var original = command.seal(attempt, lease);
        command.requireSeal(original, lease);
        var opened = LanceFinalizationTaskExchange.Opened.from(command, original);
        var bytes = new ByteArrayOutputStream();
        CompactionStageFrames.encode(opened, LanceCompactionFinalCommand.MAX_BYTES).writeTo(bytes);
        var read = CompactionStageFrames.read(new ByteArrayInputStream(bytes.toByteArray()),
                LanceCompactionFinalCommand.MAX_BYTES, LanceFinalizationTaskExchange.Opened.class);
        assertThat(read.reopen(command, lease)).isEqualTo(original);
        var otherDigest = new LanceCompactionFinalCommand(command.version(), role, RUN,
                INTENT, INVOCATION, INTENT);
        assertThatThrownBy(() -> otherDigest.requireSeal(original, lease))
                .hasMessageContaining("original task admission seal");
        var otherWorker = attempt.toBuilder().setWorkerExecutionIdentity(OBSERVER.identity().toProto()).build();
        assertThatThrownBy(() -> command.seal(otherWorker, lease))
                .hasMessageContaining("original Worker assignment");
        assertThatThrownBy(() -> command.seal(attempt, lease(50, LanceFinalizationRole.OBSERVER)))
                .hasMessageContaining("original Worker assignment");
    }

    @Test
    void compactObserverProofReopensItsExactOriginalRetainedSubsetAndGeneratedMembers() throws IOException {
        var role = LanceFinalizationRole.OBSERVER;
        var issuance = new SourcePrepareInvocation(RUN.toString(), INTENT, INVOCATION,
                LanceCompactionFinalCommand.pageIndex(role), LanceCompactionFinalCommand.afterPath(role),
                "https://worker:8443/internal", HexFormat.of().parseHex(REQUEST));
        var observer = lease(50, role);
        var keep = compactMember("old-00", 12);
        var remove = compactMember("old-01", 22);
        var alsoKeep = compactMember("old-02", 32);
        var generated = compactMember("new-00", 42);
        var original = List.of(keep, remove, alsoKeep);
        var facts = new LanceCompactionObservationProof.ObservationFacts(
                2, 4, 1, INTENT, REQUEST, INTENT, REQUEST, List.of(generated));
        var observation = new LanceCompactionVerifiedClosure.Observed(2, 4, 1, INTENT, REQUEST, INTENT, REQUEST,
                List.of(keep, alsoKeep), List.of(generated));
        var exact = new LanceCompactionFinalJoin(INVOCATION, REQUEST, OBSERVER, joined(MANIFEST, 42).reads(),
                new LanceCompactionFinalJoin.Observation(observation));
        var proof = LanceCompactionObservationProof.freeze(exact, issuance, observer, IDENTITY,
                OBSERVER.workerId(), OBSERVER.identity(), original);
        assertThat(proof.retainedBitmap()).hasSize(64).startsWith("05");
        var packed = new ByteArrayOutputStream();
        proof.encode().writeTo(packed);
        assertThat(packed.size()).isLessThan(LanceCompactionObservationProof.MAX_BYTES);
        assertThat(LanceCompactionObservationProof.decode(new ByteArrayInputStream(packed.toByteArray())))
                .isEqualTo(proof);
        assertThat(proof.reopen(issuance, observer, IDENTITY, original, facts)).isEqualTo(exact);
        var wrongLength = List.of(compactMember("old-00", 13), remove, alsoKeep);
        assertThatThrownBy(() -> proof.reopen(issuance, observer, IDENTITY, wrongLength, facts))
                .hasMessageContaining("originally joined response");
        assertThatThrownBy(() -> proof.reopen(issuance, observer, IDENTITY, List.of(keep, remove), facts))
                .hasMessageContaining("no original data receipt");
        assertThatThrownBy(() -> proof.reopen(ISSUED, observer, IDENTITY, original, facts))
                .hasMessageContaining("original issuance");
        assertThatThrownBy(() -> LanceCompactionObservationProof.freeze(exact, issuance, observer, IDENTITY,
                PRODUCER.workerId(), PRODUCER.identity(), original)).hasMessageContaining("Worker incarnation");
    }

    private static CatalogObjectMembership.Required compactMember(String file, long size) {
        return new CatalogObjectMembership.Required(ROOT + "/data/" + file + ".lance", size);
    }

    @Test
    void originalFinalRoleAssignmentRoundTripsItsExactEndpointsAndGrants() throws IOException {
        var producer = lease(61, LanceFinalizationRole.PRODUCER);
        var observer = lease(42, LanceFinalizationRole.OBSERVER);
        var producerEndpoint = java.net.URI.create("https://producer.invalid:8721" + LanceCompactionFinalCommand.PATH);
        var observerEndpoint = java.net.URI.create("https://observer.invalid:8127" + LanceCompactionFinalCommand.PATH);
        var exact = new LanceCompactionFinalAssignment(producer, producerEndpoint, observer, observerEndpoint);
        byte[] recorded = CompactionStageFrames.write(exact, LanceCompactionFinalCommand.MAX_BYTES);
        assertThat(CompactionStageFrames.read(new ByteArrayInputStream(recorded),
                LanceCompactionFinalCommand.MAX_BYTES, LanceCompactionFinalAssignment.class)).isEqualTo(exact);
        var owner = producer.owner();
        exact.requireOwner(new ExecutionAnchor(owner.executionId(), owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), owner.acquiredAt(), owner.expiresAt().plusMillis(20)));
        assertThatThrownBy(() -> exact.requireOwner(new ExecutionAnchor(owner.executionId(), owner.ownerId(),
                "replacement", owner.fencingToken() + 1, owner.acquiredAt(), owner.expiresAt())))
                .hasMessageContaining("original execution owner");
        assertThatThrownBy(() -> new LanceCompactionFinalAssignment(producer, producerEndpoint, observer,
                java.net.URI.create(observerEndpoint + "?other=1")))
                .hasMessageContaining("Invalid original registered Lance finalization endpoint");
        assertThatThrownBy(() -> new LanceCompactionFinalAssignment(producer, producerEndpoint, observer,
                producerEndpoint)).hasMessageContaining("exact distinct original roles");
    }

    @Test
    void reopenedObserverRequiresTheSameOriginalControlOwnerDeadlineAndMemory() {
        var producer = lease(61, LanceFinalizationRole.PRODUCER);
        var observer = lease(42, LanceFinalizationRole.OBSERVER);
        var original = java.util.Optional.of(producer);
        LanceCompactionAuthority.requireOriginalWorkerPair(observer, original);
        var owner = producer.owner();
        var replacement = new ExecutionAnchor(owner.executionId(), owner.ownerId(), "replacement",
                owner.fencingToken() + 1, owner.acquiredAt(), owner.expiresAt());
        for (var changed : List.of(
                observerLease(observer, replacement, 1, 1, 1024),
                observerLease(observer, owner, 2, 1, 1024),
                observerLease(observer, owner, 1, 2, 1024),
                observerLease(observer, owner, 1, 1, 2048))) {
            assertThatThrownBy(() -> LanceCompactionAuthority.requireOriginalWorkerPair(changed, original))
                    .hasMessageContaining("changed the original Worker pair");
        }
    }

    @Test
    void originalTaskSealRejectsAChangedIndexedProducerSpillAmount() {
        var original = lease(64, LanceFinalizationRole.PRODUCER);
        var owner = original.owner();
        var contributor = new LanceCompactionAuthority.StageSource.BTreeContributor(new UUID(0, 7), 1, INTENT);
        var bound = new LanceCompactionFinalWorkerLease(owner, original.controlEpoch(), original.deadlineEpochMs(),
                PRODUCER, OBSERVER, original.role(), original.readBytes(), original.memoryBytes(), contributor, 4096);
        var changed = new LanceCompactionFinalWorkerLease(owner, original.controlEpoch(), original.deadlineEpochMs(),
                PRODUCER, OBSERVER, original.role(), original.readBytes(), original.memoryBytes(), contributor, 4097);
        var locator = new LanceCompactionFinalCommand(1, original.role(), RUN, INTENT, INVOCATION, REQUEST);
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId(locator.taskId())
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(bound.controlEpoch())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(PRODUCER.identity().toProto()).build();
        var seal = locator.seal(attempt, bound);
        locator.requireSeal(seal, bound);
        assertThatThrownBy(() -> locator.requireSeal(seal, changed))
                .hasMessageContaining("original task admission seal");
    }

    private static LanceCompactionFinalWorkerLease observerLease(LanceCompactionFinalWorkerLease original,
            ExecutionAnchor owner, long epoch, long deadline, long memory) {
        return new LanceCompactionFinalWorkerLease(owner, epoch, deadline, original.producer(), original.observer(),
                LanceFinalizationRole.OBSERVER, original.readBytes(), memory);
    }

    private static LanceCompactionFinalJoin joined(String manifest, long bytes) {
        return new LanceCompactionFinalJoin(INVOCATION, REQUEST, PRODUCER,
                new LanceCompactionFinalJoin.PhysicalReads(40, 40, 1, 2, 0),
                new LanceCompactionFinalJoin.Frozen(new LanceCompactionFinalJoin.Metadata(manifest, bytes, INTENT),
                        new LanceCompactionFinalJoin.Metadata(TXN, 16, REQUEST)));
    }

    private static LanceCompactionFinalWorkerLease lease(long bytes, LanceFinalizationRole role) {
        var owner = new ExecutionAnchor(RUN.toString(), "coordinator", "process", 1, Instant.EPOCH,
                Instant.ofEpochMilli(10));
        return new LanceCompactionFinalWorkerLease(owner, 1, 1, PRODUCER, OBSERVER, role, bytes, 1024);
    }

    private static LanceCompactionFinalWorkerLease.Target worker(String key, long id) {
        return new LanceCompactionFinalWorkerLease.Target(key, new WorkerExecutionIdentity(
                new UUID(1, id).toString(), new UUID(2, id).toString()));
    }
}
