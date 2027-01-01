package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.io.IOException;
import java.io.InputStream;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** An original issuance locator for an authenticated Worker call, not an execution or publication grant. */
@Internal
public record LanceCompactionFinalCommand(int version, LanceFinalizationRole role, UUID run, String intentSha256,
        String invocationId, String requestSha256) {
    public static final String PATH = "/v1/task/maintenance/lance-finalization";
    public static final String REPLY_SUFFIX = "/reply";
    public static final String JOINED_CODE = "LANCE_FINALIZATION_OWNER_RELEASED";
    public static final int MAX_BYTES = 4096;
    private static final int VERSION = 1;

    public LanceCompactionFinalCommand {
        if (version != VERSION || invocationId == null || !invocationId.matches("[a-f0-9]{32}")) {
            throw new IllegalArgumentException("Invalid Lance maintenance invocation frame");
        }
        Objects.requireNonNull(role);
        Objects.requireNonNull(run);
        Sha256Digests.requireSha256(intentSha256, "original Lance publication intent");
        Sha256Digests.requireSha256(requestSha256, "original Lance invocation request");
    }

    /** Builds a locator for the exact durable issuance, without transferring its catalog or credentials. */
    public static LanceCompactionFinalCommand from(LanceFinalizationRole role, SourcePrepareInvocation issued) {
        var locator = new LanceCompactionFinalCommand(VERSION, role, UUID.fromString(issued.executionId()),
                issued.fingerprint(), issued.invocationId(), HexFormat.of().formatHex(issued.requestSha256()));
        locator.requireOriginal(role, issued);
        return locator;
    }

    /** Bounded transport payload; the receiver must still fetch its original role from the current authority. */
    public void writeTo(java.io.OutputStream output) throws IOException {
        CompactionStageFrames.encode(this, MAX_BYTES).writeTo(output);
    }

    /** Parse only the locator, before resolving any original execution scope or touching the filesystem. */
    public static LanceCompactionFinalCommand decode(InputStream input) throws IOException {
        var result = CompactionStageFrames.read(input, MAX_BYTES, LanceCompactionFinalCommand.class);
        if (result == null) throw new IOException("Missing Lance maintenance invocation frame");
        return result;
    }

    /** Does not authenticate the caller; checks correspondence with an already resolved durable invocation. */
    public void requireOriginal(LanceFinalizationRole expected, SourcePrepareInvocation issued) {
        if (role != expected || !run.toString().equals(issued.executionId())
                || !intentSha256.equals(issued.fingerprint()) || !invocationId.equals(issued.invocationId())
                || !Sha256Digests.equalSha256(requestSha256, HexFormat.of().formatHex(issued.requestSha256()))
                || pageIndex(role) != issued.pageIndex() || !afterPath(role).equals(issued.afterPath())) {
            throw new IllegalArgumentException("Lance maintenance command differs from its original issuance");
        }
    }

    /** The original role and invocation own a distinct private control task, not a rewrite task. */
    public String taskId() {
        return "lance-finalization-" + run + "-" + pageIndex(role) + "-" + invocationId;
    }

    /** Derive the one admitted seal before the original assignment is recorded. */
    public TaskAdmissionSealRequest seal(LanceCompactionFinalWorkerLease assignment) {
        var owner = assignment.owner();
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId(taskId())
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(assignment.controlEpoch())
                .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                        .setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(assignment.target().identity().toProto()).build();
        return seal(attempt, assignment);
    }

    /** Confirms a seal belongs to this durable invocation and exact current assignment. */
    public TaskAdmissionSealRequest seal(TaskAttemptId attempt, LanceCompactionFinalWorkerLease assignment) {
        var owner = assignment.owner();
        var supplied = attempt.getExecutionOwner();
        if (assignment.role() != role || !run.toString().equals(owner.executionId())
                || !owner.executionId().equals(attempt.getQueryOrJobId())
                || !owner.ownerId().equals(supplied.getOwnerId())
                || !owner.ownerIncarnation().equals(supplied.getOwnerIncarnation())
                || owner.fencingToken() != supplied.getFencingToken()
                || assignment.controlEpoch() != attempt.getControlEpoch()
                || !assignment.target().identity().toProto().equals(attempt.getWorkerExecutionIdentity())) {
            throw new IllegalArgumentException("Lance finalization seal changed the original Worker assignment");
        }
        var digest = Sha256Digests.sha256();
        for (String field : new String[] {"pangrova.lance.finalization-admission.v1", run.toString(),
                role.name(), intentSha256, invocationId, requestSha256, assignment.target().workerId(),
                Sha256Digests.sha256Hex(attempt.toByteArray()), Long.toString(assignment.deadlineEpochMs())}) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        if (assignment.indexedSpillBytes() != 0) {
            Sha256Digests.updateUtf8Frame(digest, "indexed-spill-v1");
            Sha256Digests.updateUtf8Frame(digest, Long.toString(assignment.indexedSpillBytes()));
        }
        var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(assignment.deadlineEpochMs())
                .setCanonicalRequestChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(digest.digest())))
                .build();
        CanonicalTaskAdmissionSeals.validate(seal, taskId());
        return seal;
    }

    /** Reject a different persisted task, deadline or original V51 request. */
    public void requireSeal(TaskAdmissionSealRequest original, LanceCompactionFinalWorkerLease assignment) {
        if (!seal(original.getAttempt(), assignment).equals(original)) {
            throw new IllegalArgumentException("Lance finalization differs from its original task admission seal");
        }
    }

    /** The existing durable page discriminator for this role. */
    public static int pageIndex(LanceFinalizationRole role) {
        return switch (role) {
            case PRODUCER -> 1;
            case OBSERVER -> 2;
        };
    }

    /** The existing durable path discriminator for this role. */
    public static String afterPath(LanceFinalizationRole role) {
        return switch (role) {
            case PRODUCER -> "_pangrova/maintenance/finalization/producer";
            case OBSERVER -> "_pangrova/maintenance/finalization/observer";
        };
    }
}
