package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.UUID;

/** Bounded planner locator; never a Worker grant, retained receipt or authorization material. */
@Internal
public record LanceRecordedPlanningCommand(int version, UUID run, String originalScopeSha256) {
    public static final String PATH = "/v1/task/maintenance/lance-recorded-planning";
    public static final int MAX_BYTES = 4096;
    public static final String JOINED_CODE = "RECORDED_LANCE_PLANNING_JOINED";
    private static final int VERSION = 1;

    public LanceRecordedPlanningCommand {
        if (version != VERSION) throw new IllegalArgumentException("Unsupported Lance recorded planning command");
        Objects.requireNonNull(run);
        Sha256Digests.requireSha256(originalScopeSha256, "original Lance planning scope");
    }

    /** Generates only the locator of already authorized original planning. */
    public static LanceRecordedPlanningCommand from(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource original, LanceOrdinaryRewriteGroup.Profile profile) {
        return new LanceRecordedPlanningCommand(VERSION, request.run().runId(),
                LanceRecordedPlanObservation.scopeDigest(request, original, profile));
    }

    /** Checks the selected original resolved authority before starting any Native read. */
    public void requireOriginal(CompactionPlanningRequest request, LanceCompactionAuthority.StageSource original,
            LanceOrdinaryRewriteGroup.Profile profile) {
        if (!run.equals(request.run().runId()) || !Sha256Digests.equalSha256(originalScopeSha256,
                LanceRecordedPlanObservation.scopeDigest(request, original, profile))) {
            throw new IllegalArgumentException("Lance planner command differs from its original authorized run");
        }
    }

    /** The one original planning task for this run; cannot collide with a rewrite-group identifier. */
    public String taskId() {
        return "lance-recorded-planning-" + run;
    }

    /** Encodes the exact locator in the existing task journal's separate private-command admission domain. */
    public TaskAdmissionSealRequest seal(TaskAttemptId attempt, long deadlineEpochMs) {
        Objects.requireNonNull(attempt);
        var expected = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(deadlineEpochMs)
                .setCanonicalRequestChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(admissionScopeSha256(attempt, deadlineEpochMs))))
                .build();
        CanonicalTaskAdmissionSeals.validate(expected, taskId());
        if (!run.toString().equals(attempt.getQueryOrJobId()) || !attempt.hasWorkerExecutionIdentity()) {
            throw new IllegalArgumentException("Lance planning seal lacks its original Worker assignment");
        }
        return expected;
    }

    /** Confirm the exact durable seal independently resolved by the original assigned Worker. */
    public void requireSeal(TaskAdmissionSealRequest original, long deadlineEpochMs) {
        if (!seal(original.getAttempt(), deadlineEpochMs).equals(original)) {
            throw new IllegalArgumentException("Lance planning differs from its original task admission seal");
        }
    }

    private byte[] admissionScopeSha256(TaskAttemptId attempt, long deadlineEpochMs) {
        var digest = Sha256Digests.sha256();
        for (String field : new String[] {"pangrova.lance.recorded-planning-admission.v1", run.toString(),
                originalScopeSha256, Sha256Digests.sha256Hex(attempt.toByteArray()), Long.toString(deadlineEpochMs)}) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        return digest.digest();
    }

    /** Sends no credential or provider descriptor in the selector. */
    public CompactionStageFrames.Frame encode() throws IOException {
        return CompactionStageFrames.encode(this, MAX_BYTES);
    }

    /** Checks the exact existing bound before command resolution. */
    public static LanceRecordedPlanningCommand decode(InputStream input) throws IOException {
        var command = CompactionStageFrames.read(input, MAX_BYTES, LanceRecordedPlanningCommand.class);
        if (command == null) throw new IOException("Missing original Lance planning command");
        return command;
    }
}
