package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Arrays;
import java.util.HashSet;

/** The ordered original retained inputs of one already-issued successful producer. */
public final class OriginalArrowInputReceiptCodec {
    private static final int MAX_FRAGMENT_BYTES = 4 * 1024 * 1024;

    private OriginalArrowInputReceiptCodec() {}

    /** Decode the actual completed producer fragment before any winner election or commit side effect. */
    public static LanceOriginalArrowInputFragment require(TaskRequest issued, byte[] original) {
        return require(issued, decode(original));
    }

    /** Reopen canonical actual producer bytes from the durable original write intent. */
    public static LanceOriginalArrowInputFragment reopen(LanceWriteBinding original, byte[] receipt) {
        return reopen(original, decode(receipt));
    }

    private static LanceOriginalArrowInputFragment decode(byte[] original) {
        if (original == null || original.length == 0 || original.length > MAX_FRAGMENT_BYTES) {
            throw new IllegalArgumentException("Original Arrow producer receipt exceeds its bound");
        }
        try {
            var winner = LanceOriginalArrowInputFragment.parseFrom(original);
            if (!Arrays.equals(original, winner.toByteArray()) || !winner.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Original Arrow producer receipt is not canonical");
            }
            return winner;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Arrow producer receipt", malformed);
        }
    }

    /** Pure identity join; the durable task and provider authorities still own winner election and retention. */
    public static LanceOriginalArrowInputFragment require(TaskRequest issued, LanceOriginalArrowInputFragment winner) {
        var plan = OriginalArrowInputTaskPlan.require(issued);
        if (!plan.equals(winner.getIssuedTask())) {
            throw new IllegalArgumentException("Original Arrow receipt differs from actual Worker issuance");
        }
        return reopen(issued.getExecutionOptions().getWrite().getOutputBinding().getLance()
                .toBuilder().clearOriginalInputTask().build(), winner);
    }

    /** Reopens the bounded receipt from the durable original metadata allocation without redispatch. */
    public static LanceOriginalArrowInputFragment reopen(LanceWriteBinding original,
            LanceOriginalArrowInputFragment winner) {
        var bound = OriginalArrowInputTaskPlan.reopen(original, winner.getIssuedTask());
        var plan = bound.getOriginalInputTask();
        var allocation = original.getOriginalInputAllocation();
        if (winner.getContractVersion() != 1 || !winner.getTaskAttempt().equals(plan.getTaskAttempt())
                || !winner.getAllocationSha256().equals(ProtocolChecksums.sha256(plan.toByteArray()))
                || winner.getObjectsCount() == 0 || winner.getObjectsCount() > plan.getObjectUrisCount()) {
            throw new IllegalArgumentException("Original Arrow receipt differs from its issued task inventory");
        }
        long rows = 0;
        long bytes = 0;
        var identifiers = new HashSet<String>();
        for (int ordinal = 0; ordinal < winner.getObjectsCount(); ordinal++) {
            var object = winner.getObjects(ordinal);
            if (object.getObjectId().isBlank() || !identifiers.add(object.getObjectId())
                    || object.getOrdinal() != ordinal || !object.getOpaqueUri().equals(plan.getObjectUris(ordinal))
                    || !object.getObjectRole().equals("TABULAR_DATA")
                    || !object.getSourceObjectId().equals(plan.getTaskAttempt().getTaskId())
                    || object.getScope() != ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT
                    || !object.hasExactRevision() || !object.getEncryptionKeyRef().isEmpty()
                    || object.getChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                    || object.getChecksum().getDigest().size() != 32 || object.getRowCount() <= 0
                    || object.getSizeBytes() <= 0 || object.getSizeBytes() > allocation.getMaximumObjectBytes()
                    || object.getRowCount() > allocation.getMaximumRows() - rows
                    || object.getSizeBytes() > allocation.getMaximumTotalBytes() - bytes) {
                throw new IllegalArgumentException("Original Arrow receipt differs from its bounded allocated slot");
            }
            if (ArtifactStorageAuthorityContract.isOssCandidate(plan.getStorageAuthority())) {
                ArtifactStorageAuthorityContract.requireQualifiedTypedRevision(plan.getStorageAuthority(), object);
            } else {
                ArtifactStorageAuthorityContract.requireTypedRevision(plan.getStorageAuthority(), object);
            }
            rows += object.getRowCount();
            bytes += object.getSizeBytes();
        }
        if (rows != winner.getRowsWritten() || bytes != winner.getInputBytes()) {
            throw new IllegalArgumentException("Original Arrow receipt does not describe the complete producer input");
        }
        return winner;
    }
}
