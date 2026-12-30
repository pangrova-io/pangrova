package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

/** One retained append file selected from an authorized Meta publication. */
@Internal
public final class PaimonReadTaskContract {
    private PaimonReadTaskContract() {}

    public static boolean isCandidate(TaskRequest task) {
        return task.getTaskKind() == TaskKind.TASK_KIND_READ && task.getSplitsList().stream()
                .anyMatch(split -> split.getFileDetail().hasPaimon() && !split.hasExternalPaimonRead()
                        && split.hasExactSourceRevision());
    }

    public static DataSplit requireShape(TaskRequest task) {
        var split = ManagedReadPlan.requireEnvelope(task);
        if (!isCandidate(task) || !split.hasPaimonExactTableRoot()
                || !"paimon".equals(split.getCatalog().getConnectorProvider())
                || ExactSourceReadContract.isPaimonLogicalRead(split)
                || task.getResourceGrant().getObjectStoreWriteBytes() != 0
                || task.getResourceGrant().getNativeMemoryBytes() <= 0) {
            throw new IllegalArgumentException("Expected an exact foreground Paimon append file");
        }
        ManagedReadPlan.requireCount(task.getSubstraitPlan(), split.getSourceId());
        ExactSourceReadContract.require(split);
        return split;
    }

    /** Reproduce the same scope, key, version and size digest as the same-view Meta slot lookup. */
    public static ByteString prefix(TaskRequest task) {
        var split = requireShape(task);
        var member = ExactSourceReadContract.require(split);
        var digest = Sha256Digests.sha256();
        digest.update(HexFormat.of().parseHex(member.scopeSha256()));
        for (var text : List.of(member.objectKey(), member.versionId())) {
            var bytes = text.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        digest.update(ByteBuffer.allocate(Long.BYTES).putLong(member.sizeBytes()).array());
        return SubmitTaskRequest.PAIMON_READ_PREFIX.concat(task.getSubstraitPlanChecksum().getDigest())
                .concat(ByteString.copyFrom(Sha256Digests.sha256().digest(split.toByteArray())))
                .concat(ByteString.copyFrom(digest.digest()));
    }

    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        var expected = prefix(task);
        if (!approval.startsWith(expected) || approval.size() == expected.size()) {
            throw new IllegalArgumentException("Paimon plan, split or object differs from the approved original");
        }
        return CanonicalTaskAdmissionSeals.create(task);
    }
}
