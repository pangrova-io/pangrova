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
import java.util.HashSet;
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

    /** The append-file roster is additionally bounded by the complete 3072-byte signed control envelope. */
    public static final int MAX_ROSTER = 16;
    private static final ByteString ROSTER = SubmitTaskRequest.PAIMON_READ_PREFIX
            .concat(ByteString.copyFrom(new byte[32])).concat(ByteString.copyFromUtf8("R2"));

    public static boolean isRoster(ByteString approval) { return approval.startsWith(ROSTER); }

    public static List<DataSplit> requireSplits(TaskRequest task) {
        return requireSplits(task, 0, null);
    }

    static List<DataSplit> requireQualitySplits(TaskRequest task, int purpose, String expressionSha256) {
        if (purpose != 1 && purpose != 2) throw denied();
        return requireSplits(task, purpose, expressionSha256);
    }

    private static List<DataSplit> requireSplits(TaskRequest task, int purpose, String expressionSha256) {
        var splits = ManagedReadPlan.requireEnvelope(task, MAX_ROSTER);
        var first = splits.get(0);
        var ids = new HashSet<String>();
        var objects = new HashSet<String>();
        if (!isCandidate(task) || task.getResourceGrant().getObjectStoreWriteBytes() != 0
                || task.getResourceGrant().getNativeMemoryBytes() <= 0) throw denied();
        for (var split : splits) {
            if (!split.hasPaimonExactTableRoot() || split.hasExternalPaimonRead() || !split.getFileDetail().hasPaimon()
                    || !"paimon".equals(split.getConnectorId()) || !"paimon".equals(split.getCatalog().getConnectorProvider())
                    || ExactSourceReadContract.isPaimonLogicalRead(split) || !split.getCatalog().equals(first.getCatalog())
                    || !split.getSourceId().equals(first.getSourceId()) || !split.getSourceSnapshot().equals(first.getSourceSnapshot())
                    || !split.getPaimonExactTableRoot().equals(first.getPaimonExactTableRoot())
                    || split.getFileDetail().getPaimon().getSnapshotId() != first.getFileDetail().getPaimon().getSnapshotId()
                    || !ids.add(split.getSplitId()) || !objects.add(split.getOpaqueLocation())) throw denied();
            ExactSourceReadContract.require(split);
        }
        if (purpose == 0) PaimonForegroundPlan.require(task.getSubstraitPlan(), first.getSourceId());
        else IcebergQualityPlan.require(ManagedReadPlan.parse(task.getSubstraitPlan()), first.getSourceId(),
                purpose, expressionSha256);
        return List.copyOf(splits);
    }

    public static ByteString memberDigest(DataSplit split) {
        var member = ExactSourceReadContract.require(split);
        var digest = Sha256Digests.sha256();
        digest.update(HexFormat.of().parseHex(member.scopeSha256()));
        for (var text : List.of(member.objectKey(), member.versionId())) {
            var bytes = text.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        digest.update(ByteBuffer.allocate(Long.BYTES).putLong(member.sizeBytes()).array());
        return ByteString.copyFrom(digest.digest());
    }

    private static ByteString rosterDigest(String domain, List<ByteString> members) {
        var digest = Sha256Digests.sha256();
        digest.update(domain.getBytes(StandardCharsets.US_ASCII));
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(members.size()).array());
        members.forEach(value -> digest.update(value.asReadOnlyByteBuffer()));
        return ByteString.copyFrom(digest.digest());
    }

    /** Both verifier and issuer bind every original in its issued order, never just split zero. */
    public static ByteString prefix(TaskRequest task) {
        return prefix(task, requireSplits(task));
    }

    static ByteString qualityPrefix(TaskRequest task, int purpose, String expressionSha256) {
        return prefix(task, requireQualitySplits(task, purpose, expressionSha256));
    }

    private static ByteString prefix(TaskRequest task, List<DataSplit> splits) {
        var originals = splits.stream().map(split -> ByteString.copyFrom(Sha256Digests.sha256().digest(split.toByteArray()))).toList();
        var members = splits.stream().map(PaimonReadTaskContract::memberDigest).toList();
        var plan = task.getSubstraitPlanChecksum().getDigest();
        if (splits.size() == 1) return SubmitTaskRequest.PAIMON_READ_PREFIX.concat(plan).concat(originals.get(0)).concat(members.get(0));
        return ROSTER.concat(plan).concat(rosterDigest("PANGROVA-PAIMON-SPLITS-V2\0", originals))
                .concat(rosterDigest("PANGROVA-PAIMON-MEMBERS-V2\0", members));
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected exact physical members from one Paimon publication");
    }

    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        var expected = prefix(task);
        if (!approval.startsWith(expected) || approval.size() == expected.size()) {
            throw new IllegalArgumentException("Paimon plan, split or object differs from the approved original");
        }
        return CanonicalTaskAdmissionSeals.create(task);
    }
}
