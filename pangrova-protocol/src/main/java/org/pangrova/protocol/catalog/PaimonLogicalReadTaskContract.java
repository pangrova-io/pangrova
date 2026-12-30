package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;

/** One foreground fixed-PK read: input units are whole native buckets, never interchangeable physical rows. */
public final class PaimonLogicalReadTaskContract {
    public static final ByteString MARKER = ByteString.copyFrom(new byte[] {(byte) 0xff,'P','L','R'});
    public static final int MAX_MEMBERS = 16;
    public static final String WINDOW = "paimon-logical-read/v1";
    private PaimonLogicalReadTaskContract() {}

    public static boolean candidate(TaskRequest task) {
        return PaimonReadTaskContract.isCandidate(task)
                && task.getSplitsList().stream().anyMatch(ExactSourceReadContract::isPaimonLogicalRead);
    }

    public static List<DataSplit> requireSplits(TaskRequest task) {
        var splits = ManagedReadPlan.requireEnvelope(task, MAX_MEMBERS);
        if (!candidate(task) || task.getResourceGrant().getObjectStoreWriteBytes() != 0
                || task.getResourceGrant().getNativeMemoryBytes() <= 0) throw denied();
        var provider=checkNativeBuckets(task,splits);
        if(provider==StorageType.OSS) PaimonOssLogicalReadContract.requireTask(task);
        else if(provider!=StorageType.S3) throw denied();
        PaimonForegroundPlan.require(task.getSubstraitPlan(), splits.get(0).getSourceId());
        return splits;
    }

    /** Pure physical membership check. It does not classify a task or grant either read or write access. */
    static StorageType checkNativeBuckets(TaskRequest task,List<DataSplit> splits) {
        if(splits.isEmpty() || splits.size()>MAX_MEMBERS) throw denied();
        var first = splits.get(0);
        var provider = ExactSourceReadContract.require(first).provider();
        var scope = ExactSourceReadContract.require(first).scopeSha256();
        var buckets = new HashSet<Integer>();
        var paths = new HashSet<String>();
        var ids = new HashSet<String>();
        long bytes = 0;
        for (var split : splits) {
            var physical = split.getFileDetail().getPaimon();
            if (!"paimon".equals(split.getConnectorId()) || !split.hasPaimonExactTableRoot()
                    || !"paimon".equals(split.getCatalog().getConnectorProvider()) || split.hasExternalPaimonRead()
                    || !split.getCatalog().equals(first.getCatalog()) || !split.getSourceId().equals(first.getSourceId())
                    || !split.getSourceSnapshot().equals(first.getSourceSnapshot())
                    || !split.getPaimonExactTableRoot().equals(first.getPaimonExactTableRoot())
                    || !ExactSourceReadContract.isPaimonLogicalRead(split) || physical.getDeletionVectorsEnabled()
                    || physical.getReadMode()!=PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY || !physical.getNeedsMerge()
                    || physical.getMergeEngine()!=PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE
                    || physical.getChangelogProducer()!=PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE
                    || physical.getSnapshotId()<=0 || !Long.toString(physical.getSnapshotId()).equals(split.getSourceSnapshot())
                    || physical.getBucketId()<0 || physical.getPrimaryKeysCount()==0
                    || !physical.getPrimaryKeysList().equals(first.getFileDetail().getPaimon().getPrimaryKeysList())
                    || !buckets.add(physical.getBucketId()) || !ids.add(split.getSplitId())) throw denied();
            var exacts = ExactSourceReadContract.memberRevisions(split);
            if (exacts.isEmpty() || exacts.size()>MAX_MEMBERS-paths.size()) throw denied();
            for (var member : exacts) {
                if (member.provider()!=provider || !member.scopeSha256().equals(scope)
                        || !paths.add(member.objectKey()) || member.sizeBytes()<=0) throw denied();
                bytes=Math.addExact(bytes,member.sizeBytes());
            }
        }
        if(bytes>task.getResourceGrant().getObjectStoreReadBytes()) throw denied();
        return provider;
    }

    public static ByteString prefix(TaskRequest task) {
        var splits=requireSplits(task);
        return MARKER.concat(task.getSubstraitPlanChecksum().getDigest()).concat(groupDigests(splits));
    }

    static ByteString groupDigests(List<DataSplit> splits) {
        var originals = framed("PANGROVA-PAIMON-LOGICAL-SPLITS-V1\0",splits.size());
        var members = framed("PANGROVA-PAIMON-LOGICAL-MEMBERS-V1\0",splits.size());
        for(var split:splits){
            originals.update(Sha256Digests.sha256().digest(split.toByteArray()));
            var exacts=ExactSourceReadContract.memberRevisions(split);
            members.update(integer(exacts.size()));
            exacts.forEach(member->members.update(memberDigest(member).asReadOnlyByteBuffer()));
        }
        return ByteString.copyFrom(originals.digest())
                .concat(ByteString.copyFrom(members.digest()));
    }

    public static ByteString memberDigest(ExactObjectRevision member) {
        var d=Sha256Digests.sha256();d.update(HexFormat.of().parseHex(member.scopeSha256()));
        for(var field:List.of(member.objectKey(),member.versionId())) {
            var text=field.getBytes(StandardCharsets.UTF_8);d.update(integer(text.length));d.update(text);
        }
        d.update(ByteBuffer.allocate(Long.BYTES).putLong(member.sizeBytes()).array());return ByteString.copyFrom(d.digest());
    }
    private static byte[] integer(int v){return ByteBuffer.allocate(Integer.BYTES).putInt(v).array();}
    private static MessageDigest framed(String domain,int count) {
        var digest=Sha256Digests.sha256();digest.update(domain.getBytes(StandardCharsets.US_ASCII));digest.update(integer(count));return digest;
    }
    public static TaskAdmissionSealRequest require(TaskRequest task,ByteString approval) {
        var prefix=prefix(task);
        if (!approval.startsWith(prefix) || approval.size()<=prefix.size()) throw denied();
        return CanonicalTaskAdmissionSeals.create(task);
    }
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Expected a complete original native Paimon fixed-PK bucket roster");}
}
