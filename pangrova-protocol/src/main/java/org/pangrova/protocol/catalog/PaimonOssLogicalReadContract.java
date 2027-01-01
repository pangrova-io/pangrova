package org.pangrova.protocol.catalog;
import org.pangrova.protocol.source.ExactSourceReadContract;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HashSet;

/** Original source identity, split shape and aggregate object budget for fixed-PK logical reads on OSS. */
@Internal
public final class PaimonOssLogicalReadContract {
    private PaimonOssLogicalReadContract() {}

    /** Recognizes the existing complete exact logical shape, without admitting a reader or a Worker. */
    public static boolean isCandidate(DataSplit split) {
        return split.hasPaimonExactTableRoot() && ExactSourceReadContract.isPaimonLogicalRead(split)
                && split.getExactSourceRevision().getProvider() == ExactObjectRevisionRef.Provider.PROVIDER_OSS;
    }

    public static boolean containsCandidate(TaskRequest task) {
        return task.getSplitsList().stream().anyMatch(PaimonOssLogicalReadContract::isCandidate);
    }

    /** Resolves the exact retained source identity from the original logical split. */
    public static PaimonOssLogicalReadSource source(DataSplit split, String tenant) {
        if (!isCandidate(split)) throw unsupported();
        var primary = ExactSourceReadContract.require(split);
        return new PaimonOssLogicalReadSource(split.getCatalog(), tenant, split.getPaimonExactTableRoot(),
                primary.scopeSha256());
    }

    /** One original logical read covers one retained root and every exact member within the already granted budget. */
    public static PaimonOssLogicalReadSource requireTask(TaskRequest task) {
        requireRead(task);
        return exactInputs(task);
    }

    /** Structural input validation, not a Worker or SDK permission. Never admits a generic WRITE. */
    public static PaimonOssLogicalReadSource fixedMutationInputs(TaskRequest task) {
        if (!PaimonMutationTaskContract.candidate(task) || task.getSplitsCount()==0
                || task.hasWorkerLocalCopyInput() || task.hasCdcIngest() || task.hasCompactionStage()
                || task.getOperatorBindingsCount()!=0 || task.getResourceGrant().getNativeMemoryBytes()<=0
                || task.getResourceGrant().getObjectStoreReadBytes()<=0 || task.getResourceGrant().getObjectStoreWriteBytes()<=0
                || task.getResourceGrant().getSpillBytes()<=0 || !task.getExecutionOptions().getWrite().getOutputBinding().hasConnector()) throw unsupported();
        var write=task.getExecutionOptions().getWrite();
        if (!write.getOutputBinding().getConnector().getCatalog().equals(task.getSplits(0).getCatalog())
                || !write.getTargetTable().equals(task.getSplits(0).getSourceId())
                || PaimonLogicalReadTaskContract.checkNativeBuckets(task,task.getSplitsList())!=StorageType.OSS) throw unsupported();
        return exactInputs(task);
    }

    private static PaimonOssLogicalReadSource exactInputs(TaskRequest task) {
        var tenant = task.getSecurity().getTenantId();
        var origin = source(task.getSplits(0), tenant);
        long maximum = task.getResourceGrant().getObjectStoreReadBytes();
        long bytes = 0;
        var seen = new HashSet<ExactObjectRevision>();
        for (var split : task.getSplitsList()) {
            if (!origin.equals(source(split, tenant))) throw unsupported();
            for (var member : ExactSourceReadContract.memberRevisions(split)) {
                if (member.provider() != StorageType.OSS || !origin.scopeSha256().equals(member.scopeSha256())) {
                    throw unsupported();
                }
                if (seen.add(member)) {
                    bytes = Math.addExact(bytes, member.sizeBytes());
                    if (bytes > maximum) throw unsupported();
                }
            }
        }
        return origin;
    }

    private static void requireRead(TaskRequest task) {
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ || task.getSplitsCount() == 0
                || task.hasWorkerLocalCopyInput() || task.hasCdcIngest() || task.hasCompactionStage()
                || task.getExecutionOptions().hasWrite() || task.getOperatorBindingsCount() != 0
                || task.getResourceGrant().getNativeMemoryBytes() <= 0
                || task.getResourceGrant().getObjectStoreReadBytes() <= 0) {
            throw unsupported();
        }
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Expected one qualified original Paimon OSS logical read cohort");
    }
}
