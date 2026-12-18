package org.pangrova.protocol.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

/** Narrow original exact Iceberg read envelope, distinct from ordinary scans and external exports. */
@Internal
public final class IcebergEqualityReadContract {
    private IcebergEqualityReadContract() {}

    public static boolean isCandidate(DataSplit split) {
        return split.hasIcebergExactTableRoot() && split.getFileDetail().getIceberg().getDeleteFilesList()
                .stream().anyMatch(file -> file.hasEqualityDependency());
    }

    public static boolean containsCandidate(TaskRequest task) {
        return task.getSplitsList().stream().anyMatch(IcebergEqualityReadContract::isCandidate);
    }

    /** Validates shape and original minimum read bytes; neither places nor admits the task. */
    public static DataSplit requireTask(TaskRequest task) {
        var grant = task.getResourceGrant();
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ || task.getSplitsCount() == 0
                || task.hasWorkerLocalCopyInput() || task.hasCdcIngest() || task.hasCompactionStage()
                || task.getExecutionOptions().hasWrite() || task.getOperatorBindingsCount() != 0
                || grant.getNativeMemoryBytes() <= 0 || grant.getObjectStoreReadBytes() <= 0
                || task.getSecurity().getTenantId().isBlank()) {
            throw new IllegalArgumentException("Exact Iceberg equality requires an original bounded READ");
        }
        var original = task.getSplitsList().stream().filter(IcebergEqualityReadContract::isCandidate)
                .findFirst().orElseThrow(() -> new IllegalArgumentException("Missing original Iceberg equality split"));
        long remaining = grant.getObjectStoreReadBytes();
        for (var split : task.getSplitsList()) {
            requireSameSource(original, split);
            var revision = isCandidate(split) ? ExactSourceReadContract.inspectIcebergEqualityCandidate(split)
                    : ExactSourceReadContract.require(split);
            remaining = reserve(remaining, revision.sizeBytes());
            for (var dependency : split.getFileDetail().getIceberg().getDeleteFilesList()) {
                remaining = reserve(remaining, dependency.getFileSize());
            }
        }
        return original;
    }

    /** A co-located plain file must be from the same immutable read scope as the equality-dependent files. */
    public static void requireSameSource(DataSplit original, DataSplit split) {
        if (!split.hasIcebergExactTableRoot() || !split.getCatalog().equals(original.getCatalog())
                || !split.getSourceId().equals(original.getSourceId())
                || !split.getSourceSnapshot().equals(original.getSourceSnapshot())
                || !split.getIcebergExactTableRoot().equals(original.getIcebergExactTableRoot())
                || split.hasExternalIcebergRead() != original.hasExternalIcebergRead()
                || !split.getExternalIcebergRead().equals(original.getExternalIcebergRead())
                || !split.hasExactSourceRevision()
                || split.getExactSourceRevision().getProvider() != original.getExactSourceRevision().getProvider()
                || !split.getExactSourceRevision().getScopeSha256()
                        .equals(original.getExactSourceRevision().getScopeSha256())) {
            throw new IllegalArgumentException("Iceberg equality task must remain on its original retained source");
        }
    }

    private static long reserve(long remaining, long bytes) {
        if (bytes <= 0 || remaining < bytes) {
            throw new IllegalArgumentException("Exact Iceberg equality objects exceed the original I/O grant");
        }
        return remaining - bytes;
    }
}
