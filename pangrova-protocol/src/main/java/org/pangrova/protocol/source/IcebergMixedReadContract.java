package org.pangrova.protocol.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.DeleteFileDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

/** Validates the original bounded v2 mixed READ. This contract does not admit or place a Worker. */
@Internal
public final class IcebergMixedReadContract {
    // A retained batch may need both the native position storage and its filtering representation.
    private static final int POSITION_RESERVATION_BYTES = 16;

    private IcebergMixedReadContract() {}

    public static boolean hasPositions(DataSplit split) {
        return split.getFileDetail().getIceberg().getDeleteFilesList().stream()
                .anyMatch(DeleteFileDetail::hasPositionDependency);
    }

    /** Checks the grant using policy limits supplied by the independently installed reader, not the request. */
    public static DataSplit requireTask(TaskRequest task, long maximumPositionRows, long reservedEqualityBytes) {
        return requireTask(task, maximumPositionRows, reservedEqualityBytes, false);
    }

    /** Checks the same original grant, with every split marked for the same external OSS registration. */
    public static DataSplit requireExternalTask(
            TaskRequest task, long maximumPositionRows, long reservedEqualityBytes) {
        return requireTask(task, maximumPositionRows, reservedEqualityBytes, true);
    }

    private static DataSplit requireTask(TaskRequest task, long maximumPositionRows, long reservedEqualityBytes,
            boolean external) {
        var grant = task.getResourceGrant();
        long memory = grant.getNativeMemoryBytes();
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ || task.getSplitsCount() == 0
                || task.hasWorkerLocalCopyInput() || task.hasCdcIngest() || task.hasCompactionStage()
                || task.getExecutionOptions().hasWrite() || task.getOperatorBindingsCount() != 0
                || task.getSecurity().getTenantId().isBlank() || grant.getObjectStoreReadBytes() <= 0
                || maximumPositionRows <= 0 || reservedEqualityBytes <= 0 || reservedEqualityBytes >= memory
                || maximumPositionRows > (memory - reservedEqualityBytes) / POSITION_RESERVATION_BYTES) {
            throw new IllegalArgumentException("Exact Iceberg mixed deletes require a bounded original READ grant");
        }
        var source = task.getSplitsList().stream().filter(IcebergMixedReadContract::hasPositions).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Missing original Iceberg mixed split"));
        long bytes = grant.getObjectStoreReadBytes();
        long rows = maximumPositionRows;
        for (var split : task.getSplitsList()) {
            IcebergEqualityReadContract.requireSameSource(source, split);
            var revision = external ? requireExternalSplit(split)
                    : hasPositions(split) ? ExactSourceReadContract.inspectIcebergMixedCandidate(split)
                    : IcebergEqualityReadContract.isCandidate(split)
                            ? ExactSourceReadContract.inspectIcebergEqualityCandidate(split)
                            : ExactSourceReadContract.require(split);
            bytes = chargeBytes(bytes, revision.sizeBytes());
            for (var file : split.getFileDetail().getIceberg().getDeleteFilesList()) {
                bytes = chargeBytes(bytes, file.getFileSize());
                if (file.hasPositionDependency()) {
                    if (rows < file.getRecordCount()) {
                        throw new IllegalArgumentException("Exact Iceberg positions exceed the original decoder grant");
                    }
                    rows -= file.getRecordCount();
                }
            }
        }
        return source;
    }

    private static org.pangrova.common.file.ExactObjectRevision requireExternalSplit(DataSplit split) {
        var revision = ExactSourceReadContract.inspectExternalIcebergMixedCandidate(split);
        if (revision.provider() != StorageType.OSS) {
            throw new IllegalArgumentException("External Iceberg mixed READ requires original OSS objects");
        }
        return revision;
    }

    private static long chargeBytes(long remaining, long bytes) {
        if (bytes <= 0 || remaining < bytes) {
            throw new IllegalArgumentException("Exact Iceberg mixed files exceed the original I/O grant");
        }
        return remaining - bytes;
    }
}
