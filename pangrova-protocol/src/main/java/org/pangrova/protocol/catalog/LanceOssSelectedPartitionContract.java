package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

/** Shape and bounds of one original, version-pinned OSS Lance page. This is not a Worker or provider grant. */
@Internal
public final class LanceOssSelectedPartitionContract {
    private LanceOssSelectedPartitionContract() {}

    /** Detect the required protected projection. This check alone grants no read or mutation authority. */
    public static boolean isStableTarget(DataSplit split) {
        return isCandidate(split) && split.getFileDetail().getScanPartition().getExactReadReceipts()
                .getPhysicalProjectionList().contains(ConnectorTableHandle.STABLE_ROW_ID);
    }

    /** Require the complete physical read, one original parent, and one shared object-read grant. */
    public static AcceptedSourceSnapshot requireStableTarget(TaskRequest task) {
        if (task.getSplitsCount() == 0 || task.getExecutionOptions().getDirectResultOutput()) throw wrongPage();
        var projection = requireProjection(task);
        var parent = task.getSplits(0).getFileDetail().getScanPartition().getAcceptedSnapshot();
        var partitions = new java.util.HashSet<Long>();
        long bytes = 0;
        for (var split : task.getSplitsList()) {
            var partition = split.getFileDetail().getScanPartition();
            if (!isStableTarget(split) || !parent.equals(partition.getAcceptedSnapshot())
                    || !split.getSourceId().equals(task.getSplits(0).getSourceId())
                    || !partitions.add(partition.getPartitionId())) {
                throw wrongPage();
            }
            bytes = Math.addExact(bytes, requireSelection(task, split, projection).objectBytes());
        }
        if (bytes > task.getResourceGrant().getObjectStoreReadBytes()) throw wrongPage();
        return SourceSnapshotCodec.decode(parent, task.getSplits(0).getCatalog());
    }

    public record Selection(AcceptedSourceSnapshot source,
            NativeDatasetReadReceiptCodec.SelectedReadReceipts receipts, long objectBytes) {}

    /** An OSS accepted partition must use the independent read lane even if its selection receipts are absent. */
    public static boolean isCandidate(DataSplit split) {
        var detail = split.getFileDetail();
        return detail.hasScanPartition() && detail.getScanPartition().hasAcceptedSnapshot()
                && detail.getScanPartition().getAcceptedSnapshot().getDatasetUri().startsWith("oss://");
    }

    /** The original Dataset page already owns the plan, result route, and immutable resource reservation. */
    public static Selection requirePage(TaskRequest task) {
        if (task.getSplitsCount() != 1 || isStableTarget(task.getSplits(0))) throw wrongPage();
        return requireSelection(task, task.getSplits(0), requireProjection(task));
    }

    private static NativeDatasetReadPlanCodec.PhysicalProjection requireProjection(TaskRequest task) {
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ
                || task.hasWorkerLocalCopyInput() || task.hasCdcIngest() || task.hasCompactionStage()
                || task.getExecutionOptions().hasWrite() || task.getOperatorBindingsCount() != 0
                || task.getWorkerLocalStorageBindingsCount() != 0 || task.getSubstraitPlan().isEmpty()
                || task.getResourceGrant().getNativeMemoryBytes() <= 0
                || task.getResourceGrant().getObjectStoreReadBytes() <= 0
                || task.getResourceGrant().getObjectStoreWriteBytes() != 0) {
            throw wrongPage();
        }
        try {
            return NativeDatasetReadPlanCodec.physicalProjection(SubstraitPlanCodec.parse(task.getSubstraitPlan()));
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Lance OSS selected page plan", malformed);
        }
    }

    private static Selection requireSelection(TaskRequest task, DataSplit split,
            NativeDatasetReadPlanCodec.PhysicalProjection projection) {
        var detail = split.getFileDetail();
        var partition = detail.getScanPartition();
        if (!isCandidate(split) || !split.hasCatalog() || !partition.hasExactReadReceipts()
                || detail.getFileFormat() != FileFormat.FILE_FORMAT_LANCE
                || split.getStartOffset() != 0 || split.getLength() != 0) {
            throw wrongPage();
        }
        var source = SourceSnapshotCodec.decode(partition.getAcceptedSnapshot(), split.getCatalog());
        var root = StorageObjectScope.canonical("oss", source.datasetUri());
        if (root.getRawPath().length() <= 1 || source.datasetUri().endsWith("/")
                || !source.tenant().equals(task.getSecurity().getTenantId())
                || !source.datasetUri().equals(split.getOpaqueLocation())
                || !Long.toString(source.version()).equals(split.getSourceSnapshot())
                || !split.getDataObjectId().equals(source.tableId() + ":" + source.version() + ":"
                        + partition.getPartitionId())) {
            throw wrongPage();
        }
        DataSplitProtoCodec.requireStableSplitId(split);
        if (!projection.requireSplit(split).equals(partition.getExactReadReceipts().getPhysicalProjectionList())) {
            throw wrongPage();
        }
        var selected = NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition);
        if (selected.manifest().revision().provider() != StorageType.OSS) throw wrongPage();
        long bytes = selected.manifest().revision().sizeBytes();
        for (var object : selected.objects()) {
            if (object.revision().provider() != StorageType.OSS) throw wrongPage();
            bytes = Math.addExact(bytes, object.revision().sizeBytes());
        }
        if (bytes > task.getResourceGrant().getObjectStoreReadBytes()) throw wrongPage();
        return new Selection(source, selected, bytes);
    }

    private static IllegalArgumentException wrongPage() {
        return new IllegalArgumentException("Expected the original qualified immutable Lance OSS selected page");
    }
}
