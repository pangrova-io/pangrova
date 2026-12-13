package org.pangrova.protocol.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import com.google.protobuf.InvalidProtocolBufferException;

/** Shape and bounds of one original, version-pinned OSS Lance page. This is not a Worker or provider grant. */
@Internal
public final class LanceOssSelectedPartitionContract {
    private LanceOssSelectedPartitionContract() {}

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
        if (task.getTaskKind() != TaskKind.TASK_KIND_READ || task.getSplitsCount() != 1
                || task.hasWorkerLocalCopyInput() || task.hasCdcIngest() || task.hasCompactionStage()
                || task.getExecutionOptions().hasWrite() || task.getOperatorBindingsCount() != 0
                || task.getWorkerLocalStorageBindingsCount() != 0 || task.getSubstraitPlan().isEmpty()
                || task.getResourceGrant().getNativeMemoryBytes() <= 0
                || task.getResourceGrant().getObjectStoreReadBytes() <= 0
                || task.getResourceGrant().getObjectStoreWriteBytes() != 0) {
            throw wrongPage();
        }
        var split = task.getSplits(0);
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
        try {
            var projection = NativeDatasetReadPlanCodec.physicalProjection(
                    SubstraitPlanCodec.parse(task.getSubstraitPlan()));
            if (!projection.requireSplit(split).equals(partition.getExactReadReceipts().getPhysicalProjectionList())) {
                throw wrongPage();
            }
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Lance OSS selected page plan", malformed);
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
