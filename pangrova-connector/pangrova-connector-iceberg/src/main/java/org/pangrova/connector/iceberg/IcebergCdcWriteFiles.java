package org.pangrova.connector.iceberg;

import org.pangrova.protocol.catalog.enums.IcebergCdcSlotKind;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.Table;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.write.IcebergCdcPositionProof;
import org.pangrova.protocol.catalog.IcebergCdcWorkerWriteReceipt;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** The actual original SDK CDC mutation, not the ordinary append/overwrite fragment grammar. */
final class IcebergCdcWriteFiles {
    private IcebergCdcWriteFiles() {}

    record Mutation(List<DataFile> data, List<DeleteFile> deletes, Set<String> referenced) {
        Mutation {
            data = List.copyOf(data);
            deletes = List.copyOf(deletes);
            referenced = Set.copyOf(referenced);
        }

        List<ContentFile<?>> files() {
            var files = new ArrayList<ContentFile<?>>();
            files.addAll(data);
            files.addAll(deletes);
            return List.copyOf(files);
        }

        String operation() {
            return data.isEmpty() ? DataOperations.DELETE
                    : deletes.isEmpty() ? DataOperations.APPEND : DataOperations.OVERWRITE;
        }
    }

    static Mutation original(IcebergOriginalWriteIntent intent, IcebergOutputTableHandle handle, Table base) {
        var receipt = receipt(intent, handle);
        var parsed = parsed(receipt, handle, base.spec());
        if (receipt.outputs().isEmpty()) {
            throw new IllegalArgumentException("Empty original CDC range has no physical snapshot publication");
        }
        var referenced = parsed.deleteFiles().isEmpty() ? Set.<String>of()
                : IcebergCdcPositionProof.requireOriginal(base, parsed.deleteFiles().get(0));
        return new Mutation(parsed.dataFiles(), parsed.deleteFiles(), referenced);
    }

    private static IcebergCdcWorkerWriteReceipt receipt(IcebergOriginalWriteIntent intent,
            IcebergOutputTableHandle handle) {
        if (intent.cdcSource() == null || intent.cdcSource().ranges().size() != 1 || intent.copyFile() != null
                || !handle.requiresOriginalSdkPublication()
                || !List.of("INSERT", "MERGE").contains(handle.writeMode())
                || !intent.writeMode().equals(handle.writeMode()) || intent.fragments().size() != 1) {
            throw new IllegalArgumentException("Expected one original Iceberg CDC range winner");
        }
        var receipt = IcebergCdcWorkerWriteReceipt.decode(intent.fragments().get(0));
        receipt.requireSource(intent.cdcSource(), intent.writeOutputBinding());
        receipt.requireOperation(intent.writeMode());
        return receipt;
    }

    private static IcebergCollectedFragments parsed(IcebergCdcWorkerWriteReceipt receipt,
            IcebergOutputTableHandle handle, org.apache.iceberg.PartitionSpec spec) {
        var parsed = IcebergFragmentParser.committedOriginalCdcFiles(spec, handle, receipt.sdkFragment());
        if (parsed.dataFiles().size() > 1 || parsed.deleteFiles().size() > 1
                || parsed.dataFiles().size() + parsed.deleteFiles().size() != receipt.outputs().size()) {
            throw new IllegalArgumentException("Original CDC mutation differs from its two verified physical roles");
        }
        requireRole(receipt, parsed.dataFiles(), IcebergCdcSlotKind.DATA, FileContent.DATA, spec.specId());
        requireRole(receipt, parsed.deleteFiles(), IcebergCdcSlotKind.POSITION_DELETE,
                FileContent.POSITION_DELETES, spec.specId());
        return parsed;
    }

    private static IcebergCollectedFragments committedFiles(IcebergOriginalWriteIntent intent,
            IcebergOutputTableHandle handle) {
        var spec = org.apache.iceberg.PartitionSpecParser.fromJson(
                org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory.parseSchema(handle),
                handle.partitionSpecJson());
        return parsed(receipt(intent, handle), handle, spec);
    }

    static void requireEmpty(IcebergOriginalWriteIntent intent, IcebergOutputTableHandle handle) {
        var files = committedFiles(intent, handle);
        if (!files.dataFiles().isEmpty() || !files.deleteFiles().isEmpty()) {
            throw new IllegalArgumentException("Original CDC result is not empty");
        }
    }

    static org.pangrova.connector.api.write.CommittedWrite committed(IcebergOriginalWriteIntent intent,
            IcebergOutputTableHandle handle) {
        long rows = committedFiles(intent, handle).dataFiles().stream().mapToLong(DataFile::recordCount)
                .reduce(0L, Math::addExact);
        return org.pangrova.connector.api.write.CommittedWrite.of(false, rows);
    }

    private static void requireRole(IcebergCdcWorkerWriteReceipt receipt, List<? extends ContentFile<?>> files,
            IcebergCdcSlotKind role, FileContent content, int specId) {
        var exact = receipt.outputs().stream().filter(output -> output.slot() == role).findFirst();
        if (files.isEmpty()) {
            if (exact.isPresent()) throw new IllegalArgumentException("Original CDC has an unexpected output ACK");
            return;
        }
        var file = files.get(0);
        var object = exact.orElseThrow().object();
        if (!file.location().equals(object.uri()) || file.fileSizeInBytes() != object.revision().sizeBytes()
                || file.content() != content || file.format() != FileFormat.PARQUET
                || file.specId() != specId || file.recordCount() <= 0) {
            throw new IllegalArgumentException("Original CDC SDK descriptor differs from its exact ACK");
        }
    }

    static void commit(Table table, IcebergOutputTableHandle handle, Mutation mutation,
            org.pangrova.connector.api.commit.DistributedWriteCommitContext context) {
        if (IcebergOutputTableHandle.MODE_INSERT.equals(handle.writeMode())) {
            IcebergWriteCommitter.appendFiles(table, handle, mutation.data(), context);
            return;
        }
        var delta = table.newRowDelta().validateFromSnapshot(handle.baseSnapshotId())
                .validateDataFilesExist(mutation.referenced()).validateDeletedFiles()
                .validateNoConflictingDataFiles().validateNoConflictingDeleteFiles();
        mutation.data().forEach(delta::addRows);
        mutation.deletes().forEach(delta::addDeletes);
        IcebergDistributedCommitMarker.apply(delta, context);
        IcebergSnapshotDeclarations.apply(delta, handle);
        IcebergWriteCommitter.commitSnapshot(delta, handle);
    }
}
