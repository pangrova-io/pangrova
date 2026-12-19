package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.util.StructLikeWrapper;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;

import java.util.ArrayList;
import java.util.List;

/** Reopens exact plain original SDK descriptors and conserves rows in each completed physical group. */
final class IcebergCompactionSettlementAccounting {
    private static final String EMPTY_OUTPUT = "[]";

    private IcebergCompactionSettlementAccounting() {}

    /** Keeps the original nonempty wire unchanged; a zero-output group has explicit immutable evidence. */
    static String reference(List<DataFile> files, PartitionSpec spec) {
        if (files.isEmpty()) return EMPTY_OUTPUT;
        var out = new StringBuilder();
        for (int i = 0; i < files.size(); i++) {
            if (i > 0) out.append('\n');
            out.append(ContentFileParser.toJson(files.get(i), spec));
        }
        return out.toString();
    }

    static List<DataFile> verify(PartitionSpec spec, List<FileScanTask> input, CompactionPlan.Group group,
            CompactionStage.Receipt receipt, FileFormat outputFormat, Runnable checkpoint) {
        if (input.isEmpty() || input.size() != group.inputFiles()) {
            throw new IllegalStateException("Iceberg compaction input differs from its original file count");
        }
        long inputRows = 0;
        long inputBytes = 0;
        for (var task : input) {
            checkpoint.run();
            inputRows = Math.addExact(inputRows, task.file().recordCount());
            inputBytes = Math.addExact(inputBytes, task.file().fileSizeInBytes());
        }
        if (inputBytes != group.inputBytes()) {
            throw new IllegalStateException("Iceberg compaction input differs from its original byte count");
        }

        var partition = StructLikeWrapper.forType(spec.partitionType()).set(input.get(0).file().partition());
        var outputs = readOutputs(spec, receipt.receiptReference(), outputFormat, partition, checkpoint);
        long outputRows = 0;
        long outputBytes = 0;
        for (var file : outputs) {
            checkpoint.run();
            outputRows = Math.addExact(outputRows, file.recordCount());
            outputBytes = Math.addExact(outputBytes, file.fileSizeInBytes());
        }
        // Plain groups have no row deletes: independently account for every original row.
        if (outputs.size() != receipt.outputFiles() || outputBytes != receipt.outputBytes()
                || inputRows != outputRows || (outputs.isEmpty() && !EMPTY_OUTPUT.equals(receipt.receiptReference()))) {
            throw new IllegalStateException("Iceberg compaction settlement does not conserve its original group");
        }
        return outputs;
    }

    /** Independent source row effect, using the caller's original exact per-group range budget. */
    static void verifyDeleteAware(org.apache.iceberg.Table table, List<FileScanTask> input,
            List<DataFile> output, IcebergCompactionResult.DeleteEffect original, FileFormat format,
            Runnable checkpoint) {
        long physical = 0;
        long surviving = 0;
        for (var task : input) {
            var measured = IcebergCompactionRows.readExactDeleteEffect(table, task, ignored -> {}, checkpoint);
            physical = Math.addExact(physical, measured.physicalRows());
            surviving = Math.addExact(surviving, measured.survivingRows());
        }
        var spec = table.spec();
        var partition = StructLikeWrapper.forType(spec.partitionType()).set(input.get(0).file().partition());
        long rows = 0;
        for (var file : output) {
            checkpoint.run();
            if (file.format() != format || file.specId() != spec.specId()
                    || !partition.equals(StructLikeWrapper.forType(spec.partitionType()).set(file.partition()))) {
                throw new IllegalStateException("Iceberg delete-aware output differs from its original policy");
            }
            rows = Math.addExact(rows, file.recordCount());
        }
        if (physical != original.inputRows() || surviving != original.survivingRows() || rows != surviving) {
            throw new IllegalStateException("Iceberg independent original delete effect differs from settlement");
        }
    }

    /** The retained physical inventory has already independently verified the exact SDK descriptors. */
    static void verifyRetained(PartitionSpec spec, List<FileScanTask> input, CompactionPlan.Group group,
            List<DataFile> output, FileFormat format, Integer sortOrderId, Runnable checkpoint) {
        if (input.isEmpty() || input.size() != group.inputFiles() || output.isEmpty()) {
            throw new IllegalStateException("Iceberg retained rewrite differs from the original group count");
        }
        var partition = StructLikeWrapper.forType(spec.partitionType()).set(input.get(0).file().partition());
        long inputRows = 0;
        long inputBytes = 0;
        for (var task : input) {
            checkpoint.run();
            inputRows = Math.addExact(inputRows, task.file().recordCount());
            inputBytes = Math.addExact(inputBytes, task.file().fileSizeInBytes());
        }
        long outputRows = 0;
        for (var file : output) {
            checkpoint.run();
            if (file.format() != format || file.specId() != spec.specId()
                    || !partition.equals(StructLikeWrapper.forType(spec.partitionType()).set(file.partition()))
                    || sortOrderId != null && !sortOrderId.equals(file.sortOrderId())) {
                throw new IllegalStateException("Iceberg retained output differs from the original group policy");
            }
            outputRows = Math.addExact(outputRows, file.recordCount());
        }
        if (inputBytes != group.inputBytes() || inputRows != outputRows) {
            throw new IllegalStateException("Iceberg retained rewrite does not conserve the original rows");
        }
    }

    private static List<DataFile> readOutputs(PartitionSpec spec, String reference, FileFormat outputFormat,
            StructLikeWrapper partition, Runnable checkpoint) {
        if (EMPTY_OUTPUT.equals(reference)) return List.of();
        var outputs = new ArrayList<DataFile>();
        var lines = reference.lines().iterator();
        while (lines.hasNext()) {
            checkpoint.run();
            String line = lines.next();
            if (line.isBlank()) continue;
            var file = IcebergCompactionResult.descriptor(line, spec);
            if (file.format() != outputFormat
                    || !partition.equals(StructLikeWrapper.forType(spec.partitionType()).set(file.partition()))) {
                throw new IllegalStateException("Iceberg compaction output differs from its original group");
            }
            outputs.add(file);
        }
        return List.copyOf(outputs);
    }
}
