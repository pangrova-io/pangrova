package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.util.JsonUtil;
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

    private static List<DataFile> readOutputs(PartitionSpec spec, String reference, FileFormat outputFormat,
            StructLikeWrapper partition, Runnable checkpoint) {
        if (EMPTY_OUTPUT.equals(reference)) return List.of();
        var outputs = new ArrayList<DataFile>();
        var lines = reference.lines().iterator();
        while (lines.hasNext()) {
            checkpoint.run();
            String line = lines.next();
            if (line.isBlank()) continue;
            var parsed = JsonUtil.parse(line, node -> ContentFileParser.fromJson(node, spec));
            if (!(parsed instanceof DataFile file) || file.format() != outputFormat
                    || file.specId() != spec.specId() || file.recordCount() < 0 || file.fileSizeInBytes() <= 0
                    || !partition.equals(StructLikeWrapper.forType(spec.partitionType()).set(file.partition()))) {
                throw new IllegalStateException("Iceberg compaction output differs from its original group");
            }
            outputs.add(file);
        }
        return List.copyOf(outputs);
    }
}
