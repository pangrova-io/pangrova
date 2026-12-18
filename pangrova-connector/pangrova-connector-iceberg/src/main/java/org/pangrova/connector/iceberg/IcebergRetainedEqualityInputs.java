package org.pangrova.connector.iceberg;

import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.iceberg.read.IcebergEqualityKeyFields;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.DeleteFileDetail;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Function;

/** Private candidate closure of one SDK-selected data file and its exact v2 deletes. */
record IcebergRetainedEqualityInputs(ExactReceipt data, long dataSequence,
        List<DeleteInput> deletes, List<PositionInput> positions) {

    record DeleteInput(ExactReceipt receipt, long dataSequence, long records,
            List<IcebergRetainedEqualityProjection.PhysicalField> fields) {}

    record PositionInput(ExactReceipt receipt, long dataSequence, long records, long dataRecords) {}

    private record PlannedDelete(ExactReceipt receipt, long sequence, long records,
            List<IcebergEqualityKeyFields.EqualityFieldMapping> keys) {}

    List<DeleteFileDetail> dependencyDetails() {
        return IcebergRetainedEqualityWire.dependencies(this);
    }

    static IcebergRetainedEqualityInputs inspect(FileScanTask task, Schema schema,
            RetainedIcebergSnapshot retained, IcebergRetainedFileIO files,
            IcebergRetainedEqualityProjection.FooterBudget budget) throws IOException {
        return inspect(task, schema, retained, files, budget, false);
    }

    static IcebergRetainedEqualityInputs inspect(FileScanTask task, Schema schema,
            RetainedIcebergSnapshot retained, IcebergRetainedFileIO files,
            IcebergRetainedEqualityProjection.FooterBudget budget, boolean mixedPlanning) throws IOException {
        return inspectExact(task, schema, retained.sequence(), uri -> {
            var prior = retained.members().get(uri);
            return prior == null ? null : new ExactReceipt(uri, prior.revision(), prior.sha256());
        }, files, files::requireRevision, budget, mixedPlanning);
    }

    static IcebergRetainedEqualityInputs inspectExact(FileScanTask task, Schema schema, long snapshotSequence,
            Function<String, ExactReceipt> members, org.apache.iceberg.io.FileIO files,
            BiConsumer<String, org.pangrova.common.file.ExactObjectRevision> requireRevision,
            IcebergRetainedEqualityProjection.FooterBudget budget, boolean mixedPlanning) throws IOException {
        var dataFile = task.file();
        var data = requireMember(members, dataFile.location(), dataFile.fileSizeInBytes());
        requireRevision.accept(data.uri(), data.revision());
        Long dataSequence = dataFile.dataSequenceNumber();
        if (dataFile.format() != FileFormat.PARQUET || dataSequence == null || dataSequence <= 0
                || dataSequence > snapshotSequence) {
            throw new IllegalArgumentException("Iceberg equality candidate needs an original Parquet data sequence");
        }
        var plans = new ArrayList<PlannedDelete>();
        var positions = new ArrayList<PositionInput>();
        var seen = new HashSet<String>();
        // Validate the entire original dependency roster before spending any data/footer I/O.
        for (var delete : task.deletes()) {
            Long sequence = delete.dataSequenceNumber();
            boolean position = mixedPlanning && delete.content() == FileContent.POSITION_DELETES;
            if ((!position && delete.content() != FileContent.EQUALITY_DELETES)
                    || delete.format() != FileFormat.PARQUET || delete.contentOffset() != null
                    || delete.contentSizeInBytes() != null || sequence == null
                    || sequence < dataSequence || (!position && sequence.equals(dataSequence))
                    || sequence > snapshotSequence || delete.recordCount() < 0
                    || data.uri().equals(delete.location()) || !seen.add(delete.location())) {
                throw new IllegalArgumentException("Iceberg candidate dependency lacks an exact equality identity");
            }
            var receipt = requireMember(members, delete.location(), delete.fileSizeInBytes());
            requireRevision.accept(receipt.uri(), receipt.revision());
            if (position) {
                if (dataFile.recordCount() < 0 || (delete.equalityFieldIds() != null
                        && !delete.equalityFieldIds().isEmpty())) {
                    throw new IllegalArgumentException("Iceberg position delete lacks its original v2 SDK metadata");
                }
                positions.add(new PositionInput(receipt, sequence, delete.recordCount(), dataFile.recordCount()));
                continue;
            }
            var keys = IcebergEqualityKeyFields.bind(delete.equalityFieldIds(), task.spec().schema(), schema);
            plans.add(new PlannedDelete(receipt, sequence, delete.recordCount(), keys));
        }
        if (plans.isEmpty()) {
            throw new IllegalArgumentException("Iceberg equality candidate has no delete dependencies");
        }
        var dataFooter = IcebergRetainedEqualityProjection.readData(
                files, data.uri(), data.revision().sizeBytes(), budget);
        var inputs = new ArrayList<DeleteInput>(plans.size());
        for (var plan : plans) {
            var receipt = plan.receipt();
            var fields = dataFooter.resolveDelete(receipt.uri(), receipt.revision().sizeBytes(), plan.keys());
            inputs.add(new DeleteInput(receipt, plan.sequence(), plan.records(), fields));
        }
        return new IcebergRetainedEqualityInputs(data, dataSequence, List.copyOf(inputs), List.copyOf(positions));
    }

    private static ExactReceipt requireMember(
            Function<String, ExactReceipt> members, String uri, long length) {
        var original = members.apply(uri);
        if (original == null || !uri.equals(original.uri()) || original.revision().sizeBytes() != length) {
            throw new IllegalArgumentException("Iceberg dependency lacks matching original membership");
        }
        return original;
    }
}
