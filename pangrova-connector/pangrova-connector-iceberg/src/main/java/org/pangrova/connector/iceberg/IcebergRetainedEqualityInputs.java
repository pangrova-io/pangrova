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

/** Private candidate closure of one SDK-selected data file and its ordered equality deletes. */
record IcebergRetainedEqualityInputs(ExactReceipt data, long dataSequence,
        List<DeleteInput> deletes) {

    record DeleteInput(ExactReceipt receipt, long dataSequence, long records,
            List<IcebergRetainedEqualityProjection.PhysicalField> fields) {}

    List<DeleteFileDetail> dependencyDetails() {
        return IcebergRetainedEqualityWire.dependencies(this);
    }

    static IcebergRetainedEqualityInputs inspect(FileScanTask task, Schema schema,
            RetainedIcebergSnapshot retained, IcebergRetainedFileIO files,
            IcebergRetainedEqualityProjection.FooterBudget budget) throws IOException {
        var dataFile = task.file();
        var data = requireMember(retained, dataFile.location(), dataFile.fileSizeInBytes());
        files.requireRevision(data.uri(), data.revision());
        Long dataSequence = dataFile.dataSequenceNumber();
        if (dataFile.format() != FileFormat.PARQUET || dataSequence == null || dataSequence <= 0
                || dataSequence > retained.sequence()) {
            throw new IllegalArgumentException("Iceberg equality candidate needs an original Parquet data sequence");
        }
        var inputs = new ArrayList<DeleteInput>();
        var seen = new HashSet<String>();
        IcebergRetainedEqualityProjection.DataFooter dataFooter = null;
        for (var delete : task.deletes()) {
            Long sequence = delete.dataSequenceNumber();
            if (delete.content() != FileContent.EQUALITY_DELETES || delete.format() != FileFormat.PARQUET
                    || sequence == null || sequence <= dataSequence || sequence > retained.sequence()
                    || delete.recordCount() < 0 || !seen.add(delete.location())) {
                throw new IllegalArgumentException("Iceberg candidate dependency lacks an exact equality identity");
            }
            var receipt = requireMember(retained, delete.location(), delete.fileSizeInBytes());
            files.requireRevision(receipt.uri(), receipt.revision());
            var keys = IcebergEqualityKeyFields.bind(delete.equalityFieldIds(), task.spec().schema(), schema);
            if (dataFooter == null) {
                dataFooter = IcebergRetainedEqualityProjection.readData(
                        files, data.uri(), data.revision().sizeBytes(), budget);
            }
            var fields = dataFooter.resolveDelete(receipt.uri(), receipt.revision().sizeBytes(), keys);
            inputs.add(new DeleteInput(receipt, sequence, delete.recordCount(), fields));
        }
        if (inputs.isEmpty()) {
            throw new IllegalArgumentException("Iceberg equality candidate has no delete dependencies");
        }
        return new IcebergRetainedEqualityInputs(data, dataSequence, List.copyOf(inputs));
    }

    private static ExactReceipt requireMember(
            RetainedIcebergSnapshot snapshot, String uri, long length) {
        var original = snapshot.members().get(uri);
        if (original == null || original.revision().sizeBytes() != length) {
            throw new IllegalArgumentException("Iceberg dependency lacks matching original membership");
        }
        return new ExactReceipt(uri, original.revision(), original.sha256());
    }
}
