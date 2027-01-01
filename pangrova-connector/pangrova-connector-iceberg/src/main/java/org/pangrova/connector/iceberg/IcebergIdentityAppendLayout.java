package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.pangrova.protocol.catalog.IcebergIdentityAppendRoster;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.v2.TaskRequest;

/** Maps an actual SDK identity partition to one frozen original literal cohort, for ordinary APPEND only. */
record IcebergIdentityAppendLayout(int specId, int sourceId, int fieldId, String name) {
    static IcebergIdentityAppendLayout of(Schema schema, PartitionSpec spec) {
        if (spec.fields().size() != 1) throw invalid();
        var field = spec.fields().get(0);
        var source = schema.findField(field.sourceId());
        if (source == null || !schema.columns().contains(source) || !source.type().equals(Types.LongType.get())
                || !field.transform().isIdentity() || !field.name().equals(source.name())
                || !spec.partitionType().fields().get(0).type().equals(Types.LongType.get())) throw invalid();
        return new IcebergIdentityAppendLayout(spec.specId(), source.fieldId(), field.fieldId(), source.name());
    }

    IcebergIdentityAppendRoster select(TaskRequest task) {
        return IcebergIdentityAppendRoster.fromTask(task, specId, sourceId, fieldId, name);
    }

    /** Decode the typed SDK descriptor on both write and re-open. NULL and integer zero never alias. */
    IcebergIdentityAppendRoster.Tuple requireFile(IcebergIssuedWrite allocation,
            IcebergIdentityAppendRoster roster, DataFile file) {
        if (roster.specId() != specId || roster.sourceId() != sourceId || roster.fieldId() != fieldId
                || file.specId() != specId || file.content() != FileContent.DATA || file.format() != FileFormat.PARQUET
                || file.partition() == null || file.partition().size() != 1 || file.fileSizeInBytes() <= 0) throw invalid();
        var tuple = new IcebergIdentityAppendRoster.Tuple(file.partition().get(0,Long.class),file.recordCount());
        if (!roster.uri(allocation,tuple).equals(file.location())) throw invalid();
        return tuple;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Expected the original top-level BIGINT identity partition and exact DataFile");
    }
}
