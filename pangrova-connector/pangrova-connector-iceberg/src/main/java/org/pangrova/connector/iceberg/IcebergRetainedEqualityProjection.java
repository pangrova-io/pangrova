package org.pangrova.connector.iceberg;

import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.parquet.format.Util;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.pangrova.connector.iceberg.read.IcebergEqualityKeyFields.EqualityFieldMapping;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Private verification of equality keys against the two admitted immutable physical Parquet files. */
final class IcebergRetainedEqualityProjection {
    private static final byte[] MAGIC = {'P', 'A', 'R', '1'};
    private static final int TRAILER_BYTES = Integer.BYTES + MAGIC.length;

    private IcebergRetainedEqualityProjection() {}

    record PhysicalField(int id, String dataColumn, String deleteColumn) {}

    /** Caller-selected cumulative bound on footer bytes materialized, not on physical provider I/O. */
    static final class FooterBudget {
        private int available;

        FooterBudget(int available) {
            if (available <= 0 || available > IcebergExactInputFile.MAX_WINDOW_BYTES) {
                throw new IllegalArgumentException("Iceberg footer budget exceeds the retained input window bound");
            }
            this.available = available;
        }

        int remaining() { return available; }

        private void reserve(int bytes) throws IOException {
            if (bytes <= 0 || bytes > available) throw new IOException("Iceberg equality footer budget exceeded");
            available -= bytes;
        }
    }

    /** One immutable data-footer projection, reused only within the same SDK-selected task. */
    static final class DataFooter {
        private final org.apache.iceberg.io.FileIO source;
        private final FooterBudget budget;
        private final String uri;
        private final MessageType schema;

        private DataFooter(org.apache.iceberg.io.FileIO source, FooterBudget budget, String uri, MessageType schema) {
            this.source = source;
            this.budget = budget;
            this.uri = uri;
            this.schema = schema;
        }

        List<PhysicalField> resolveDelete(String deleteUri, long deleteSize, List<EqualityFieldMapping> keys)
                throws IOException {
            if (keys.isEmpty() || uri.equals(deleteUri)) {
                throw new IllegalArgumentException(
                        "Two original Iceberg files and declared equality keys are required");
            }
            var deletes = footer(source.newInputFile(deleteUri, deleteSize), budget);
            var projection = new ArrayList<PhysicalField>();
            for (var key : keys) {
                projection.add(new PhysicalField(key.id(), field(schema, key), field(deletes, key)));
            }
            return List.copyOf(projection);
        }
    }

    static DataFooter readData(org.apache.iceberg.io.FileIO source, String dataUri, long dataSize, FooterBudget budget)
            throws IOException {
        return new DataFooter(source, budget, dataUri, footer(source.newInputFile(dataUri, dataSize), budget));
    }

    private static MessageType footer(InputFile input, FooterBudget budget) throws IOException {
        long length = input.getLength();
        if (length <= MAGIC.length + TRAILER_BYTES) throw new IOException("Iceberg Parquet file lacks a footer");
        try (var stream = input.newStream()) {
            if (!Arrays.equals(MAGIC, stream.readNBytes(MAGIC.length))) {
                throw new IOException("Unsupported Iceberg Parquet header");
            }
            stream.seek(length - TRAILER_BYTES);
            byte[] tail = stream.readNBytes(TRAILER_BYTES);
            if (tail.length != TRAILER_BYTES
                    || !Arrays.equals(tail, Integer.BYTES, TRAILER_BYTES, MAGIC, 0, MAGIC.length)) {
                throw new IOException("Unsupported Iceberg Parquet trailer");
            }
            int bytes = ByteBuffer.wrap(tail).order(ByteOrder.LITTLE_ENDIAN).getInt();
            if (bytes <= 0 || bytes > length - TRAILER_BYTES - MAGIC.length) {
                throw new IOException("Iceberg Parquet footer is outside its data object");
            }
            budget.reserve(bytes);
            long offset = length - TRAILER_BYTES - bytes;
            stream.seek(offset);
            byte[] encoded = stream.readNBytes(bytes);
            if (encoded.length != bytes) throw new IOException("Truncated Iceberg Parquet footer");
            var metadata = Util.readFileMetaData(new ByteArrayInputStream(encoded), true, null, null, bytes);
            return new ParquetMetadataConverter().fromParquetMetadata(metadata).getFileMetaData().getSchema();
        }
    }

    private static String field(MessageType physical, EqualityFieldMapping requested) throws IOException {
        Type match = null;
        for (Type field : physical.getFields()) {
            if (field.getId() == null || field.getId().intValue() != requested.id()) continue;
            if (match != null || !field.isPrimitive() || field.isRepetition(Type.Repetition.REPEATED)) {
                throw new IOException("Ambiguous or unsupported physical Iceberg equality field " + requested.id());
            }
            match = field;
        }
        if (match == null) throw new IOException("Missing physical Iceberg equality field " + requested.id());
        var logical = ParquetSchemaUtil.convert(new MessageType("equality_key", match)).findField(requested.id());
        if (logical == null || !requested.selectedType().equals(logical.type())) {
            throw new IOException("Unexpected physical Iceberg equality type for field " + requested.id());
        }
        return match.getName();
    }
}
