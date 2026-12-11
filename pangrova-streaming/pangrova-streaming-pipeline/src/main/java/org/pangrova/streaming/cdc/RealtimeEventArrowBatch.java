package org.pangrova.streaming.cdc;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.batch.arrow.ArrowRowImageWriter;
import org.pangrova.batch.arrow.ArrowScalarWriter;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.cdc.CdcSourceImageSchema;
import org.pangrova.streaming.api.source.CdcBufferBudget;
import org.pangrova.types.DeclaredType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Builds an immutable bounded, partition-local standard Arrow IPC event fragment for staging. */
final class RealtimeEventArrowBatch {
    private static final int MAX_EVENTS = 10_000;
    private static final Schema EVENT_SCHEMA = new Schema(List.of(
            required("event_id", ArrowType.Utf8.INSTANCE),
            required("source_provider", ArrowType.Utf8.INSTANCE),
            required("source_incarnation", ArrowType.Utf8.INSTANCE),
            required("topic", ArrowType.Utf8.INSTANCE),
            required("partition", new ArrowType.Int(Integer.SIZE, true)),
            required("offset", new ArrowType.Int(Long.SIZE, true)),
            required("decode_ordinal", new ArrowType.Int(Integer.SIZE, true)),
            required("operation", ArrowType.Utf8.INSTANCE),
            Field.nullable("before_image", ArrowType.Binary.INSTANCE),
            Field.nullable("after_image", ArrowType.Binary.INSTANCE),
            required("source_table", ArrowType.Utf8.INSTANCE),
            required("source_schema_sha256", ArrowType.Utf8.INSTANCE),
            required("source_record_sha256", ArrowType.Utf8.INSTANCE)));

    private RealtimeEventArrowBatch() {}

    static Schema schema() {
        return EVENT_SCHEMA;
    }

    /** The owned allocator and logical payload budget both come from the same CDC task. */
    static byte[] encode(UUID shard, List<CdcPositionedRecord> records, BufferAllocator allocator,
            CdcBufferBudget budget) throws IOException {
        Objects.requireNonNull(shard, "source partition identity");
        Objects.requireNonNull(allocator, "task-owned Arrow allocator");
        Objects.requireNonNull(budget, "admitted CDC budget");
        int eventCount = countEvents(shard, records);
        var images = new ImageBudget(budget.payloadBytes());
        try (var root = VectorSchemaRoot.create(EVENT_SCHEMA, allocator)) {
            for (var vector : root.getFieldVectors()) vector.setInitialCapacity(Math.max(1, eventCount));
            root.allocateNew();
            var writers = root.getFieldVectors().stream().map(ArrowScalarWriter::forVector).toList();
            int row = 0;
            for (var record : records) {
                var observed = record.imageSchema().orElseThrow(() -> new IllegalArgumentException(
                        "Realtime event staging requires actual source image declarations"));
                if (observed.envelopes().size() != record.envelopes().size()) {
                    throw new IllegalArgumentException("Realtime event image declaration cardinality differs");
                }
                for (int ordinal = 0; ordinal < record.envelopes().size(); ordinal++) {
                    var envelope = record.envelopes().get(ordinal);
                    var declaration = observed.envelopes().get(ordinal);
                    requireImages(envelope);
                    var before = images.encode(declaration.before(), envelope.before(), allocator);
                    var after = images.encode(declaration.after(), envelope.after(), allocator);
                    write(writers, row++, fields(record, observed, ordinal, envelope, before, after));
                }
            }
            root.setRowCount(eventCount);
            var output = new BoundedOutput(budget.payloadBytes());
            try (var writer = new ArrowStreamWriter(root, null, output)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            return output.bytes();
        }
    }

    private static int countEvents(UUID shard, List<CdcPositionedRecord> records) {
        int count = 0;
        long previousOffset = -1;
        for (var record : records) {
            if (!shard.equals(record.shardId()) || record.offset() <= previousOffset) {
                throw new IllegalArgumentException("Realtime event batch must retain one ordered source partition");
            }
            count = Math.addExact(count, record.envelopes().size());
            if (count > MAX_EVENTS) throw new BatchTooLarge();
            previousOffset = record.offset();
        }
        return count;
    }

    private static void requireImages(CdcEnvelope envelope) {
        boolean valid = switch (envelope.operation()) {
            case INSERT -> envelope.before() == null && envelope.after() != null;
            case UPDATE -> envelope.before() != null && envelope.after() != null;
            case DELETE -> envelope.before() != null && envelope.after() == null;
        };
        if (!valid || envelope.tableName().isBlank()) {
            throw new IllegalArgumentException("Realtime event operation needs its actual before and after images");
        }
    }

    private static Object[] fields(CdcPositionedRecord record, CdcSourceImageSchema observed, int ordinal,
            CdcEnvelope envelope, byte[] before, byte[] after) {
        return new Object[]{record.eventId(ordinal), record.source().provider(), record.source().incarnation(),
            record.topic(), record.partition(), record.offset(), ordinal, envelope.operation().name(),
            before, after, envelope.tableName(), observed.declarationSha256(), observed.encodedRecordSha256()};
    }

    private static void write(List<ArrowScalarWriter.Writer> writers, int row, Object[] values) {
        for (int column = 0; column < writers.size(); column++) {
            writers.get(column).write(row, values[column]);
        }
    }

    private static Field required(String name, ArrowType type) {
        return Field.notNullable(name, type);
    }

    private static final class ImageBudget {
        private long remaining;

        private ImageBudget(long remaining) {
            this.remaining = remaining;
        }

        private byte[] encode(DeclaredType declaration, CdcRow row, BufferAllocator allocator) throws IOException {
            if (row == null) return null;
            var output = new BoundedOutput(remaining);
            ArrowRowImageWriter.write(declaration, row.toMap(), allocator, output);
            byte[] bytes = output.bytes();
            remaining -= bytes.length;
            return bytes;
        }
    }

    /** Only the private staging caller can split a completed, not-yet-transferred fragment. */
    static final class BatchTooLarge extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private BatchTooLarge() {
            super("Realtime event Arrow fragment exceeds the admitted staging budget");
        }
    }

    private static final class BoundedOutput extends OutputStream {
        private final long limit;
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

        private BoundedOutput(long limit) {
            this.limit = limit;
        }

        @Override
        public void write(int value) {
            reserve(1);
            bytes.write(value);
        }

        @Override
        public void write(byte[] data, int offset, int length) {
            Objects.checkFromIndexSize(offset, length, data.length);
            reserve(length);
            bytes.write(data, offset, length);
        }

        private void reserve(int count) {
            if (count > limit - bytes.size()) throw new BatchTooLarge();
        }

        private byte[] bytes() {
            return bytes.toByteArray();
        }
    }
}
