package org.pangrova.transport.client;

import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.transport.client.security.ResultTransportSecurity;

import java.nio.channels.FileChannel;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FlightResultIpcExportTest {
    private static final long DICTIONARY_ID = 37;
    private static final long WINDOW = 8L * 1024 * 1024;

    @Test
    void actualFlightPreservesDictionaryNullsAndFieldMetadataInIpc(@TempDir Path directory) throws Exception {
        Path output = directory.resolve("dictionary.arrow");
        try (var allocator = new RootAllocator(WINDOW);
                var server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new DictionaryProducer(allocator)).build().start();
                var fetcher = new FlightResultFetcher();
                var target = FileChannel.open(output, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            assertThat(fetcher.exportArrowIpc(endpoint(server), deadline(), target)).isEqualTo(4);
            assertThat(target.isOpen()).isTrue();
            target.force(true);
        }
        try (var allocator = new RootAllocator(WINDOW); var input = Files.newInputStream(output);
                var reader = new ArrowStreamReader(input, allocator)) {
            var root = reader.getVectorSchemaRoot();
            var field = root.getSchema().findField("label");
            assertThat(field.getDictionary()).isNotNull();
            assertThat(field.getDictionary().getId()).isEqualTo(DICTIONARY_ID);
            assertThat(field.getMetadata()).containsEntry("fixture", "preserved");
            assertThat(root.getSchema().getCustomMetadata()).containsEntry("relation", "metadata-fixture");
            assertThat(reader.loadNextBatch()).isTrue();
            var indexes = (IntVector) root.getVector("label");
            assertThat(indexes.get(0)).isZero();
            assertThat(indexes.isNull(1)).isTrue();
            var dictionary = (VarCharVector) reader.lookup(DICTIONARY_ID).getVector();
            assertThat(new String(dictionary.get(0), StandardCharsets.UTF_8)).isEqualTo("湖");
            assertThat(new String(dictionary.get(1), StandardCharsets.UTF_8)).isEqualTo("warehouse");
            assertThat(reader.loadNextBatch()).isTrue();
            assertThat(indexes.get(0)).isEqualTo(1);
            assertThat(indexes.get(1)).isZero();
            assertThat(reader.loadNextBatch()).isFalse();
        }
    }

    @Test
    void actualFlightRowCursorDereferencesLogicalDictionaryValues() throws Exception {
        try (var allocator = new RootAllocator(WINDOW);
                var first = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new DictionaryProducer(allocator)).build().start();
                var second = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new DictionaryProducer(allocator, "river", "harbor")).build().start();
                var fetcher = new FlightResultFetcher()) {
            var values = new ArrayList<Object>();
            for (var server : List.of(first, second)) {
                try (var cursor = fetcher.open(endpoint(server), deadline())) {
                    assertThat(cursor.columns()).hasSize(1);
                    assertThat(cursor.columns().get(0).name()).isEqualTo("label");
                    assertThat(cursor.columns().get(0).sqlType()).isEqualTo(java.sql.Types.VARCHAR);
                    while (cursor.next()) {
                        values.add(cursor.value(0));
                    }
                }
            }
            assertThat(values).containsExactly("湖", null, "warehouse", "湖", "river", null, "harbor", "river");
        }
    }

    @Test
    void sequencePreservesDictionaryReplacementAcrossIndependentFlightClients(@TempDir Path directory)
            throws Exception {
        Path output = directory.resolve("page-sequence.arrow");
        try (var allocator = new RootAllocator(WINDOW);
                var first = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new DictionaryProducer(allocator)).build().start();
                var second = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new DictionaryProducer(allocator, "river", "harbor")).build().start();
                var fetcher = new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), WINDOW);
                var target = FileChannel.open(output, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            long finishedBytes;
            try (var sequence = fetcher.openArrowIpcSequence(target, List.of("label"))) {
                assertThat(sequence.append(endpoint(first), deadline(), 4)).isEqualTo(4);
                assertThat(sequence.append(endpoint(second), deadline(), 4)).isEqualTo(4);
                sequence.finish();
                finishedBytes = target.size();
            }
            assertThat(target.size()).isEqualTo(finishedBytes);
            assertThat(target.isOpen()).isTrue();
            target.force(true);
            assertThat(fetcher.peakAllocatedBytes()).isLessThan(WINDOW);
        }
        try (var allocator = new RootAllocator(WINDOW); var input = Files.newInputStream(output);
                var reader = new ArrowStreamReader(input, allocator)) {
            var root = reader.getVectorSchemaRoot();
            assertThat(root.getSchema().findField("label").getMetadata()).containsEntry("fixture", "preserved");
            assertThat(root.getSchema().getCustomMetadata()).containsEntry("relation", "metadata-fixture");
            var actual = new ArrayList<String>();
            while (reader.loadNextBatch()) {
                var indexes = (IntVector) root.getVector("label");
                var dictionary = (VarCharVector) reader.lookup(DICTIONARY_ID).getVector();
                for (int i = 0; i < root.getRowCount(); i++) {
                    actual.add(indexes.isNull(i) ? null
                            : new String(dictionary.get(indexes.get(i)), StandardCharsets.UTF_8));
                }
            }
            assertThat(actual).containsExactly("湖", null, "warehouse", "湖", "river", null, "harbor", "river");
        }
        var decoded = ArrowBatchDecoder.decode(Files.readAllBytes(output), 8, WINDOW);
        assertThat(decoded.columns().get(0).sqlType()).isEqualTo(java.sql.Types.VARCHAR);
        assertThat(decoded.rows()).extracting(row -> row[0])
                .containsExactly("湖", null, "warehouse", "湖", "river", null, "harbor", "river");
    }

    @Test
    void sequenceRetainsNestedDictionaryValuesWithPageLocalIds(@TempDir Path directory) throws Exception {
        Path output = directory.resolve("nested-dictionary.arrow");
        try (var allocator = new RootAllocator(WINDOW);
                var first = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new NestedDictionaryProducer(allocator, 101, "湖", "warehouse")).build().start();
                var second = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new NestedDictionaryProducer(allocator, 202, "river", "harbor")).build().start();
                var fetcher = new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), WINDOW);
                var target = FileChannel.open(output, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                var sequence = fetcher.openArrowIpcSequence(target, List.of("items"))) {
            assertThat(sequence.append(endpoint(first), deadline(), 2)).isEqualTo(2);
            assertThat(sequence.append(endpoint(second), deadline(), 2)).isEqualTo(2);
            sequence.finish();
            target.force(true);
            assertThat(fetcher.peakAllocatedBytes()).isLessThanOrEqualTo(WINDOW);
        }
        var rows = ArrowBatchDecoder.decode(Files.readAllBytes(output)).rows();
        assertThat(rows).hasSize(4);
        assertThat(rows.get(0)).containsExactly(Arrays.asList("湖", null, "warehouse"));
        assertThat(rows.get(1)).containsExactly(List.of("warehouse"));
        assertThat(rows.get(2)).containsExactly(Arrays.asList("river", null, "harbor"));
        assertThat(rows.get(3)).containsExactly(List.of("harbor"));
        try (var allocator = new RootAllocator(WINDOW); var input = Files.newInputStream(output);
                var reader = new ArrowStreamReader(input, allocator)) {
            var root = reader.getVectorSchemaRoot();
            assertThat(root.getSchema().getCustomMetadata()).containsEntry("fixture", "logical-sequence");
            var item = root.getSchema().getFields().get(0).getChildren().get(0);
            assertThat(item.getDictionary().getId()).isEqualTo(101);
            assertThat(item.getMetadata()).containsEntry("logical", "labels");
            int count = 0;
            while (reader.loadNextBatch()) count += root.getRowCount();
            assertThat(count).isEqualTo(4);
        }
    }

    @Test
    void sequenceStreamsMillionRowsAcrossBoundedFlightPages(@TempDir Path directory) throws Exception {
        Path output = directory.resolve("million.arrow");
        int pageRows = 250_000;
        int pages = 4;
        long started = System.nanoTime();
        long peak;
        try (var allocator = new RootAllocator(WINDOW);
                var producer = new RangeProducer(allocator);
                var server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        producer).build().start();
                var fetcher = new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), WINDOW);
                var target = FileChannel.open(output, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                var sequence = fetcher.openArrowIpcSequence(target, List.of("id", "payload"))) {
            for (int page = 0; page < pages; page++) {
                var endpoint = new ResultEndpoint("127.0.0.1", server.getPort(),
                        (page * pageRows) + ":" + pageRows, "grpc");
                assertThat(sequence.append(endpoint, deadline(), pageRows)).isEqualTo(pageRows);
            }
            sequence.finish();
            target.force(true);
            peak = fetcher.peakAllocatedBytes();
            assertThat(peak).isLessThanOrEqualTo(WINDOW);
        }
        long elapsed = System.nanoTime() - started;
        var digest = MessageDigest.getInstance("SHA-256");
        long count = 0;
        try (var allocator = new RootAllocator(WINDOW); var input = Files.newInputStream(output);
                var reader = new ArrowStreamReader(input, allocator)) {
            var root = reader.getVectorSchemaRoot();
            byte[] expected = new byte[32];
            while (reader.loadNextBatch()) {
                var ids = (BigIntVector) root.getVector("id");
                var payloads = (VarBinaryVector) root.getVector("payload");
                for (int row = 0; row < root.getRowCount(); row++) {
                    if (ids.get(row) != count) {
                        throw new AssertionError("Unexpected logical row at " + count);
                    }
                    fillPayload(expected, count++);
                    byte[] value = payloads.get(row);
                    if (!java.util.Arrays.equals(value, expected)) {
                        throw new AssertionError("Unexpected binary payload at " + (count - 1));
                    }
                    digest.update(value);
                }
            }
        }
        assertThat(count).isEqualTo((long) pages * pageRows);
        org.slf4j.LoggerFactory.getLogger(FlightResultIpcExportTest.class).info(
                "event=logical_ipc_scale rows={} pages={} fileBytes={} clientPeakBytes={} streamNanos={} payloadSha256={}",
                count, pages, Files.size(output), peak, elapsed, HexFormat.of().formatHex(digest.digest()));
    }

    private static void fillPayload(byte[] payload, long ordinal) {
        for (int offset = 0; offset < payload.length; offset++) {
            payload[offset] = (byte) ((ordinal >>> ((offset % Long.BYTES) * Byte.SIZE)) ^ offset);
        }
    }

    private static final class RangeProducer extends NoOpFlightProducer implements AutoCloseable {
        private final RootAllocator allocator;
        private final java.util.concurrent.ExecutorService writer = Executors.newSingleThreadExecutor();

        RangeProducer(RootAllocator allocator) {
            this.allocator = allocator;
        }

        @Override
        public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
            String[] interval = new String(ticket.getBytes(), StandardCharsets.UTF_8).split(":");
            long start = Long.parseLong(interval[0]);
            int count = Integer.parseInt(interval[1]);
            var readiness = new Semaphore(0);
            listener.setOnReadyHandler(readiness::release);
            listener.setOnCancelHandler(readiness::release);
            writer.execute(() -> produce(start, count, listener, readiness));
        }

        private void produce(long start, int remaining, ServerStreamListener listener, Semaphore readiness) {
            try (var root = VectorSchemaRoot.of(new BigIntVector("id", allocator),
                    new VarBinaryVector("payload", allocator))) {
                listener.start(root);
                byte[] payload = new byte[32];
                while (remaining > 0) {
                    long until = deadline();
                    while (!listener.isReady()) {
                        long wait = until - System.currentTimeMillis();
                        if (listener.isCancelled() || wait <= 0 || !readiness.tryAcquire(wait, TimeUnit.MILLISECONDS)) {
                            throw new IllegalStateException("Ordinary fixture stream did not become ready");
                        }
                    }
                    int rows = Math.min(4096, remaining);
                    root.allocateNew();
                    var ids = (BigIntVector) root.getVector("id");
                    var payloads = (VarBinaryVector) root.getVector("payload");
                    for (int row = 0; row < rows; row++) {
                        long ordinal = start + row;
                        ids.setSafe(row, ordinal);
                        fillPayload(payload, ordinal);
                        payloads.setSafe(row, payload);
                    }
                    root.setRowCount(rows);
                    listener.putNext();
                    root.clear();
                    start += rows;
                    remaining -= rows;
                }
                listener.completed();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                listener.error(interrupted);
            } catch (RuntimeException failure) {
                listener.error(failure);
            }
        }

        @Override
        public void close() throws InterruptedException {
            writer.shutdownNow();
            assertThat(writer.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void actualEmptyFlightWritesSchemaWithNoSyntheticRows(@TempDir Path directory) throws Exception {
        Path output = directory.resolve("empty.arrow");
        try (var allocator = new RootAllocator(WINDOW);
                var server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new EmptyProducer(allocator)).build().start();
                var fetcher = new FlightResultFetcher();
                var target = FileChannel.open(output, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            assertThat(fetcher.exportArrowIpc(endpoint(server), deadline(), target)).isZero();
        }
        try (var allocator = new RootAllocator(WINDOW); var input = Files.newInputStream(output);
                var reader = new ArrowStreamReader(input, allocator)) {
            assertThat(reader.getVectorSchemaRoot().getSchema().getFields()).extracting(Field::getName)
                    .containsExactly("empty_id");
            assertThat(reader.loadNextBatch()).isFalse();
        }
    }

    @Test
    void unknownCardinalityStagesPreserveEmptySchemaAndExactPageConstraints(@TempDir Path directory) throws Exception {
        Path output = directory.resolve("empty-stages.arrow");
        try (var allocator = new RootAllocator(WINDOW);
                var server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new EmptyProducer(allocator)).build().start();
                var fetcher = new FlightResultFetcher();
                var target = FileChannel.open(output, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            try (var sequence = fetcher.openArrowIpcSequence(target, List.of("empty_id"))) {
                assertThat(sequence.appendStage(endpoint(server), deadline())).isZero();
                assertThat(sequence.appendStage(endpoint(server), deadline())).isZero();
                sequence.finish();
            }
            assertThat(target.isOpen()).isTrue();
            try (var sequence = fetcher.openArrowIpcSequence(target, List.of("empty_id"))) {
                assertThatThrownBy(() -> sequence.append(endpoint(server), deadline(), 1))
                        .hasMessageContaining("row count");
                assertThatThrownBy(sequence::finish).isInstanceOf(IllegalStateException.class);
            }
            try (var sequence = fetcher.openArrowIpcSequence(target, List.of("other"))) {
                assertThatThrownBy(() -> sequence.appendStage(endpoint(server), deadline()))
                        .hasMessageContaining("projection");
            }
        }
        try (var allocator = new RootAllocator(WINDOW); var input = Files.newInputStream(output);
                var reader = new ArrowStreamReader(input, allocator)) {
            assertThat(reader.getVectorSchemaRoot().getSchema().getFields()).extracting(Field::getName)
                    .containsExactly("empty_id");
            assertThat(reader.loadNextBatch()).isFalse();
        }
    }

    private static long deadline() {
        return System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(15);
    }

    private static ResultEndpoint endpoint(FlightServer server) {
        return new ResultEndpoint("127.0.0.1", server.getPort(), "fixture", "grpc");
    }

    private static final class DictionaryProducer extends NoOpFlightProducer {
        private final RootAllocator allocator;
        private final String first;
        private final String second;

        DictionaryProducer(RootAllocator allocator) {
            this(allocator, "湖", "warehouse");
        }

        DictionaryProducer(RootAllocator allocator, String first, String second) {
            this.allocator = allocator;
            this.first = first;
            this.second = second;
        }

        @Override
        public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
            var encoding = new DictionaryEncoding(DICTIONARY_ID, false, new ArrowType.Int(32, true));
            var field = new Field("label", new FieldType(true, new ArrowType.Int(32, true), encoding,
                    Map.of("fixture", "preserved")), List.of());
            var schema = new Schema(List.of(field), Map.of("relation", "metadata-fixture"));
            var values = new VarCharVector("dictionary", allocator);
            try (var provider = new DictionaryProvider.MapDictionaryProvider(new Dictionary(values, encoding));
                    var root = VectorSchemaRoot.create(schema, allocator)) {
                values.allocateNew();
                values.setSafe(0, first.getBytes(StandardCharsets.UTF_8));
                values.setSafe(1, second.getBytes(StandardCharsets.UTF_8));
                values.setValueCount(2);
                root.allocateNew();
                listener.start(root, provider, new IpcOption());
                var indexes = (IntVector) root.getVector(0);
                indexes.setSafe(0, 0);
                indexes.setNull(1);
                root.setRowCount(2);
                listener.putNext();
                indexes.setSafe(0, 1);
                indexes.setSafe(1, 0);
                root.setRowCount(2);
                listener.putNext();
                listener.completed();
            } catch (RuntimeException failure) {
                listener.error(failure);
            }
        }
    }

    private static final class NestedDictionaryProducer extends NoOpFlightProducer {
        private final RootAllocator allocator;
        private final long id;
        private final String first;
        private final String second;

        NestedDictionaryProducer(RootAllocator allocator, long id, String first, String second) {
            this.allocator = allocator;
            this.id = id;
            this.first = first;
            this.second = second;
        }

        @Override
        public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
            var encoding = new DictionaryEncoding(id, false, new ArrowType.Int(32, true));
            var item = new Field("item", new FieldType(true, encoding.getIndexType(), encoding,
                    Map.of("logical", "labels")), List.of());
            var list = new Field("items", FieldType.nullable(ArrowType.List.INSTANCE), List.of(item));
            var schema = new Schema(List.of(list), Map.of("fixture", "logical-sequence"));
            var values = new VarCharVector("labels-" + id, allocator);
            try (var provider = new DictionaryProvider.MapDictionaryProvider(new Dictionary(values, encoding));
                    var root = VectorSchemaRoot.create(schema, allocator)) {
                values.allocateNew();
                values.setSafe(0, first.getBytes(StandardCharsets.UTF_8));
                values.setSafe(1, second.getBytes(StandardCharsets.UTF_8));
                values.setValueCount(2);
                root.allocateNew();
                listener.start(root, provider, new IpcOption());
                var lists = (ListVector) root.getVector(0);
                var indexes = (IntVector) lists.getDataVector();
                int start = lists.startNewValue(0);
                indexes.setSafe(start, 0);
                indexes.setNull(start + 1);
                indexes.setSafe(start + 2, 1);
                lists.endValue(0, 3);
                start = lists.startNewValue(1);
                indexes.setSafe(start, 1);
                lists.endValue(1, 1);
                root.setRowCount(2);
                listener.putNext();
                listener.completed();
            } catch (RuntimeException failure) {
                listener.error(failure);
            }
        }
    }

    private static final class EmptyProducer extends NoOpFlightProducer {
        private final RootAllocator allocator;

        EmptyProducer(RootAllocator allocator) {
            this.allocator = allocator;
        }

        @Override
        public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
            try (var root = VectorSchemaRoot.of(new IntVector("empty_id", allocator))) {
                listener.start(root);
                listener.completed();
            } catch (RuntimeException failure) {
                listener.error(failure);
            }
        }
    }
}
