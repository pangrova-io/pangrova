package org.pangrova.transport.client;

import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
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

import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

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

    private static long deadline() {
        return System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(15);
    }

    private static ResultEndpoint endpoint(FlightServer server) {
        return new ResultEndpoint("127.0.0.1", server.getPort(), "fixture", "grpc");
    }

    private static final class DictionaryProducer extends NoOpFlightProducer {
        private final RootAllocator allocator;

        DictionaryProducer(RootAllocator allocator) {
            this.allocator = allocator;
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
                values.setSafe(0, "湖".getBytes(StandardCharsets.UTF_8));
                values.setSafe(1, "warehouse".getBytes(StandardCharsets.UTF_8));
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
