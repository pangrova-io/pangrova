package org.pangrova.server.coordinator.governance;

import com.google.protobuf.ByteString;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.transport.client.FlightResultFetcher;
import org.pangrova.transport.client.ResultCursor;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedInputWitnessFlightReadbackTest {
    private static final long FLIGHT_DEADLINE_MILLIS = 5_000;

    @Test
    void completeOriginalRowsOnly() {
        var detail = GeneratedInputWitnessReadContract.detail("original", artifact());
        var rows = List.of(row(1L, 14L), row(0L, 8L));
        var result = GeneratedInputWitnessFlightReadback.readCursor(cursor(schema(), rows), detail, () -> {});
        assertThat(result).hasSize(2);
        assertThat(result.get(0)).isEqualTo(new GeneratedInputWitnessFlightReadback.ObservedRow(
                "source", 0, 8, "00".repeat(32)));
        assertThatThrownBy(() -> result.clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void incompleteDuplicateOutOfExtentAndWrongSchemaRejected() {
        assertRejected(schema(), List.<Object[]>of(row(0L, 8L)));
        assertRejected(schema(), List.of(row(0L, 8L), row(0L, 9L)));
        assertRejected(schema(), List.of(row(0L, 8L), row(1L, 8L)));
        assertRejected(schema(), List.of(row(2L, 8L), row(1L, 9L)));
        assertRejected(schema(), List.of(row(0L, 8L), row(1L, 9L), row(2L, 10L)));
        var fields = new ArrayList<>(schema());
        fields.set(0, column("foreign", Types.VARCHAR, "VARCHAR"));
        assertRejected(fields, List.of(row(0L, 8L), row(1L, 9L)));
    }

    @Test
    void nullOrCoercedOrMissingOutputAndLostOwnerRejected() {
        for (int i = 0; i < 6; i++) {
            var invalid = row(0L, 8L);
            invalid[i] = null;
            assertRejected(schema(), List.of(invalid, row(1L, 9L)));
        }
        var invalid = row(0L, 8L);
        invalid[1] = 0;
        assertRejected(schema(), List.of(invalid, row(1L, 9L)));
        invalid = row(0L, 8L);
        invalid[3] = "00".repeat(32);
        assertRejected(schema(), List.of(invalid, row(1L, 9L)));
        invalid = row(0L, 8L);
        invalid[5] = false;
        assertRejected(schema(), List.of(invalid, row(1L, 9L)));
        AtomicInteger checks = new AtomicInteger();
        assertThatThrownBy(() -> GeneratedInputWitnessFlightReadback.readCursor(
                cursor(schema(), List.of(row(0L, 8L), row(1L, 9L))),
                GeneratedInputWitnessReadContract.detail("original", artifact()), () -> {
                    if (checks.incrementAndGet() == 3) throw new IllegalStateException("owner changed");
                })).hasMessage("owner changed");
    }

    @Test
    void actualFlightWitnessCannotEscapeDeadlineDuringFinalAuthorityRecheck() throws Exception {
        var detail = GeneratedInputWitnessReadContract.detail("original", artifact());
        try (var allocator = new RootAllocator(16L * 1024 * 1024);
                var server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new WitnessProducer(allocator)).build().start();
                var flight = new FlightResultFetcher()) {
            var endpoint = new ResultEndpoint("127.0.0.1", server.getPort(), "original",
                    ResultProtocol.GRPC.value());
            assertThat(GeneratedInputWitnessFlightReadback.read(flight, endpoint, endpoint, detail,
                    System.currentTimeMillis() + FLIGHT_DEADLINE_MILLIS, () -> {})).hasSize(2);
            var checks = new AtomicInteger();
            long deadline = System.currentTimeMillis() + FLIGHT_DEADLINE_MILLIS;
            assertThatThrownBy(() -> GeneratedInputWitnessFlightReadback.read(flight, endpoint, endpoint, detail,
                    deadline, () -> {
                        // Initial admission, two actual rows, final roster check, then final authorization.
                        if (checks.incrementAndGet() == 5) awaitDeadline(deadline);
                    })).hasMessageContaining("deadline expired");
            assertThat(checks.get()).isEqualTo(5);
        }
    }

    private static void awaitDeadline(long deadline) {
        var neverReleased = new CountDownLatch(1);
        try {
            while (System.currentTimeMillis() < deadline) {
                neverReleased.await(deadline - System.currentTimeMillis() + 1, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Witness test interrupted", interrupted);
        }
    }

    private static final class WitnessProducer extends NoOpFlightProducer {
        private final RootAllocator allocator;

        private WitnessProducer(RootAllocator allocator) { this.allocator = allocator; }

        @Override
        public void getStream(FlightProducer.CallContext context, Ticket ticket,
                FlightProducer.ServerStreamListener listener) {
            try (var root = VectorSchemaRoot.of(new VarCharVector("source_object_id", allocator),
                    new BigIntVector("ordinal", allocator), new BigIntVector("physical_position", allocator),
                    new VarBinaryVector("input_sha256", allocator), new BitVector("input_present", allocator),
                    new BitVector("output_present", allocator))) {
                root.allocateNew();
                for (int i = 0; i < 2; i++) {
                    ((VarCharVector) root.getVector(0)).setSafe(i, "source".getBytes(StandardCharsets.UTF_8));
                    ((BigIntVector) root.getVector(1)).setSafe(i, i);
                    ((BigIntVector) root.getVector(2)).setSafe(i, i + 8L);
                    ((VarBinaryVector) root.getVector(3)).setSafe(i, new byte[32]);
                    ((BitVector) root.getVector(4)).setSafe(i, 1);
                    ((BitVector) root.getVector(5)).setSafe(i, 1);
                }
                root.setRowCount(2);
                listener.start(root);
                listener.putNext();
                listener.completed();
            }
        }
    }

    private static void assertRejected(List<ColumnDescriptor> schema, List<Object[]> rows) {
        assertThatThrownBy(() -> GeneratedInputWitnessFlightReadback.readCursor(cursor(schema, rows),
                GeneratedInputWitnessReadContract.detail("original", artifact()), () -> {}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Object[] row(long ordinal, long position) {
        return new Object[] {"source", ordinal, position, new byte[32], true, true};
    }

    private static List<ColumnDescriptor> schema() {
        return List.of(column("source_object_id", Types.VARCHAR, "VARCHAR"),
                column("ordinal", Types.BIGINT, "BIGINT"),
                column("physical_position", Types.BIGINT, "BIGINT"),
                column("input_sha256", Types.VARBINARY, "VARBINARY"),
                column("input_present", Types.BOOLEAN, "BOOLEAN"),
                column("output_present", Types.BOOLEAN, "BOOLEAN"));
    }

    private static ColumnDescriptor column(String name, int type, String label) {
        return new ColumnDescriptor(name, type, label, 0, 0, false, Optional.empty(), Optional.empty());
    }

    private static ResultCursor cursor(List<ColumnDescriptor> schema, List<Object[]> values) {
        return new ResultCursor() {
            private int index = -1;
            @Override public List<ColumnDescriptor> columns() { return schema; }
            @Override public boolean next() { return ++index < values.size(); }
            @Override public Object value(int column) { return values.get(index)[column]; }
            @Override public void close() {}
        };
    }

    private static ArtifactBinding artifact() {
        return PublishedGenerationBindingChecksum.sign(ArtifactBinding.newBuilder()
                .setArtifactId("artifact").setArtifactType("GENERATED_COLUMN_VALUES").setGeneration("11".repeat(32))
                .setSourceId("table").setSourceSnapshot("42").setReadEpoch("00".repeat(32)).setManifestChecksum(digest())
                .addProperties(org.pangrova.protocol.v2.NamedValue.newBuilder().setName("vector_dimension")
                        .setValue(org.pangrova.protocol.v2.TypedValue.newBuilder().setInt64Value(2)))
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .addSplitObjects(object("GENERATED_VALUES", 0)).addSplitObjects(object("ROW_LOCATORS", 1)).build());
    }

    private static ArtifactObject object(String role, int ordinal) {
        return ArtifactObject.newBuilder().setObjectId(role).setObjectRole(role).setOrdinal(ordinal)
                .setSourceObjectId("source").setOpaqueUri("/tmp/original/" + role).setRowCount(2).setSizeBytes(100)
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT).setChecksum(digest()).build();
    }

    private static Checksum digest() {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(new byte[32])).build();
    }
}
