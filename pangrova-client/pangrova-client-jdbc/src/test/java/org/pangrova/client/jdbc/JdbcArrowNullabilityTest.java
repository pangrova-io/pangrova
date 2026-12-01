package org.pangrova.client.jdbc;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.transport.client.ArrowBatchDecoder;
import org.pangrova.transport.client.exception.TransportException;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.sql.ResultSetMetaData;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exact ordinary field declarations survive actual Arrow IPC, including zero-row results. */
class JdbcArrowNullabilityTest {
    private static final UUID VALUE = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void ordinaryScalarAndUuidNullabilityComesFromWireNotObservedRows(boolean empty) throws Exception {
        var batch = ArrowBatchDecoder.decode(encode(empty, false));
        assertThat(batch.columns()).extracting(column -> column.allowsNull())
                .containsExactly(false, true, false, true);
        try (var rows = ResultSetTestFixtures.fromBatch(batch)) {
            var metadata = rows.getMetaData();
            assertThat(metadata.isNullable(1)).isEqualTo(ResultSetMetaData.columnNoNulls);
            assertThat(metadata.isNullable(2)).isEqualTo(ResultSetMetaData.columnNullable);
            assertThat(metadata.isNullable(3)).isEqualTo(ResultSetMetaData.columnNoNulls);
            assertThat(metadata.isNullable(4)).isEqualTo(ResultSetMetaData.columnNullable);
            if (!empty) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt("required_int")).isEqualTo(42);
                assertThat(rows.getInt("nullable_int")).isZero();
                assertThat(rows.wasNull()).isTrue();
                assertThat(rows.getObject("required_uuid", UUID.class)).isEqualTo(VALUE);
                assertThat(rows.wasNull()).isFalse();
                assertThat(rows.getObject("nullable_uuid", UUID.class)).isNull();
                assertThat(rows.wasNull()).isTrue();
            }
            assertThat(rows.next()).isFalse();
        }
    }

    @Test
    void ordinaryRequiredFieldWithNullFailsInsteadOfInventingSuccessfulResult() throws Exception {
        assertThatThrownBy(() -> ArrowBatchDecoder.decode(encode(false, true)))
                .isInstanceOf(TransportException.class).hasMessageContaining("Required Arrow result field is null");
    }

    private static byte[] encode(boolean empty, boolean nullRequired) throws Exception {
        var integer = new ArrowType.Int(32, true);
        var schema = new Schema(List.of(new Field("required_int", FieldType.notNullable(integer), null),
                new Field("nullable_int", FieldType.nullable(integer), null),
                uuid("required_uuid", false), uuid("nullable_uuid", true)));
        try (var allocator = new RootAllocator(8L * 1024 * 1024);
             var root = VectorSchemaRoot.create(schema, allocator);
             var output = new ByteArrayOutputStream()) {
            root.allocateNew();
            if (!empty) {
                var required = (IntVector) root.getVector(0);
                if (nullRequired) required.setNull(0);
                else required.setSafe(0, 42);
                root.getVector(1).setNull(0);
                ((FixedSizeBinaryVector) root.getVector(2)).setSafe(0, ByteBuffer.allocate(16)
                        .putLong(VALUE.getMostSignificantBits()).putLong(VALUE.getLeastSignificantBits()).array());
                root.getVector(3).setNull(0);
            }
            root.setRowCount(empty ? 0 : 1);
            try (var writer = new ArrowStreamWriter(root, null, Channels.newChannel(output))) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            return output.toByteArray();
        }
    }

    private static Field uuid(String name, boolean nullable) {
        return new Field(name, new FieldType(nullable, new ArrowType.FixedSizeBinary(16), null,
                Map.of("ARROW:extension:name", "arrow.uuid", "ARROW:extension:metadata", "")), null);
    }
}
