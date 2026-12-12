package org.pangrova.client.jdbc;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.transport.client.ArrowBatchDecoder;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.channels.Channels;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Standard JDBC metadata backed by real Arrow wire declarations and decoded signed values. */
class JdbcSignedArrowMetadataTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void actualArrowSchemaDefinesSignedNumericAndBinaryMetadataEvenWhenEmpty(boolean empty) throws Exception {
        byte[] bytes;
        try (var allocator = new RootAllocator(8L * 1024 * 1024);
             var root = VectorSchemaRoot.of(new TinyIntVector("tiny", allocator),
                     new SmallIntVector("small", allocator), new IntVector("integer", allocator),
                     new BigIntVector("big", allocator), new DecimalVector("amount", allocator, 23, 7),
                     new VarBinaryVector("variable", allocator));
             var output = new ByteArrayOutputStream()) {
            root.allocateNew();
            if (!empty) {
                ((TinyIntVector) root.getVector(0)).setSafe(0, Byte.MIN_VALUE);
                ((SmallIntVector) root.getVector(1)).setSafe(0, Short.MAX_VALUE);
                ((IntVector) root.getVector(2)).setSafe(0, Integer.MIN_VALUE);
                ((BigIntVector) root.getVector(3)).setSafe(0, Long.MAX_VALUE);
                ((DecimalVector) root.getVector(4)).setSafe(0, new BigDecimal("1234567890123456.7654321"));
                ((VarBinaryVector) root.getVector(5)).setSafe(0, new byte[]{0, 7});
            }
            root.setRowCount(empty ? 0 : 1);
            try (var writer = new ArrowStreamWriter(root, null, Channels.newChannel(output))) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            bytes = output.toByteArray();
        }
        var batch = ArrowBatchDecoder.decode(bytes);
        try (var rows = ResultSetTestFixtures.fromBatch(batch)) {
            verify(rows.getMetaData());
            if (!empty) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getObject(1)).isInstanceOf(Byte.class).isEqualTo(Byte.MIN_VALUE);
                assertThat(rows.getObject(2)).isInstanceOf(Short.class).isEqualTo(Short.MAX_VALUE);
                assertThat(rows.getObject(3)).isInstanceOf(Integer.class).isEqualTo(Integer.MIN_VALUE);
                assertThat(rows.getObject(4)).isInstanceOf(Long.class).isEqualTo(Long.MAX_VALUE);
                assertThat(rows.getObject(5)).isEqualTo(new BigDecimal("1234567890123456.7654321"));
                assertThat(rows.getBytes(6)).containsExactly(0, 7);
            }
            assertThat(rows.next()).isFalse();
        }
    }

    private static void verify(ResultSetMetaData metadata) throws SQLException {
        assertThat(metadata.getColumnCount()).isEqualTo(6);
        var types = List.of(Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.DECIMAL,
                Types.VARBINARY);
        var names = List.of("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "DECIMAL(23,7)", "VARBINARY");
        var classes = List.of(Byte.class, Short.class, Integer.class, Long.class, BigDecimal.class,
                byte[].class);
        var precisions = List.of(3, 5, 10, 19, 23, 0);
        // Text width of the value this driver returns; zero means an unbounded binary column.
        var displaySizes = List.of(4, 6, 11, 20, 25, 0);
        for (int index = 1; index <= types.size(); index++) {
            assertThat(metadata.getColumnType(index)).isEqualTo(types.get(index - 1));
            // A declared SQL name, never the Arrow storage the value happens to use.
            assertThat(metadata.getColumnTypeName(index)).isEqualTo(names.get(index - 1));
            assertThat(metadata.getColumnClassName(index)).isEqualTo(classes.get(index - 1).getName());
            assertThat(metadata.getPrecision(index)).isEqualTo(precisions.get(index - 1));
            assertThat(metadata.getScale(index)).isEqualTo(index == 5 ? 7 : 0);
            assertThat(metadata.isSigned(index)).isEqualTo(index <= 5);
            assertThat(metadata.getColumnDisplaySize(index)).isEqualTo(displaySizes.get(index - 1));
        }
    }
}
