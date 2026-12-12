package org.pangrova.transport.client;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.transport.client.exception.TransportException;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.sql.Types;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins the SQL identity a result column publishes: the name, JDBC code, and width must describe the type the
 * engine declares, never the Arrow storage that carries it, and a storage shape outside the engine's result
 * vocabulary must be refused rather than guessed.
 */
class ArrowResultTypeIdentityTest {

    @ParameterizedTest
    @CsvSource({
            "BOOLEAN, BOOLEAN", "TINYINT, TINYINT", "SMALLINT, SMALLINT", "INTEGER, INTEGER",
            "BIGINT, BIGINT", "REAL, FLOAT", "DOUBLE, DOUBLE", "VARCHAR, VARCHAR", "VARBINARY, VARBINARY",
            "LARGE_UTF8, VARCHAR", "LARGE_BINARY, VARBINARY", "FIXED_SIZE_BINARY, 'BINARY(5)'",
            "DATE, DATE", "TIME, 'TIME(6)'", "TIMESTAMP, 'TIMESTAMP(6)'", "TIMESTAMP_TZ, 'TIMESTAMP_TZ(6)'",
            "DECIMAL, 'DECIMAL(12,3)'", "UUID, UUID", "ARRAY_INT, 'ARRAY(INTEGER)'",
            "ARRAY_ARRAY_VARCHAR, 'ARRAY(ARRAY(VARCHAR))'", "STRUCT, 'ROW(a INTEGER,b VARCHAR)'",
            "MAP, 'MAP(VARCHAR,INTEGER)'", "NULL, NULL_ONLY"
    })
    void publishedShapeCarriesItsCanonicalSqlName(String shape, String expectedName) {
        ColumnDescriptor column = descriptor(shape);
        assertThat(column.sqlTypeName()).isEqualTo(expectedName);
        assertThat(column.typeName()).isEqualTo(expectedName);
    }

    @ParameterizedTest
    @CsvSource({
            "BOOLEAN, 16", "TINYINT, -6", "SMALLINT, 5", "INTEGER, 4", "BIGINT, -5",
            "REAL, 7", "DOUBLE, 8", "VARCHAR, 12", "VARBINARY, -3",
            "LARGE_UTF8, 12", "LARGE_BINARY, -3", "FIXED_SIZE_BINARY, -2",
            "DATE, 91", "TIME, 92", "TIMESTAMP, 93", "TIMESTAMP_TZ, 2014", "DECIMAL, 3", "UUID, 1111",
            "ARRAY_INT, 2003", "ARRAY_ARRAY_VARCHAR, 2003", "STRUCT, 1111", "MAP, 1111", "NULL, 0"
    })
    void publishedShapeCarriesTheJdbcCodeOfItsSqlType(String shape, int expectedCode) {
        assertThat(descriptor(shape).sqlType()).isEqualTo(expectedCode);
    }

    @Test
    void float32IsFloatAndReportsTheRealCode() {
        ColumnDescriptor column = descriptor("REAL");
        assertThat(column.sqlType()).isEqualTo(Types.REAL);
        assertThat(column.sqlTypeName()).isEqualTo("FLOAT");
        assertThat(column.precision()).isEqualTo(7);
    }

    @Test
    void temporalColumnDeclaresItsFractionalDigitsAsPrecisionAndScale() {
        for (String shape : List.of("TIME", "TIMESTAMP", "TIMESTAMP_TZ")) {
            ColumnDescriptor column = descriptor(shape);
            assertThat(column.scale()).isEqualTo(6);
            assertThat(column.precision()).as(shape).isEqualTo(6);
        }
    }

    @Test
    void decodedFloatKeepsItsDeclaredThirtyTwoBitDomain() throws Exception {
        Field field = new Field("f", FieldType.nullable(new ArrowType.FloatingPoint(
                FloatingPointPrecision.SINGLE)), null);
        byte[] bytes;
        try (var allocator = new RootAllocator();
                var root = VectorSchemaRoot.create(new Schema(List.of(field)), allocator);
                var out = new ByteArrayOutputStream()) {
            root.allocateNew();
            ((Float4Vector) root.getVector(0)).setSafe(0, 1.5f);
            root.setRowCount(1);
            try (var writer = new ArrowStreamWriter(root, null, Channels.newChannel(out))) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            bytes = out.toByteArray();
        }
        var batch = ArrowBatchDecoder.decode(bytes);
        assertThat(batch.rows().get(0)[0]).isInstanceOf(Float.class).isEqualTo(1.5f);
        assertThat(batch.columns().get(0).sqlTypeName()).isEqualTo("FLOAT");
    }

    /** Storage whose domain no SQL type of this engine describes is refused, not narrowed to a guess. */
    @ParameterizedTest
    @ValueSource(strings = {"UNSIGNED_INT", "UNSIGNED_BIGINT", "INTERVAL", "DURATION"})
    void storageOutsideTheResultVocabularyIsRefused(String shape) {
        assertThatThrownBy(() -> descriptor(shape))
                .isInstanceOf(TransportException.class)
                .hasMessageContaining("is not a type this engine publishes");
    }

    /** Staged object columns arrive as a foreign extension over binary storage, which is described as binary. */
    @Test
    void foreignExtensionOverBinaryStoragePublishesItsBinaryDeclaration() {
        Field blob = new Field("payload", new FieldType(true, new ArrowType.LargeBinary(), null,
                Map.of("ARROW:extension:name", "lance.blob.v2")), null);
        ColumnDescriptor column = ArrowBatchDecoder.buildColumns(new Schema(List.of(blob))).get(0);
        assertThat(column.sqlType()).isEqualTo(Types.VARBINARY);
        assertThat(column.sqlTypeName()).isEqualTo("VARBINARY");
    }

    private static ColumnDescriptor descriptor(String shape) {
        return ArrowBatchDecoder.buildColumns(new Schema(List.of(field(shape)))).get(0);
    }

    private static Field field(String shape) {
        return switch (shape) {
            case "BOOLEAN" -> new Field("c", FieldType.notNullable(ArrowType.Bool.INSTANCE), null);
            case "TINYINT" -> primitive(new ArrowType.Int(8, true));
            case "SMALLINT" -> primitive(new ArrowType.Int(16, true));
            case "INTEGER" -> primitive(new ArrowType.Int(32, true));
            case "BIGINT" -> primitive(new ArrowType.Int(64, true));
            case "REAL" -> new Field("c", FieldType.nullable(
                    new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)), null);
            case "DOUBLE" -> new Field("c", FieldType.nullable(
                    new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null);
            case "DECIMAL" -> primitive(new ArrowType.Decimal(12, 3, 128));
            case "VARCHAR" -> primitive(ArrowType.Utf8.INSTANCE);
            case "VARBINARY" -> primitive(ArrowType.Binary.INSTANCE);
            case "DATE" -> primitive(new ArrowType.Date(DateUnit.DAY));
            case "TIME" -> primitive(new ArrowType.Time(TimeUnit.MICROSECOND, 64));
            case "TIMESTAMP" -> primitive(new ArrowType.Timestamp(TimeUnit.MICROSECOND, null));
            case "TIMESTAMP_TZ" -> primitive(new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"));
            case "UUID" -> new Field("c", new FieldType(true, new ArrowType.FixedSizeBinary(16), null,
                    Map.of("ARROW:extension:name", "arrow.uuid", "ARROW:extension:metadata", "")), null);
            case "ARRAY_INT" -> new Field("c", FieldType.nullable(ArrowType.List.INSTANCE),
                    List.of(primitive(new ArrowType.Int(32, true))));
            case "ARRAY_ARRAY_VARCHAR" -> new Field("c", FieldType.nullable(ArrowType.List.INSTANCE),
                    List.of(new Field("item", FieldType.nullable(ArrowType.List.INSTANCE),
                            List.of(primitive(ArrowType.Utf8.INSTANCE)))));
            case "STRUCT" -> new Field("c", FieldType.nullable(new ArrowType.Struct()),
                    List.of(named("a", new ArrowType.Int(32, true)), named("b", ArrowType.Utf8.INSTANCE)));
            case "MAP" -> new Field("c", FieldType.nullable(new ArrowType.Map(false)), List.of(
                    new Field("entries", FieldType.notNullable(new ArrowType.Struct()),
                            List.of(primitive(ArrowType.Utf8.INSTANCE),
                                    primitive(new ArrowType.Int(32, true))))));
            case "NULL" -> primitive(ArrowType.Null.INSTANCE);
            case "UNSIGNED_INT" -> primitive(new ArrowType.Int(32, false));
            case "UNSIGNED_BIGINT" -> primitive(new ArrowType.Int(64, false));
            case "LARGE_UTF8" -> primitive(ArrowType.LargeUtf8.INSTANCE);
            case "LARGE_BINARY" -> primitive(ArrowType.LargeBinary.INSTANCE);
            case "DATE64" -> primitive(new ArrowType.Date(DateUnit.MILLISECOND));
            case "TIME_SECOND" -> primitive(new ArrowType.Time(TimeUnit.SECOND, 32));
            case "TIME_MILLISECOND" -> primitive(new ArrowType.Time(TimeUnit.MILLISECOND, 32));
            case "TIME_NANOSECOND" -> primitive(new ArrowType.Time(TimeUnit.NANOSECOND, 64));
            case "TIMESTAMP_SECOND" -> primitive(new ArrowType.Timestamp(TimeUnit.SECOND, null));
            case "TIMESTAMP_NANOSECOND" -> primitive(new ArrowType.Timestamp(TimeUnit.NANOSECOND, null));
            case "INTERVAL" -> primitive(new ArrowType.Interval(org.apache.arrow.vector.types.IntervalUnit.YEAR_MONTH));
            case "DURATION" -> primitive(new ArrowType.Duration(TimeUnit.MILLISECOND));
            case "FIXED_SIZE_BINARY" -> primitive(new ArrowType.FixedSizeBinary(5));
            default -> throw new IllegalArgumentException("Unknown fixture shape: " + shape);
        };
    }

    private static Field primitive(ArrowType type) {
        return new Field("c", FieldType.nullable(type), null);
    }

    private static Field named(String name, ArrowType type) {
        return new Field(name, FieldType.nullable(type), null);
    }
}
