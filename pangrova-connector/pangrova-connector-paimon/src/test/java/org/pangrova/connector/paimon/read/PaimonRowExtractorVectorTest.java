package org.pangrova.connector.paimon.read;

import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.row.RowFileFormatFactory;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.PageOutputFormat;
import org.pangrova.connector.paimon.handle.PaimonColumnHandle;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.types.value.ColumnValue;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real Paimon SDK primitive VECTOR values on the ordinary typed-row extraction path. */
class PaimonRowExtractorVectorTest {

    @Test
    void preservesFloatingPointCoordinatesAndOwnsTheResult() {
        float[] floats = {Float.intBitsToFloat(0x7fc12345), -0.0f, Float.POSITIVE_INFINITY};
        double[] doubles = {Double.longBitsToDouble(0x7ff8000012345678L), -0.0, Double.NEGATIVE_INFINITY};
        var floatVector = BinaryVector.fromPrimitiveArray(floats);
        var doubleVector = BinaryVector.fromPrimitiveArray(doubles);
        var row = GenericRow.of(floatVector, doubleVector);
        var single = assertInstanceOf(ColumnValue.VectorValue.class,
                PaimonRowExtractor.getColumnValue(row, 0, DataTypes.VECTOR(3, DataTypes.FLOAT())));
        var precise = assertInstanceOf(ColumnValue.DoubleVectorValue.class,
                PaimonRowExtractor.getColumnValue(row, 1, DataTypes.VECTOR(3, DataTypes.DOUBLE())));

        floatVector.setFloat(0, 0.0f);
        doubleVector.setDouble(0, 0.0);
        float[] observed = single.value();
        observed[0] = 0.0f;
        double[] observedDouble = precise.value();
        observedDouble[0] = 0.0;
        assertArrayEquals(new int[] {0x7fc12345, 0x80000000, 0x7f800000},
                new int[] {Float.floatToRawIntBits(single.value()[0]), Float.floatToRawIntBits(single.value()[1]),
                        Float.floatToRawIntBits(single.value()[2])});
        assertArrayEquals(Arrays.stream(doubles).mapToLong(Double::doubleToRawLongBits).toArray(),
                Arrays.stream(precise.value()).mapToLong(Double::doubleToRawLongBits).toArray());
    }

    @Test
    void readsEveryOtherSdkPrimitiveWithoutConvertingItToFloatingPoint() {
        assertArrayVector(BinaryVector.fromPrimitiveArray(new boolean[] {true, false}),
                DataTypes.BOOLEAN(), List.of(true, false));
        assertArrayVector(BinaryVector.fromPrimitiveArray(new byte[] {Byte.MIN_VALUE, Byte.MAX_VALUE}),
                DataTypes.TINYINT(), List.of((int) Byte.MIN_VALUE, (int) Byte.MAX_VALUE));
        assertArrayVector(BinaryVector.fromPrimitiveArray(new short[] {Short.MIN_VALUE, Short.MAX_VALUE}),
                DataTypes.SMALLINT(), List.of((int) Short.MIN_VALUE, (int) Short.MAX_VALUE));
        assertArrayVector(BinaryVector.fromPrimitiveArray(new int[] {Integer.MIN_VALUE, Integer.MAX_VALUE}),
                DataTypes.INT(), List.of(Integer.MIN_VALUE, Integer.MAX_VALUE));
        assertArrayVector(BinaryVector.fromPrimitiveArray(new long[] {Long.MIN_VALUE, Long.MAX_VALUE}),
                DataTypes.BIGINT(), List.of(Long.MIN_VALUE, Long.MAX_VALUE));
    }

    @Test
    void keepsOuterNullAndRejectsInconsistentVectorDimensions() {
        var elementTypes = List.of(DataTypes.BOOLEAN(), DataTypes.TINYINT(), DataTypes.SMALLINT(),
                DataTypes.INT(), DataTypes.BIGINT(), DataTypes.FLOAT(), DataTypes.DOUBLE());
        for (DataType element : elementTypes) {
            assertInstanceOf(ColumnValue.NullValue.class, PaimonRowExtractor.getColumnValue(
                    GenericRow.of((Object) null), 0, DataTypes.VECTOR(2, element)));
        }

        var vector = BinaryVector.fromPrimitiveArray(new float[] {1, 2, 3});
        var mismatch = assertThrows(IllegalArgumentException.class, () -> PaimonRowExtractor.getColumnValue(
                GenericRow.of(vector), 0, DataTypes.VECTOR(2, DataTypes.FLOAT())));
        assertEquals("Paimon vector dimension differs from its declaration", mismatch.getMessage());
        assertThrows(IllegalArgumentException.class, () -> DataTypes.VECTOR(0, DataTypes.FLOAT()));
        assertThrows(UnsupportedOperationException.class, () -> vector.setNullAt(0));
    }

    @Test
    void retainsTheOrdinaryArrayMapRowAndScalarPaths() {
        var map = new LinkedHashMap<Integer, Integer>();
        map.put(7, null);
        map.put(9, 11);
        var nested = GenericRow.of(BinaryVector.fromPrimitiveArray(new long[] {Long.MIN_VALUE, Long.MAX_VALUE}));
        var row = GenericRow.of(new GenericArray(new Integer[] {1, null, 3}), new GenericMap(map),
                nested, Long.MIN_VALUE);
        var array = assertInstanceOf(ColumnValue.ArrayValue.class, PaimonRowExtractor.getColumnValue(
                row, 0, DataTypes.ARRAY(DataTypes.INT())));
        assertEquals(Arrays.asList(1, null, 3), array.elements());
        var extractedMap = assertInstanceOf(ColumnValue.MapValue.class, PaimonRowExtractor.getColumnValue(
                row, 1, DataTypes.MAP(DataTypes.INT(), DataTypes.INT())));
        assertEquals(map, extractedMap.entries());
        var struct = assertInstanceOf(ColumnValue.RowValue.class, PaimonRowExtractor.getColumnValue(
                row, 2, RowType.of(DataTypes.VECTOR(2, DataTypes.BIGINT()))));
        assertEquals(List.of(List.of(Long.MIN_VALUE, Long.MAX_VALUE)), struct.fields());
        assertEquals(new ColumnValue.LongValue(Long.MIN_VALUE),
                PaimonRowExtractor.getColumnValue(row, 3, DataTypes.BIGINT()));
        assertThrows(IllegalArgumentException.class, () -> PaimonRowExtractor.getColumnValue(
                GenericRow.of(new GenericMap(java.util.Collections.singletonMap(null, 1))), 0,
                DataTypes.MAP(DataTypes.INT(), DataTypes.INT())));
    }

    @Test
    void readsAllSevenVectorElementsFromPhysicalFile(@TempDir Path directory) throws Exception {
        var schema = new RowType(List.of(
                new DataField(1, "id", DataTypes.BIGINT()),
                new DataField(2, "boolean_vector", DataTypes.VECTOR(2, DataTypes.BOOLEAN())),
                new DataField(3, "byte_vector", DataTypes.VECTOR(2, DataTypes.TINYINT())),
                new DataField(4, "short_vector", DataTypes.VECTOR(2, DataTypes.SMALLINT())),
                new DataField(5, "int_vector", DataTypes.VECTOR(2, DataTypes.INT())),
                new DataField(6, "long_vector", DataTypes.VECTOR(2, DataTypes.BIGINT())),
                new DataField(7, "float_vector", DataTypes.VECTOR(3, DataTypes.FLOAT())),
                new DataField(8, "double_vector", DataTypes.VECTOR(3, DataTypes.DOUBLE()))));
        var format = new RowFileFormatFactory().create(new FileFormatFactory.FormatContext(new Options(), 2, 2));
        var io = new LocalFileIO();
        var path = new org.apache.paimon.fs.Path(directory.resolve("vectors.row").toString());
        try (var writer = format.createWriterFactory(schema).create(io.newOutputStream(path, false), "zstd")) {
            writer.addElement(GenericRow.of(1L, BinaryVector.fromPrimitiveArray(new boolean[] {true, false}),
                    BinaryVector.fromPrimitiveArray(new byte[] {Byte.MIN_VALUE, Byte.MAX_VALUE}),
                    BinaryVector.fromPrimitiveArray(new short[] {Short.MIN_VALUE, Short.MAX_VALUE}),
                    BinaryVector.fromPrimitiveArray(new int[] {Integer.MIN_VALUE, Integer.MAX_VALUE}),
                    BinaryVector.fromPrimitiveArray(new long[] {Long.MIN_VALUE, Long.MAX_VALUE}),
                    BinaryVector.fromPrimitiveArray(new float[] {Float.intBitsToFloat(0x7fc12345), -0.0f,
                            Float.POSITIVE_INFINITY}),
                    BinaryVector.fromPrimitiveArray(new double[] {Double.longBitsToDouble(0x7ff8000012345678L),
                            -0.0, Double.NEGATIVE_INFINITY})));
            writer.addElement(GenericRow.of(2L, null, null, null, null, null, null, null));
        }
        assertTrue(io.getFileSize(path) > 0);
        var reader = format.createReaderFactory(schema, schema, null).createReader(
                new FormatReaderContext(io, path, io.getFileSize(path), null, new ReadBatchSizer()));
        var columns = schema.getFields().stream().map(field -> new PaimonColumnHandle(field.id(), field.name(),
                PaimonTypeMapper.toPangrovaType(field.type()))).toList();
        var source = new PaimonPageSource(reader, columns, schema, 1, reader);
        try {
            assertEquals(PageOutputFormat.ROW, source.preferredFormat());
            assertNull(source.getNextNativePage());
            var firstPage = source.getNextPage();
            assertEquals(1, firstPage.getPositionCount());
            var row = firstPage.rows().get(0);
            assertEquals(new ColumnValue.LongValue(1), row.get("id"));
            assertEquals(List.of(true, false), row.getRaw("boolean_vector"));
            assertEquals(List.of((int) Byte.MIN_VALUE, (int) Byte.MAX_VALUE), row.getRaw("byte_vector"));
            assertEquals(List.of((int) Short.MIN_VALUE, (int) Short.MAX_VALUE), row.getRaw("short_vector"));
            assertEquals(List.of(Integer.MIN_VALUE, Integer.MAX_VALUE), row.getRaw("int_vector"));
            assertEquals(List.of(Long.MIN_VALUE, Long.MAX_VALUE), row.getRaw("long_vector"));
            var floats = assertInstanceOf(ColumnValue.VectorValue.class, row.get("float_vector")).value();
            var doubles = assertInstanceOf(ColumnValue.DoubleVectorValue.class, row.get("double_vector")).value();
            assertEquals(3, floats.length);
            assertEquals(3, doubles.length);
            assertArrayEquals(new int[] {0x7fc12345, 0x80000000, 0x7f800000},
                    new int[] {Float.floatToRawIntBits(floats[0]), Float.floatToRawIntBits(floats[1]),
                            Float.floatToRawIntBits(floats[2])});
            assertArrayEquals(new long[] {0x7ff8000012345678L, Long.MIN_VALUE, 0xfff0000000000000L},
                    Arrays.stream(doubles).mapToLong(Double::doubleToRawLongBits).toArray());
            var nextPage = source.getNextPage();
            assertEquals(1, nextPage.getPositionCount());
            var nullRow = nextPage.rows().get(0);
            assertEquals(new ColumnValue.LongValue(2), nullRow.get("id"));
            for (var column : columns.subList(1, columns.size())) {
                assertInstanceOf(ColumnValue.NullValue.class, nullRow.get(column.name()));
            }
            assertNull(source.getNextPage());
            assertTrue(source.isFinished());
        } finally {
            source.close();
        }
    }

    private static void assertArrayVector(BinaryVector vector, DataType element, List<?> expected) {
        var result = assertInstanceOf(ColumnValue.ArrayValue.class, PaimonRowExtractor.getColumnValue(
                GenericRow.of(vector), 0, DataTypes.VECTOR(expected.size(), element)));
        assertEquals(expected, result.elements());
    }
}
