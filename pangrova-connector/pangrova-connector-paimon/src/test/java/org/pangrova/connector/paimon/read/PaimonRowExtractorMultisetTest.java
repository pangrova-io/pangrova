package org.pangrova.connector.paimon.read;

import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.parquet.ParquetFileFormatFactory;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.PageOutputFormat;
import org.pangrova.connector.paimon.handle.PaimonColumnHandle;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.types.MapType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.BigIntType;
import org.pangrova.types.primitive.IntegerType;
import org.pangrova.types.value.ColumnValue;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The SDK MULTISET column's published SQL MAP declaration must match its ordinary typed rows. */
class PaimonRowExtractorMultisetTest {

    @Test
    void readsActualMultisetFileWithExactElementCountsAndNullableOuterRows(@TempDir Path directory)
            throws Exception {
        var multiset = DataTypes.MULTISET(DataTypes.BIGINT().notNull());
        var schema = new RowType(List.of(
                new DataField(1, "id", DataTypes.BIGINT()),
                new DataField(2, "bag", multiset),
                new DataField(3, "nested", RowType.of(multiset))));
        assertEquals(PangrovaType.MAP, PaimonTypeMapper.toPangrovaType(multiset));
        assertEquals(new MapType(BigIntType.INSTANCE, IntegerType.INSTANCE),
                PaimonTypeMapper.toParameterizedType(multiset));

        Map<Long, Integer> counts = Map.of(9_007_199_254_740_993L, 3, Long.MIN_VALUE, Integer.MAX_VALUE);
        var format = new ParquetFileFormatFactory().create(new FileFormatFactory.FormatContext(new Options(), 2, 2));
        var io = new LocalFileIO();
        var path = new org.apache.paimon.fs.Path(directory.resolve("multiset.parquet").toString());
        try (var writer = format.createWriterFactory(schema).create(io.newOutputStream(path, false), "zstd")) {
            writer.addElement(GenericRow.of(1L, new GenericMap(counts), GenericRow.of(new GenericMap(counts))));
            writer.addElement(GenericRow.of(2L, new GenericMap(Map.of()), GenericRow.of(new GenericMap(Map.of()))));
            writer.addElement(GenericRow.of(3L, null, GenericRow.of((Object) null)));
        }
        assertTrue(io.getFileSize(path) > 0);
        var reader = format.createReaderFactory(schema, schema, null).createReader(
                new FormatReaderContext(io, path, io.getFileSize(path), null, new ReadBatchSizer()));
        var columns = schema.getFields().stream().map(field -> new PaimonColumnHandle(field.id(), field.name(),
                PaimonTypeMapper.toPangrovaType(field.type()))).toList();
        var source = new PaimonPageSource(reader, columns, schema, 1, reader);
        try {
            assertEquals(PageOutputFormat.ROW, source.preferredFormat());
            var first = source.getNextPage().rows().get(0);
            assertEquals(1L, first.getRaw("id"));
            assertEquals(counts, assertInstanceOf(ColumnValue.MapValue.class, first.get("bag")).entries());
            assertEquals(List.of(counts),
                    assertInstanceOf(ColumnValue.RowValue.class, first.get("nested")).fields());
            var second = source.getNextPage().rows().get(0);
            assertEquals(2L, second.getRaw("id"));
            assertEquals(Map.of(), assertInstanceOf(ColumnValue.MapValue.class, second.get("bag")).entries());
            assertEquals(List.of(Map.of()),
                    assertInstanceOf(ColumnValue.RowValue.class, second.get("nested")).fields());
            var third = source.getNextPage().rows().get(0);
            assertEquals(3L, third.getRaw("id"));
            assertInstanceOf(ColumnValue.NullValue.class, third.get("bag"));
            assertEquals(Collections.singletonList(null),
                    assertInstanceOf(ColumnValue.RowValue.class, third.get("nested")).fields());
            assertNull(source.getNextPage());
            assertTrue(source.isFinished());
        } finally {
            source.close();
        }
    }

    @Test
    void doesNotTurnNullMultisetElementIntoASqlMapKey() {
        var multiset = DataTypes.MULTISET(DataTypes.BIGINT());
        var bag = new GenericMap(Collections.singletonMap(null, 2));
        var failure = assertThrows(IllegalArgumentException.class,
                () -> PaimonRowExtractor.getColumnValue(GenericRow.of(bag), 0, multiset));
        assertEquals("Map keys must not be null", failure.getMessage());
    }
}
