package org.pangrova.connector.paimon.read;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.paimon.handle.PaimonColumnHandle;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaimonPageSourceCursorTest {
    @Test
    void partialLastPageObservesEofOnceAcrossPageFormats() {
        var reader = new Rows(7L);
        var source = source(reader, 2);
        try {
            assertEquals(7L, source.getNextPage().rows().get(0).getLong("id"));
            assertNull(source.getNextNativePage());
            assertNull(source.getNextPage());
            assertEquals(2, reader.batches);
            assertTrue(source.isFinished());
            assertEquals(1, reader.releases);
        } finally {
            source.close();
        }
    }

    @Test
    void failedDecodeCannotSkipConsumedRowsAndResumeOnTheNextPage() {
        for (boolean nativePage : List.of(false, true)) {
            var reader = new Rows(1L, "not a BIGINT", 3L);
            var source = source(reader, 2);
            try {
                assertThrows(ClassCastException.class, () -> {
                    if (nativePage) source.getNextNativePage();
                    else source.getNextPage();
                });
                assertNull(source.getNextPage());
                assertNull(source.getNextNativePage());
                assertEquals(2, reader.itemsRead);
                assertTrue(source.isFinished());
            } finally {
                source.close();
            }
            assertEquals(1, reader.releases);
        }
    }

    private static PaimonPageSource source(Rows rows, int size) {
        var type = new RowType(List.of(new DataField(1, "id", DataTypes.BIGINT())));
        return new PaimonPageSource(rows, List.of(new PaimonColumnHandle(1, "id", PangrovaType.BIGINT)),
                type, size, rows);
    }

    private static final class Rows implements RecordReader<InternalRow> {
        final Object[] values;
        int batches;
        int releases;
        int itemsRead;

        Rows(Object... values) { this.values = values; }

        @Override
        public RecordIterator<InternalRow> readBatch() {
            if (++batches > 1) return null;
            return new RecordIterator<>() {
                @Override public InternalRow next() {
                    return itemsRead == values.length ? null : GenericRow.of(values[itemsRead++]);
                }
                @Override public void releaseBatch() { releases++; }
            };
        }

        @Override public void close() {}
    }
}
