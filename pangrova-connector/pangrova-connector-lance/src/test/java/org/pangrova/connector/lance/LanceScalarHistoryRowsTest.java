package org.pangrova.connector.lance;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.junit.jupiter.api.Test;

import javax.sql.rowset.CachedRowSet;
import javax.sql.rowset.RowSetMetaDataImpl;
import javax.sql.rowset.RowSetProvider;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.sql.SQLException;
import java.sql.Types;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceScalarHistoryRowsTest {
    @Test
    void checksOriginalCreateAppendOverwriteAndHistoricalReopenAcrossSingleRowBatches() throws IOException {
        try (var allocator = new RootAllocator(8L << 20)) {
            byte[] first = arrowRows(allocator, 11L, 12L);
            byte[] appended = arrowRows(allocator, 11L, 12L, 13L);
            byte[] overwritten = arrowRows(allocator, 99L);

            requireArrow(allocator, first, 11L, 12L);
            requireArrow(allocator, appended, 11L, 12L, 13L);
            requireArrow(allocator, overwritten, 99L);
            requireArrow(allocator, first, 11L, 12L);
            requireArrow(allocator, arrowRows(allocator));
        }
    }

    @Test
    void matchingNumericValuesCannotExcuseNarrowerOrAdditionalArrowFields() throws IOException {
        try (var allocator = new RootAllocator(8L << 20)) {
            byte[] narrower = narrowArrowRows(allocator);
            byte[] extra = extraArrowField(allocator);

            assertThatThrownBy(() -> requireArrow(allocator, narrower, 11L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("signed int64 id projection");
            assertThatThrownBy(() -> requireArrow(allocator, extra, 11L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("signed int64 id projection");
        }
    }

    @Test
    void rejectsWrongOrderMultiplicityNullAndRowCountAcrossArrowBatches() throws IOException {
        try (var allocator = new RootAllocator(8L << 20)) {
            byte[] outOfOrder = arrowRows(allocator, 12L, 11L, 13L);
            byte[] duplicate = arrowRows(allocator, 11L, 11L, 13L);
            byte[] missing = arrowRows(allocator, 11L, 12L);
            byte[] extra = arrowRows(allocator, 11L, 12L, 13L, 14L);
            byte[] nullId = arrowRows(allocator, new Long[]{null});

            assertThatThrownBy(() -> requireArrow(allocator, outOfOrder, 11L, 12L, 13L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("Unexpected id");
            assertThatThrownBy(() -> requireArrow(allocator, duplicate, 11L, 12L, 13L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("Unexpected id");
            assertThatThrownBy(() -> requireArrow(allocator, missing, 11L, 12L, 13L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("Expected 3 rows but read 2");
            assertThatThrownBy(() -> requireArrow(allocator, extra, 11L, 12L, 13L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("Unexpected id");
            assertThatThrownBy(() -> requireArrow(allocator, nullId, 0L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("Unexpected null id");
        }
    }

    @Test
    void realJdbcRowsPreserveTheOriginalTypesAndDoNotTreatNullAsZero() throws SQLException {
        try (var first = jdbcRows(Types.BIGINT, 11L, 12L);
                var appended = jdbcRows(Types.BIGINT, 11L, 12L, 13L);
                var overwritten = jdbcRows(Types.BIGINT, 99L);
                var integers = jdbcRows(Types.INTEGER, 17L, 31L, 89L, 131L);
                var wrongWidth = jdbcRows(Types.INTEGER, 11L);
                var wrongIntWidth = jdbcRows(Types.BIGINT, 17L);
                var nullId = jdbcRows(Types.BIGINT, new Long[]{null})) {
            LanceScalarHistoryRows.requireJdbc(first, 11L, 12L);
            LanceScalarHistoryRows.requireJdbc(appended, 11L, 12L, 13L);
            LanceScalarHistoryRows.requireJdbc(overwritten, 99L);
            first.beforeFirst();
            LanceScalarHistoryRows.requireJdbc(first, 11L, 12L);
            LanceScalarHistoryRows.requireJdbcInt(integers, 17L, 31L, 89L, 131L);

            assertThatThrownBy(() -> LanceScalarHistoryRows.requireJdbc(wrongWidth, 11L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("JDBC type");
            assertThatThrownBy(() -> LanceScalarHistoryRows.requireJdbcInt(wrongIntWidth, 17L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("JDBC type");
            assertThatThrownBy(() -> LanceScalarHistoryRows.requireJdbc(nullId, 0L))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("Unexpected null id");
        }
    }

    private static void requireArrow(BufferAllocator allocator, byte[] stream, long... expected) throws IOException {
        LanceScalarHistoryRows.requireArrow(new ByteArrayInputStream(stream), allocator, expected);
    }

    private static byte[] arrowRows(BufferAllocator allocator, Long... values) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.of(new BigIntVector("id", allocator));
                var writer = new ArrowStreamWriter(root, null, bytes)) {
            var ids = (BigIntVector) root.getVector(0);
            writer.start();
            for (Long value : values) {
                root.allocateNew();
                if (value == null) ids.setNull(0);
                else ids.setSafe(0, value);
                root.setRowCount(1);
                writer.writeBatch();
            }
            writer.end();
        }
        return bytes.toByteArray();
    }

    private static byte[] narrowArrowRows(BufferAllocator allocator) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.of(new IntVector("id", allocator));
                var writer = new ArrowStreamWriter(root, null, bytes)) {
            root.allocateNew();
            ((IntVector) root.getVector(0)).setSafe(0, 11);
            root.setRowCount(1);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        return bytes.toByteArray();
    }

    private static byte[] extraArrowField(BufferAllocator allocator) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.of(new BigIntVector("id", allocator), new BigIntVector("extra", allocator));
                var writer = new ArrowStreamWriter(root, null, bytes)) {
            root.allocateNew();
            ((BigIntVector) root.getVector(0)).setSafe(0, 11);
            ((BigIntVector) root.getVector(1)).setSafe(0, 99);
            root.setRowCount(1);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        return bytes.toByteArray();
    }

    private static CachedRowSet jdbcRows(int columnType, Long... values) throws SQLException {
        var rows = RowSetProvider.newFactory().createCachedRowSet();
        var metadata = new RowSetMetaDataImpl();
        metadata.setColumnCount(1);
        metadata.setColumnName(1, "id");
        metadata.setColumnLabel(1, "id");
        metadata.setColumnType(1, columnType);
        rows.setMetaData(metadata);
        for (int index = values.length - 1; index >= 0; index--) {
            rows.moveToInsertRow();
            if (values[index] == null) rows.updateNull(1);
            else if (columnType == Types.INTEGER) rows.updateInt(1, Math.toIntExact(values[index]));
            else rows.updateLong(1, values[index]);
            rows.insertRow();
            rows.moveToCurrentRow();
        }
        rows.beforeFirst();
        return rows;
    }
}
