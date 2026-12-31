package org.pangrova.connector.lance;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

/** Checks an already-returned BIGINT projection. This class cannot open a catalog, provider or query. */
public final class LanceScalarHistoryRows {
    private LanceScalarHistoryRows() {}

    public static void requireJdbc(ResultSet result, long... expected) throws SQLException {
        requireJdbc(result, Types.BIGINT, expected);
    }

    public static void requireJdbcInt(ResultSet result, long... expected) throws SQLException {
        requireJdbc(result, Types.INTEGER, expected);
    }

    private static void requireJdbc(ResultSet result, int columnType, long[] expected) throws SQLException {
        var schema = result.getMetaData();
        if (schema.getColumnCount() != 1 || !"id".equalsIgnoreCase(schema.getColumnLabel(1))
                || schema.getColumnType(1) != columnType) {
            throw new AssertionError("Expected only the signed id projection of JDBC type " + columnType);
        }
        int seen = 0;
        while (result.next()) {
            long value = result.getLong(1);
            if (result.wasNull()) throw new AssertionError("Unexpected null id at row " + seen);
            requireValue(seen++, value, expected);
        }
        requireCount(seen, expected.length);
    }

    public static void requireArrow(InputStream stream, BufferAllocator allocator, long... expected) throws IOException {
        try (var reader = new ArrowStreamReader(stream, allocator)) {
            var root = reader.getVectorSchemaRoot();
            if (root.getFieldVectors().size() != 1 || !(root.getVector(0) instanceof BigIntVector ids)
                    || !"id".equals(ids.getName())) {
                throw new AssertionError("Expected only the signed int64 id projection");
            }
            int seen = 0;
            while (reader.loadNextBatch()) {
                for (int row = 0; row < root.getRowCount(); row++) {
                    if (ids.isNull(row)) throw new AssertionError("Unexpected null id at row " + seen);
                    requireValue(seen++, ids.get(row), expected);
                }
            }
            requireCount(seen, expected.length);
        }
    }

    private static void requireValue(int index, long value, long[] expected) {
        if (index >= expected.length || value != expected[index]) {
            throw new AssertionError("Unexpected id " + value + " at row " + index);
        }
    }

    private static void requireCount(int seen, int expected) {
        if (seen != expected) throw new AssertionError("Expected " + expected + " rows but read " + seen);
    }

    /** Consume the three real Arrow streams emitted by ordinary_scalar_history.py in a separate process. */
    public static void main(String[] args) throws IOException {
        if (args.length != 1) throw new IllegalArgumentException("Expected the SDK readback directory");
        var root = Path.of(args[0]);
        try (var allocator = new RootAllocator(8L << 20)) {
            for (int version : new int[]{1, 2, 3, 1}) {
                long[] expected = switch (version) {
                    case 1 -> new long[]{11, 12};
                    case 2 -> new long[]{11, 12, 13};
                    case 3 -> new long[]{99};
                    default -> throw new AssertionError(version);
                };
                try (var in = Files.newInputStream(root.resolve("v" + version + ".arrow"))) {
                    requireArrow(in, allocator, expected);
                }
            }
        }
    }
}
