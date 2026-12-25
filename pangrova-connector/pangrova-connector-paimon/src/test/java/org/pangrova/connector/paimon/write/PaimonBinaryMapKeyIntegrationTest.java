package org.pangrova.connector.paimon.write;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.types.value.TypedRow;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Binary MAP key identity is the exact bytes, not the identity of a Java array. */
class PaimonBinaryMapKeyIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "metrics");

    @TempDir java.nio.file.Path directory;

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void rejectsContentEqualBinaryKeysBeforePreparingNativeWrite(boolean fixed, boolean slicedBuffer) throws Exception {
        try (var catalog = openCatalog()) {
            var table = create(catalog, fixed);
            Map<Object, Object> values = new LinkedHashMap<>();
            values.put(new byte[]{0, 1, -1}, "first");
            ByteBuffer sliced = ByteBuffer.wrap(new byte[]{99, 0, 1, -1, 98}, 1, 3);
            values.put(slicedBuffer ? sliced : new byte[]{0, 1, -1}, "second");
            assertThat(values).hasSize(2);

            assertThatThrownBy(() -> write(table, values))
                    .isInstanceOf(ConnectorException.class)
                    .hasMessageContaining("Distinct source MAP keys become equal in column payload");
            assertThat(sliced.position()).isEqualTo(1);
            assertThat(sliced.limit()).isEqualTo(4);
        }
        try (var reopened = openCatalog()) {
            assertThat(reload(reopened).latestSnapshot()).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesDistinctExactBinaryKeysAndNullableValuesInRealParquet(boolean fixed) throws Exception {
        Map<String, String> expected = new LinkedHashMap<>();
        try (var catalog = openCatalog()) {
            var table = create(catalog, fixed);
            Map<Object, Object> values = new LinkedHashMap<>();
            values.put(new byte[]{0, 1, -1}, "first");
            expected.put("0001ff", "first");
            values.put(ByteBuffer.wrap(new byte[]{99, 0, 1, -2, 98}, 1, 3), null);
            expected.put("0001fe", null);
            if (!fixed) {
                values.put(new byte[]{0, 1}, "short");
                expected.put("0001", "short");
                values.put(new byte[0], "empty");
                expected.put("", "empty");
            }
            write(table, values);
        }
        try (var reopened = openCatalog()) {
            var table = reload(reopened);
            assertThat(table.latestSnapshot()).isPresent();
            var builder = table.newReadBuilder();
            try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                assertThat(rows.hasNext()).isTrue();
                var map = rows.next().getMap(1);
                assertThat(map.size()).isEqualTo(expected.size());
                Map<String, String> observed = new LinkedHashMap<>();
                for (int i = 0; i < map.size(); i++) {
                    var key = HexFormat.of().formatHex(map.keyArray().getBinary(i));
                    assertThat(observed).doesNotContainKey(key);
                    observed.put(key, map.valueArray().isNullAt(i) ? null : map.valueArray().getString(i).toString());
                }
                assertThat(observed).containsExactlyInAnyOrderEntriesOf(expected);
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    private FileSystemCatalog openCatalog() {
        return new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()));
    }

    private static FileStoreTable create(FileSystemCatalog catalog, boolean fixed) throws Exception {
        catalog.createDatabase("db", false);
        var keyType = fixed ? DataTypes.BINARY(3).notNull() : DataTypes.BYTES().notNull();
        catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .column("payload", DataTypes.MAP(keyType, DataTypes.STRING()))
                .option("bucket", "-1").option("file.format", "parquet").build(), false);
        return reload(catalog);
    }

    private static void write(FileStoreTable table, Map<Object, Object> values) throws Exception {
        var input = TypedRow.builder().putLong("id", 1L).putRaw("payload", values).build();
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(new PaimonRowConverter(table.rowType()).convert(input));
            commit.commit(writer.prepareCommit());
        }
    }

    private static FileStoreTable reload(FileSystemCatalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}
