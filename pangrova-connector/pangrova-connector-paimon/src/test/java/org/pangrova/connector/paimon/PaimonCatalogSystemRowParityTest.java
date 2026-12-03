package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonSystemTableView;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.system.SchemasTable;
import org.apache.paimon.table.system.SnapshotsTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** Pin the exact official SDK row layout, including nullable counters and time conventions. */
class PaimonCatalogSystemRowParityTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void directAcceptedObjectRowsMatchEveryPhysicalSdkSystemColumn() throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()))) {
            var data = PaimonAppendManifestClosureTest.table(catalog);
            PaimonAppendManifestClosureTest.append(data, 55L);
            var snapshot = data.snapshotManager().latestSnapshot();
            var row = PaimonCatalogSystemTables.snapshotRow(snapshot);
            var type = PaimonCatalogSystemTables.rowType(PaimonSystemTableView.SNAPSHOTS);
            assertThat(type).isEqualTo(SnapshotsTable.TABLE_TYPE);
            assertThat(row.getFieldCount()).isEqualTo(type.getFieldCount()).isEqualTo(16);
            assertThat(type.getFieldNames()).endsWith("operation", "writer_version");
            verify(new SnapshotsTable(data), row);
            verify(new SchemasTable(data), PaimonCatalogSystemTables.schemaRow(data.schemaManager().schema(data.schema().id())));
        }
    }

    private static void verify(Table system, InternalRow actual) throws Exception {
        var builder = system.newReadBuilder();
        var serializer = new InternalRowSerializer(system.rowType());
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            assertThat(rows.hasNext()).isTrue();
            var original = serializer.toBinaryRow(rows.next()).copy();
            assertThat(serializer.toBinaryRow(actual)).isEqualTo(original);
            assertThat(rows.hasNext()).isFalse();
        }
    }
}
