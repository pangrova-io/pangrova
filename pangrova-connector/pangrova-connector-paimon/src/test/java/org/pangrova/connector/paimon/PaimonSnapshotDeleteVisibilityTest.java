package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Paimon only writes delete files for primary-key tables, so only append-only snapshots are provable. */
class PaimonSnapshotDeleteVisibilityTest {

    @TempDir
    Path warehouse;

    @Test
    void appendOnlySnapshotReportsNoDeletions() throws Exception {
        FileStoreTable table = createTable("append_only", false);
        var metadata = new PaimonSnapshotAwareMetadata(table);
        writeOneRow(table);
        assertThat(metadata.snapshotAppliesDeletes(metadata.currentSnapshotId().orElseThrow())).isFalse();
    }

    @Test
    void primaryKeySnapshotReportsDeletions() throws Exception {
        FileStoreTable table = createTable("keyed", true);
        var metadata = new PaimonSnapshotAwareMetadata(table);
        writeOneRow(table);
        assertThat(metadata.snapshotAppliesDeletes(metadata.currentSnapshotId().orElseThrow())).isTrue();
    }

    @Test
    void unknownSnapshotFailsClosed() throws Exception {
        FileStoreTable table = createTable("expired", false);
        var metadata = new PaimonSnapshotAwareMetadata(table);
        assertThatThrownBy(() -> metadata.snapshotAppliesDeletes("424242"))
                .isInstanceOf(org.pangrova.connector.api.exception.SnapshotExpiredException.class);
    }

    private FileStoreTable createTable(String name, boolean primaryKey) throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase("db", true);
        Schema.Builder builder = Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .column("value", DataTypes.STRING())
                .option("bucket", "1")
                .option("bucket-key", "id");
        if (primaryKey) {
            builder = builder.primaryKey("id");
        }
        catalog.createTable(Identifier.create("db", name), builder.build(), true);
        return (FileStoreTable) catalog.getTable(Identifier.create("db", name));
    }

    private static void writeOneRow(FileStoreTable table) throws Exception {
        var writeBuilder = table.newBatchWriteBuilder();
        try (var writer = writeBuilder.newWrite()) {
            writer.write(GenericRow.of(1L, BinaryString.fromString("a")));
            var messages = writer.prepareCommit();
            writeBuilder.newCommit().commit(messages);
        }
    }
}
