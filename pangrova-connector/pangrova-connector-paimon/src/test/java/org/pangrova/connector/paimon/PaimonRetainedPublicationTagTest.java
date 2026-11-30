package org.pangrova.connector.paimon;

import java.nio.file.Path;
import java.util.Map;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK tag/expiry on local disk. This is not a qualified S3/OSS provider or catalog route. */
class PaimonRetainedPublicationTagTest {
    @TempDir Path warehouse;

    @Test
    void originalPublicationRemainsReadableAfterNumberedSnapshotExpiryAndRejectsReplacement() throws Exception {
        verify(warehouse);
    }

    static void verify(Path warehouse) throws Exception {
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            var id = Identifier.create("db", "docs");
            var schema = Schema.newBuilder().column("id", DataTypes.BIGINT()).option("bucket", "-1")
                    .option("file.format", "parquet").build();
            catalog.createTable(id, schema, false);
            var table = (FileStoreTable) catalog.getTable(id);
            append(table, 1);
            append(table, 2);
            Snapshot selected = table.snapshotManager().latestSnapshot();
            String physical = table.uuid();
            String location = table.location().toString();
            String definition = PaimonTableIdentity.schemaFingerprint(table.schema());
            String fingerprint = "a".repeat(64);
            String tag = PaimonRetainedPublicationTag.ensurePhysical(table, physical, location, definition,
                    selected, fingerprint);
            assertThat(PaimonRetainedPublicationTag.ensurePhysical(table, physical, location, definition,
                    selected, fingerprint)).isEqualTo(tag);
            append(table, 3);
            append(table, 4);
            var metadata = new PaimonMetadata(catalog, "fixture", new PaimonSplitRegistry());
            var handle = metadata.getTableHandle(null,
                    new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "docs"));
            assertThatThrownBy(() -> metadata.createTag(null, handle, tag)).hasMessageContaining("reserved");
            assertThatThrownBy(() -> metadata.dropTag(null, handle, tag)).hasMessageContaining("reserved");
            for (String procedure : java.util.List.of("create_tag", "delete_tag", "rollback_to")) {
                assertThatThrownBy(() -> metadata.executeProcedure(null, procedure,
                        Map.of("arg0", "db.docs", "arg1", tag))).hasMessageContaining("reserved");
            }
            metadata.executeProcedure(null, "expire_snapshots", Map.of("arg0", "db.docs", "retain_max", "1"));
            assertThat(table.snapshotManager().snapshotExists(selected.id())).isFalse();
            assertThat(PaimonRetainedPublicationTag.ensurePhysical(table, physical, location, definition,
                    selected, fingerprint)).isEqualTo(tag);
            var reader = table.copy(Map.of("scan.tag-name", tag)).newReadBuilder();
            var values = new java.util.ArrayList<Long>();
            try (var rows = reader.newRead().createReader(reader.newScan().plan()).toCloseableIterator()) {
                while (rows.hasNext()) values.add(rows.next().getLong(0));
            }
            assertThat(values).containsExactlyInAnyOrder(1L, 2L);
            assertThat(table.tagManager().getOrThrow(tag).getTagTimeRetained()).isNull();
            assertThatThrownBy(() -> PaimonRetainedPublicationTag.ensurePhysical(table, physical, location,
                    definition, table.snapshotManager().latestSnapshot(), fingerprint))
                    .hasMessageContaining("differs from the exact snapshot");

            catalog.dropTable(id, false);
            catalog.createTable(id, schema, false);
            var replacement = (FileStoreTable) catalog.getTable(id);
            append(replacement, 99);
            assertThatThrownBy(() -> PaimonRetainedPublicationTag.ensurePhysical(replacement, physical,
                    location, definition, selected, fingerprint)).isInstanceOf(RuntimeException.class);
            assertThat(replacement.tagManager().allTagNames()).isEmpty();
        }
    }

    private static void append(FileStoreTable table, long value) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(value));
            commit.commit(writer.prepareCommit());
        }
    }
}
