package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Selection;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonExternalTableMetadataFormatTest {
    @TempDir Path directory;

    @Test
    void observesActualSdkSnapshotAndSchemaWithoutOpeningItsManifestOrDataObjects() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        var id = Identifier.create("db", "events");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("file.format", "parquet").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            var builder = table.newBatchWriteBuilder();
            try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                    var writer = builder.newWrite(); var commit = builder.newCommit()) {
                writer.withIOManager(io);
                writer.write(GenericRow.of(1));
                commit.commit(writer.prepareCommit());
            }
            table = (FileStoreTable) catalog.getTable(id);
            var snapshot = table.latestSnapshot().orElseThrow();
            var localSnapshot = table.snapshotManager().snapshotPath(snapshot.id());
            var localSchema = new FileSystemSchemaManager(table.fileIO(), table.snapshotManager().tablePath(), "main")
                    .toSchemaPath(snapshot.schemaId());
            byte[] snapshotBytes;
            byte[] schemaBytes;
            try (var input = table.fileIO().newInputStream(localSnapshot)) {
                snapshotBytes = input.readAllBytes();
            }
            try (var input = table.fileIO().newInputStream(localSchema)) {
                schemaBytes = input.readAllBytes();
            }

            String externalRoot = "oss://fixture/external";
            String tableRoot = externalRoot + "/events";
            String scope = Sha256Digests.sha256Hex("fixture-route");
            String snapshotUri = tableRoot + "/snapshot/" + localSnapshot.getName();
            String schemaUri = tableRoot + "/schema/" + localSchema.getName();
            var snapshotObject = object(snapshotUri, scope, "sdk-snapshot-v1", snapshotBytes);
            var schemaObject = object(schemaUri, scope, "sdk-schema-v1", schemaBytes);
            var objects = Map.of(snapshotUri, snapshotObject, schemaUri, schemaObject);
            var opened = new ArrayList<String>();
            var format = ServiceLoader.load(ExternalTableMetadataFormat.class).stream()
                    .filter(provider -> provider.type() == PaimonExternalTableMetadataFormat.class)
                    .findFirst().orElseThrow().get();
            var observation = format.observe(new Selection(externalRoot, snapshotUri, snapshot.id(), scope,
                            (long) snapshotBytes.length + schemaBytes.length),
                    (location, limit) -> {
                        opened.add(location);
                        var object = objects.get(location);
                        assertThat(object).isNotNull();
                        assertThat(object.receipt().revision().sizeBytes()).isLessThanOrEqualTo(limit);
                        return object;
                    });
            assertThat(opened).containsExactly(snapshotUri, schemaUri);
            assertThat(observation.tableRoot()).isEqualTo(tableRoot);
            assertThat(observation.tableIdentity()).isEmpty();
            assertThat(observation.versionIdentity()).isEqualTo(snapshot.uuid());
            assertThat(observation.schemaSha256()).isEqualTo(PaimonTableIdentity.schemaFingerprint(table.schema()));
            assertThat(observation.receipts()).isEqualTo(List.of(snapshotObject.receipt(), schemaObject.receipt()));
        }
    }

    private static MetadataObject object(String uri, String scope, String version, byte[] bytes) {
        var revision = new ExactObjectRevision(StorageType.OSS, scope,
                java.net.URI.create(uri).getPath().substring(1), version, bytes.length);
        return new MetadataObject(new MetadataReceipt(uri, revision, Sha256Digests.sha256Hex(bytes)), bytes);
    }
}
