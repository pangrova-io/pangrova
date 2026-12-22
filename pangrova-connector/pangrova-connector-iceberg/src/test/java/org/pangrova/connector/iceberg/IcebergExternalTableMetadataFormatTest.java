package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Selection;

import java.util.ArrayList;
import java.util.Map;
import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergExternalTableMetadataFormatTest {
    @Test
    void observesOfficialOlderSnapshotSchemaFromExplicitMetadataWithoutOpeningData() throws Exception {
        String externalRoot = "s3://fixture/external";
        String route = Sha256Digests.sha256Hex("fixture-route");
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("external-fixture", Map.of("warehouse", externalRoot));
            catalog.createNamespace(Namespace.of("db"));
            var table = (BaseTable) catalog.createTable(TableIdentifier.of("db", "events"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            append(table, "first");
            long selected = table.currentSnapshot().snapshotId();
            String schemaDigest = Sha256Digests.sha256Hex(SchemaParser.toJson(table.schema()));
            table.updateSchema().addColumn("name", Types.StringType.get()).commit();
            append(table, "second");
            var metadata = table.operations().current();
            String uri = table.location() + "/metadata/observed" + IcebergPublicationMetadata.extension(metadata);
            var out = new InMemoryOutputFile(uri);
            TableMetadataParser.write(metadata, out);
            byte[] bytes = out.toByteArray();
            var revision = new ExactObjectRevision(StorageType.S3, route,
                    java.net.URI.create(uri).getPath().substring(1), "metadata-v7", bytes.length);
            var receipt = new MetadataReceipt(uri, revision, Sha256Digests.sha256Hex(bytes));
            var opened = new ArrayList<String>();
            var format = ServiceLoader.load(ExternalTableMetadataFormat.class).stream()
                    .filter(provider -> provider.type() == IcebergExternalTableMetadataFormat.class)
                    .findFirst().orElseThrow().get();
            var observation = format.observe(new Selection(externalRoot, uri, selected, route, bytes.length),
                    (location, limit) -> {
                        opened.add(location);
                        assertThat(limit).isEqualTo(bytes.length);
                        return new MetadataObject(receipt, bytes);
                    });
            assertThat(opened).containsExactly(uri);
            assertThat(observation.version()).isEqualTo(selected);
            assertThat(observation.tableRoot()).isEqualTo(table.location());
            assertThat(observation.tableIdentity()).contains(metadata.uuid());
            assertThat(observation.schemaSha256()).isEqualTo(schemaDigest);
            assertThat(observation.receipts()).containsExactly(receipt);
        }
    }

    private static void append(BaseTable table, String name) {
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath(table.location() + "/data/" + name + ".parquet")
                .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
    }
}
