package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;

import java.net.URI;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergManagedDeclarationTest {
    private static final SchemaTableName TABLE = new SchemaTableName("sales", "orders");
    private static final Map<Integer, String> FIELDS = Map.of(1, "id");
    private final ManagedIcebergDeclaration decoder = ServiceLoader.load(ManagedIcebergDeclaration.class)
            .findFirst().orElseThrow();

    @Test
    void readsOnlyTheExactHeaderAfterCatalogAndManifestFilesAreGone() throws Exception {
        var original = original();
        var selected = decoder.bind(TABLE, original.uuid(), original.root(), original.snapshot(), FIELDS,
                original.metadata());
        assertThat(selected.snapshotId()).hasValue(original.snapshot());
        assertThat(selected.declaration().requireExactDeclaration().table()).isEqualTo(TABLE);
        assertThat(selected.handle()).isNotInstanceOf(IcebergTableHandle.class);
        assertThat(selected.handle().declaredMetadataLocation()).contains(original.metadata().receipt().uri());
        assertThat(selected.physicalOwner()).isPresent();
        var schema = selected.schemaIdentity().orElseThrow();
        assertThat(schema.tableIdentity().formatTableUuid()).isEqualTo(original.uuid().toString());
        assertThat(schema.fields().get(0).fieldId()).hasValue(1);
        var copy = object(original.metadata().receipt().uri(), "version-2", original.metadata().bytes());
        assertThat(decoder.bind(TABLE, original.uuid(), original.root(), original.snapshot(), FIELDS, copy)
                .sourceIdentity()).isNotEqualTo(selected.sourceIdentity());
    }

    @Test
    void rejectsOtherUuidRootSnapshotOrColumnRoster() throws Exception {
        var original = original();
        var root = original.root();
        long id = original.snapshot();
        var uuid = original.uuid();
        var bytes = original.metadata();
        assertThatThrownBy(() -> decoder.bind(TABLE, UUID.randomUUID(), root, id, FIELDS, bytes))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> decoder.bind(TABLE, uuid, root + "2", id, FIELDS, bytes))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> decoder.bind(TABLE, uuid, root, id + 1, FIELDS, bytes))
                .isInstanceOf(IllegalArgumentException.class);
        for (var fields : java.util.List.of(Map.of(2, "id"), Map.of(1, "ID"), Map.of(1, "id", 2, "extra"))) {
            assertThatThrownBy(() -> decoder.bind(TABLE, uuid, root, id, fields, bytes))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var changed = bytes.bytes();
        changed[0]++;
        assertThatThrownBy(() -> new MetadataObject(bytes.receipt(), changed))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private record Original(UUID uuid, String root, long snapshot, MetadataObject metadata) {}

    private static Original original() throws Exception {
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("lake", Map.of("warehouse", "s3://bucket/lake"));
            var key = TableIdentifier.of("sales", "orders");
            catalog.createNamespace(Namespace.of("sales"));
            var table = (BaseTable) catalog.createTable(key,
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            table.newFastAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/part.parquet")
                    .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
            var current = table.operations().current();
            var uri = current.metadataFileLocation();
            try (var input = table.io().newInputFile(uri).newStream()) {
                return new Original(UUID.fromString(current.uuid()), current.location(),
                        current.currentSnapshot().snapshotId(), object(uri, "version-1", input.readAllBytes()));
            }
        }
    }

    private static MetadataObject object(String uri, String version, byte[] bytes) {
        var revision = new ExactObjectRevision(StorageType.S3, Sha256Digests.sha256Hex("scope"),
                URI.create(uri).getPath().substring(1), version, bytes.length);
        return new MetadataObject(new MetadataReceipt(uri, revision, Sha256Digests.sha256Hex(bytes)), bytes);
    }
}
