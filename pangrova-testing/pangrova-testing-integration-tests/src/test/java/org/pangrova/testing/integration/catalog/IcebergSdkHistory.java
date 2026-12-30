package org.pangrova.testing.integration.catalog;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.iceberg.IcebergReservedWritePlan;
import org.pangrova.connector.iceberg.IcebergRetainedFileScan;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Official Iceberg metadata, manifests and Parquet backed only by original provider versions. */
final class IcebergSdkHistory {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final Duration CALL = Duration.ofSeconds(10);
    private final SourceCatalogDeclaration declaration;
    private final Supplier<ObjectStoreAccessorProvider> providers;
    private final String root;
    private final StorageType storage;
    private final UUID identity = UUID.randomUUID();
    private final TreeMap<String, CatalogObjectMembership.Receipt> files =
            new TreeMap<>(Utf8Order::compareUnsigned);

    IcebergSdkHistory(StorageType storage, String endpoint, Supplier<ObjectStoreAccessorProvider> providers) {
        this.storage = storage;
        this.providers = providers;
        String scheme = storage.name().toLowerCase(Locale.ROOT);
        String warehouse = scheme + "://fixture-bucket/warehouse";
        String prefix = "native.storage." + scheme + ".";
        root = warehouse + "/db/docs";
        declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", "sdk-versions", 1),
                "iceberg", Map.of("warehouse", warehouse, "type", "meta", prefix + "endpoint", endpoint,
                prefix + "region", storage == StorageType.S3 ? "us-west-1" : "cn-hangzhou",
                prefix + "path-style-access", "true", prefix + "tls-enabled", "true"), Set.of("tenant-a"));
    }

    void verifyCustody(Consumer<Boolean> suppressVersion, LongSupplier puts) throws IOException {
        var location = IcebergReservedWritePlan.location(declaration, root);
        var key = "metadata/receipt.avro";
        var bytes = new byte[] {1, 2, 3};
        var digest = Sha256Digests.sha256Hex(bytes);
        var content = "application/octet-stream";
        ExactObjectRevision acknowledged;
        ReservedObjectTransfer.Intent intent;
        try (var owner = providers.get()) {
            var store = owner.accessor(location.profile());
            intent = ReservedObjectTransfer.preflight(store, location, key, bytes.length, digest);
            acknowledged = ReservedObjectTransfer.putOriginal(store, location, key, intent.target(),
                    new ByteArrayInputStream(bytes), content, CALL);
            var replacement = store.put(location, key, new ByteArrayInputStream(new byte[bytes.length]),
                    bytes.length, content);
            assertThat(replacement.immutableVersionId()).isNotBlank().isNotEqualTo(acknowledged.versionId());
            String missing = "metadata/unknown.avro";
            var unknown = ReservedObjectTransfer.preflight(store, location, missing, bytes.length, digest);
            suppressVersion.accept(true);
            try {
                assertThatThrownBy(() -> ReservedObjectTransfer.putOriginal(store, location, missing, unknown.target(),
                        new ByteArrayInputStream(bytes), content, CALL))
                        .isInstanceOf(PangrovaException.class).hasMessageContaining("immutable");
            } finally {
                suppressVersion.accept(false);
            }
        }
        assertThat(puts.getAsLong()).isEqualTo(3);
        try (var owner = providers.get()) {
            var store = owner.accessor(location.profile());
            var verified = ReservedObjectTransfer.verifyOriginal(store, location, key, intent, acknowledged, () -> {});
            assertThat(verified.revision()).isEqualTo(acknowledged);
            assertThat(verified.sha256()).isEqualTo(digest);
            var wrong = new ReservedObjectTransfer.Intent(intent.target(), Sha256Digests.sha256Hex(new byte[3]));
            assertThatThrownBy(() -> ReservedObjectTransfer.verifyOriginal(
                    store, location, key, wrong, acknowledged, () -> {}))
                    .isInstanceOf(IOException.class).hasMessageContaining("differ from the original");
            assertThatThrownBy(() -> ReservedObjectTransfer.verifyOriginal(
                    store, location, "metadata/unknown.avro", intent, acknowledged, () -> {}))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(puts.getAsLong()).isEqualTo(3);
    }

    void verify(int count, boolean overwrite, boolean replaceCurrent) throws IOException {
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("lake", Map.of("warehouse", declaration.properties().get("warehouse")));
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "docs"), SCHEMA, PartitionSpec.unpartitioned(),
                    root, Map.of("format-version", "2", TableProperties.METADATA_COMPRESSION,
                            storage == StorageType.OSS ? "gzip" : "none"));
            var initial = ((HasTableOperations) table).operations().current();
            retain(table, initial.metadataFileLocation());
            var inputs = new ArrayList<DataFile>();
            var ids = new ArrayList<Long>();
            var append = table.newFastAppend();
            for (int index = 0; index < count; index++) {
                long value = index + 7L;
                var file = data(table, value);
                inputs.add(file);
                append.appendFile(file);
                ids.add(value);
            }
            append.commit();
            var first = snapshot(table, -1);
            verifyRows(first, ids);
            if (overwrite) {
                var change = table.newOverwrite();
                inputs.forEach(change::deleteFile);
                change.addFile(data(table, 999L)).commit();
                var next = snapshot(table, first.snapshot());
                assertThat(next.sequence()).isEqualTo(first.sequence() + 1);
                assertThat(next.snapshot()).isNotEqualTo(first.snapshot());
                verifyRows(next, List.of(999L));
            }
            if (replaceCurrent) replaceCurrent();
            verifyRows(first, ids);
            var mismatched = new IcebergCatalogPublication.Retained(first.plan(), first.metadataUri(),
                    first.snapshot(), first.sequence(), "0".repeat(64), first.members());
            assertThatThrownBy(() -> IcebergRetainedFileScan.plan(mismatched, declaration, providers))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("membership");
        }
    }

    private DataFile data(Table table, long id) throws IOException {
        String path = root + "/data/attempt-" + id + ".parquet";
        DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(path))
                .schema(SCHEMA).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(SCHEMA);
            row.setField("id", id);
            writer.write(row);
        }
        retain(table, path);
        return writer.toDataFile();
    }

    private IcebergCatalogPublication.Retained snapshot(Table table, long parent) throws IOException {
        var metadata = ((HasTableOperations) table).operations().current();
        var snapshot = metadata.currentSnapshot();
        for (var manifest : snapshot.allManifests(table.io())) retain(table, manifest.path());
        retain(table, snapshot.manifestListLocation());
        retain(table, metadata.metadataFileLocation());
        var location = IcebergReservedWritePlan.location(declaration, root);
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), root);
        var membership = CatalogObjectMembership.retained(scope, files.values().iterator());
        var plan = new CatalogWriteObjectReservation.Plan(UUID.randomUUID().toString(),
                files.get(metadata.metadataFileLocation()).sha256(), declaration.deployment(), "tenant-a", "db",
                "docs", identity, UUID.fromString(metadata.uuid()), parent, storage, scope);
        return new IcebergCatalogPublication.Retained(plan, metadata.metadataFileLocation(),
                snapshot.snapshotId(), snapshot.sequenceNumber(), membership.digest(scope), files);
    }

    private void retain(Table table, String uri) throws IOException {
        assertThat(uri).startsWith(root + "/");
        if (files.containsKey(uri)) return;
        var location = IcebergReservedWritePlan.location(declaration, root);
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), root);
        String relative = uri.substring(root.length() + 1);
        try (var source = table.io().newInputFile(uri).newStream(); var owner = providers.get()) {
            byte[] bytes = source.readNBytes(1024 * 1024 + 1);
            assertThat(bytes.length).isBetween(1, 1024 * 1024);
            var store = owner.accessor(location.profile());
            var intent = ReservedObjectTransfer.preflight(store, location, relative, bytes.length,
                    Sha256Digests.sha256Hex(bytes));
            var original = ReservedObjectTransfer.putOriginal(store, location, relative, intent.target(),
                    new ByteArrayInputStream(bytes), "application/octet-stream", CALL);
            var verified = ReservedObjectTransfer.verifyOriginal(store, location, relative, intent, original, () -> {});
            var receipt = new CatalogObjectMembership.ExactReceipt(uri, verified.revision(), verified.sha256());
            assertThat(files.put(uri, receipt.toMembershipReceipt(scope))).isNull();
        }
    }

    private void replaceCurrent() throws IOException {
        var location = IcebergReservedWritePlan.location(declaration, root);
        try (var owner = providers.get()) {
            var store = owner.accessor(location.profile());
            for (var entry : files.values()) {
                String relative = entry.uri().substring(root.length() + 1);
                var bytes = new byte[Math.toIntExact(entry.bytes())];
                var replacement = store.put(location, relative, new ByteArrayInputStream(bytes), bytes.length,
                        "application/octet-stream");
                assertThat(replacement.immutableVersionId()).isNotBlank().isNotEqualTo(entry.version());
            }
        }
    }

    private void verifyRows(IcebergCatalogPublication.Retained retained, List<Long> expected) throws IOException {
        var location = IcebergReservedWritePlan.location(declaration, root);
        var splits = IcebergRetainedFileScan.plan(retained, declaration, providers);
        assertThat(splits).hasSize(expected.size());
        var actual = new ArrayList<Long>();
        try (var owner = providers.get()) {
            var store = owner.accessor(location.profile());
            for (var split : splits) {
                String path = split.getOpaqueLocation();
                var member = retained.members().get(path);
                var version = ExactSourceReadContract.require(split);
                assertThat(version.versionId()).isEqualTo(member.version());
                try (var stream = store.openRevisionRange(location, version, 0, version.sizeBytes())) {
                    byte[] bytes = stream.readAllBytes();
                    assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(member.sha256());
                    try (var rows = Parquet.read(new InMemoryInputFile(path, bytes)).project(SCHEMA)
                            .createReaderFunc(schema -> GenericParquetReaders.buildReader(SCHEMA, schema))
                            .<Record>build()) {
                        for (var row : rows) actual.add((Long) row.getField("id"));
                    }
                }
            }
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
    }
}
