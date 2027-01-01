package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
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
    void generatedSnapshotUsesProducerIdentityButRejectsASubstitutedMetadataReceipt() throws Exception {
        var data = original();
        var source = decoder.bind(TABLE, data.uuid(), data.root(), data.snapshot(), FIELDS, data.metadata());
        var original = IcebergOriginalMetadata.read(data.uuid(), data.root(), data.metadata());
        var producer = IcebergReadBinder.identity(original, original.currentSnapshot());
        assertThat(source.generatedSourceIdentity()).isEqualTo(producer).isNotEqualTo(source.sourceIdentity());
        var nextVersion = object(data.root(), data.metadata().receipt().uri(), "version-2", data.metadata().bytes());
        var next = decoder.bind(TABLE, data.uuid(), data.root(), data.snapshot(), FIELDS, nextVersion);
        assertThat(next.sourceIdentity()).isNotEqualTo(source.sourceIdentity());
        assertThat(next.generatedSourceIdentity()).isEqualTo(producer);
        assertThatThrownBy(() -> source.withHandle(next.handle()).generatedSourceIdentity())
                .isInstanceOf(IllegalStateException.class);
        var other = original();
        var replacement = decoder.bind(TABLE, other.uuid(), other.root(), other.snapshot(), FIELDS, other.metadata());
        assertThatThrownBy(() -> source.withHandle(replacement.handle()).generatedSourceIdentity())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void exactSnapshotFieldsRejectsEmptySiblingAndForeignTable() throws Exception {
        var data = original(new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "payload", Types.StringType.get())));
        assertThat(decoder.exactSnapshotFields(data.uuid(), data.root(), data.snapshot(), data.metadata()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(1, "id", 2, "payload"));
        assertThatThrownBy(() -> decoder.exactSnapshotFields(data.uuid(), data.root(), data.snapshot(), data.initial()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> decoder.exactSnapshotFields(data.uuid(), data.root(), data.snapshot()+1, data.metadata()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> decoder.exactSnapshotFields(UUID.randomUUID(), data.root(), data.snapshot(), data.metadata()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void retainedCompactionParentRequiresTheExactWriteMarkersAndVersion() throws Exception {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("lake", Map.of("warehouse", "s3://bucket/lake"));
            catalog.createNamespace(Namespace.of("sales"));
            var table = (BaseTable) catalog.createTable(TableIdentifier.of("sales", "orders"), schema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            String fingerprint = "42".repeat(32);
            table.newFastAppend().set(IcebergDistributedCommitMarker.EXECUTION_ID, "original")
                    .set(IcebergDistributedCommitMarker.FINGERPRINT, fingerprint)
                    .set(IcebergDistributedCommitMarker.TENANT_ID, "tenant")
                    .set(IcebergDistributedCommitMarker.BASE_SNAPSHOT_ID, "-1")
                    .appendFile(DataFiles.builder(table.spec()).withPath(table.location() + "/data/part.parquet")
                            .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
            var current = table.operations().current();
            var metadata = read(table, current.metadataFileLocation());
            var uuid = UUID.fromString(current.uuid());
            long id = current.currentSnapshot().snapshotId();
            String version = IcebergReadBinder.currentVersion(current).token();
            assertThat(decoder.retainedWrite(uuid, table.location(), id, FIELDS, metadata, "tenant", version))
                    .isEqualTo(new ManagedIcebergDeclaration.RetainedWrite("original", fingerprint, -1, 1));
            assertThatThrownBy(() -> decoder.retainedWrite(uuid, table.location(), id, FIELDS,
                    metadata, "other", version)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> decoder.retainedWrite(uuid, table.location(), id, FIELDS,
                    metadata, "tenant", "stale")).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void managedSnapshotEstimatesComeFromTheSelectedNativeMetadataGeneration() throws Exception {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("lake", Map.of("warehouse", "s3://bucket/lake"));
            catalog.createNamespace(Namespace.of("sales"));
            var table = (BaseTable) catalog.createTable(TableIdentifier.of("sales", "orders"), schema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var first = appendStatisticsFile(table, "first", -7, 9_007_199_254_740_993L);
            var earlier = table.operations().current();
            var firstBytes = read(table, earlier.metadataFileLocation());
            var firstId = earlier.currentSnapshot().snapshotId();
            var second = appendStatisticsFile(table, "second", 11, 12, 13);
            var latest = table.operations().current();
            var uuid = UUID.fromString(latest.uuid());
            var latestBytes = read(table, latest.metadataFileLocation());
            var latestId = latest.currentSnapshot().snapshotId();
            assertThat(decoder.ancestorSequence(uuid, latest.location(), latestId, firstId, latestBytes))
                    .isEqualTo(earlier.currentSnapshot().sequenceNumber());
            assertThatThrownBy(() -> decoder.ancestorSequence(uuid, latest.location(), firstId, latestId, firstBytes))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> decoder.ancestorSequence(UUID.randomUUID(), latest.location(), latestId,
                    firstId, latestBytes)).isInstanceOf(IllegalArgumentException.class);
            var firstSelected = decoder.bind(TABLE, uuid, earlier.location(), firstId, FIELDS, firstBytes);
            var latestSelected = decoder.bind(TABLE, uuid, latest.location(), latestId, FIELDS, latestBytes);

            assertThat(readStatisticsRows(table, firstId))
                    .containsExactlyInAnyOrder(-7L, 9_007_199_254_740_993L);
            assertThat(readStatisticsRows(table, latest.currentSnapshot().snapshotId()))
                    .containsExactlyInAnyOrder(-7L, 9_007_199_254_740_993L, 11L, 12L, 13L);
            assertThat(firstSelected.statistics()).isEqualTo(new TableStatistics(2, first.fileSizeInBytes()));
            assertThat(latestSelected.statistics()).isEqualTo(
                    new TableStatistics(5, Math.addExact(first.fileSizeInBytes(), second.fileSizeInBytes())));
        }
    }

    private static DataFile appendStatisticsFile(BaseTable table, String name, long... ids) throws Exception {
        org.apache.iceberg.io.DataWriter<org.apache.iceberg.data.Record> writer = Parquet.writeData(
                table.io().newOutputFile(table.location() + "/data/" + name + ".parquet"))
                .schema(table.schema()).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (long id : ids) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", id);
                writer.write(row);
            }
        }
        var file = writer.toDataFile();
        table.newFastAppend().appendFile(file).commit();
        return file;
    }

    private static List<Long> readStatisticsRows(BaseTable table, long snapshot) throws Exception {
        var result = new ArrayList<Long>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : rows) result.add((Long) row.getField("id"));
        }
        return result;
    }

    @Test
    void preparesPrivateMetadataWithoutACatalogNamespaceAndVerifiesTheExactEmptyParent() throws Exception {
        var data = original();
        var source = decoder.bind(TABLE, data.uuid(), data.root(), data.snapshot(), FIELDS, data.metadata());
        var target = "s3://bucket/lake/private/first";
        var draft = decoder.prepareRefresh(source, data.metadata(), List.of("id"), target);
        assertThat(draft.tableUuid()).isNotEqualTo(data.uuid());
        assertThat(draft.tableRoot()).isEqualTo(target);
        assertThat(draft.metadataUri()).startsWith(target + "/metadata/");
        var copy = draft.bytes();
        copy[0]++;
        var empty = decoder.publication(draft.tableUuid(), target,
                object(target, draft.metadataUri(), "seed-v1", draft.bytes()), java.util.Optional.empty());
        assertThat(empty.fields()).isEqualTo(FIELDS);
        assertThat(empty.snapshot()).isEmpty();
        assertThat(empty.sequence()).isZero();
    }

    @Test
    void refreshPreservesProjectionOrderAndExcludesOtherSourceFields() throws Exception {
        var data = original(new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "note", Types.StringType.get()),
                Types.NestedField.optional(3, "price", Types.DoubleType.get())));
        var source = decoder.bind(TABLE, data.uuid(), data.root(), data.snapshot(),
                Map.of(1, "id", 2, "note", 3, "price"), data.metadata());
        var target = "s3://bucket/lake/private/projected";
        var draft = decoder.prepareRefresh(source, data.metadata(), List.of("price", "id"), target);
        var empty = decoder.publication(draft.tableUuid(), target,
                object(target, draft.metadataUri(), "seed-v2", draft.bytes()), java.util.Optional.empty());
        assertThat(empty.fields()).isEqualTo(Map.of(1, "price", 2, "id"));
    }

    @Test
    void independentRefreshDraftsPreserveWideDecimalScaleNullabilityAndProjectionOrder() throws Exception {
        var data = original(new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "amount", Types.DecimalType.of(30, 8))));
        var source = decoder.bind(TABLE, data.uuid(), data.root(), data.snapshot(), Map.of(1, "id", 2, "amount"),
                data.metadata());
        var first = decoder.prepareRefresh(source, data.metadata(), List.of("id", "amount"),
                "s3://bucket/lake/private/decimal-first");
        var second = decoder.prepareRefresh(source, data.metadata(), List.of("id", "amount"),
                "s3://bucket/lake/private/decimal-second");
        assertThat(first.tableUuid()).isNotEqualTo(second.tableUuid());
        assertThat(first.tableUuid()).isNotEqualTo(data.uuid());
        assertThat(second.tableUuid()).isNotEqualTo(data.uuid());
        for (var draft : List.of(first, second)) {
            var actual = org.apache.iceberg.TableMetadataParser.read(
                    new org.apache.iceberg.inmemory.InMemoryInputFile(draft.metadataUri(), draft.bytes()));
            assertThat(actual.schema().columns()).extracting(Types.NestedField::name).containsExactly("id", "amount");
            assertThat(actual.schema().findField("amount").type()).isEqualTo(Types.DecimalType.of(30, 8));
            assertThat(actual.schema().findField("amount").isOptional()).isTrue();
            assertThat(actual.currentSnapshot()).isNull();
        }
    }

    @Test
    void groupedRefreshCreatesTheTypedDerivedTargetSchemaInsteadOfASourceCopy() throws Exception {
        var data = original(new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "note", Types.StringType.get()),
                Types.NestedField.optional(3, "price", Types.DoubleType.get())));
        var source = decoder.bind(TABLE, data.uuid(), data.root(), data.snapshot(),
                Map.of(1, "id", 2, "note", 3, "price"), data.metadata());
        var target = "s3://bucket/lake/private/grouped";
        var output = List.of(
                new org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.OutputColumn(
                        "note", org.pangrova.types.enums.PangrovaType.VARCHAR),
                new org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.OutputColumn(
                        "total", org.pangrova.types.enums.PangrovaType.BIGINT));
        var draft = decoder.prepareGroupedRefresh(source, data.metadata(), output, target);
        var actual = org.apache.iceberg.TableMetadataParser.read(
                new org.apache.iceberg.inmemory.InMemoryInputFile(draft.metadataUri(), draft.bytes()));
        assertThat(actual.schema().columns()).extracting(Types.NestedField::name)
                .containsExactly("note", "total");
        assertThat(actual.schema().findField("note").type()).isEqualTo(Types.StringType.get());
        assertThat(actual.schema().findField("total").type()).isEqualTo(Types.LongType.get());
        assertThat(actual.schema().findField("note").isOptional()).isTrue();
        assertThat(actual.schema().findField("total").isOptional()).isTrue();
        assertThat(actual.currentSnapshot()).isNull();
        var empty = decoder.publication(draft.tableUuid(), target,
                object(target, draft.metadataUri(), "seed-grouped", draft.bytes()), java.util.Optional.empty());
        assertThat(empty.fields()).isEqualTo(Map.of(1, "note", 2, "total"));
        for (var invalid : List.of(
                List.<org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.OutputColumn>of(),
                List.of(new org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.OutputColumn(
                        "note", org.pangrova.types.enums.PangrovaType.VARCHAR),
                        new org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.OutputColumn(
                                "note", org.pangrova.types.enums.PangrovaType.BIGINT)),
                List.of(new org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.OutputColumn(
                        "unsupported", org.pangrova.types.enums.PangrovaType.UUID)))) {
            assertThatThrownBy(() -> decoder.prepareGroupedRefresh(source, data.metadata(), invalid, target))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.OutputColumn(
                " ", org.pangrova.types.enums.PangrovaType.BIGINT)).isInstanceOf(IllegalArgumentException.class);
        for (var root : List.of(data.root(), data.root() + "/child", "s3://bucket/lake", target + "/../other")) {
            assertThatThrownBy(() -> decoder.prepareGroupedRefresh(source, data.metadata(), output, root))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void refusesChangedSourceVersionForeignFieldsAndOverlappingRoots() throws Exception {
        var data = original();
        var source = decoder.bind(TABLE, data.uuid(), data.root(), data.snapshot(), FIELDS, data.metadata());
        var target = "s3://bucket/lake/private/first";
        var replacement = object(data.metadata().receipt().uri(), "changed", data.metadata().bytes());
        assertThatThrownBy(() -> decoder.prepareRefresh(source, replacement, List.of("id"), target))
                .isInstanceOf(IllegalArgumentException.class);
        for (var names : List.of(List.<String>of(), List.of("ID"), List.of("id", "id"), List.of("other"))) {
            assertThatThrownBy(() -> decoder.prepareRefresh(source, data.metadata(), names, target))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (var root : List.of(data.root(), data.root() + "/child", "s3://bucket/lake", target + "/../other")) {
            assertThatThrownBy(() -> decoder.prepareRefresh(source, data.metadata(), List.of("id"), root))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void emptyOriginalAndItsDirectAppendAreSeparateFromReadSnapshots() throws Exception {
        var data = original();
        var seed = decoder.publication(data.uuid(), data.root(), data.initial(), java.util.Optional.empty());
        assertThat(seed.snapshot()).isEmpty();
        assertThat(seed.sequence()).isZero();
        assertThat(seed.fields()).isEqualTo(FIELDS);
        assertThatThrownBy(() -> decoder.bind(TABLE, data.uuid(), data.root(), 1, FIELDS, data.initial()))
                .isInstanceOf(IllegalArgumentException.class);
        var selected = decoder.publication(data.uuid(), data.root(), data.metadata(),
                java.util.Optional.of(data.initial()));
        assertThat(selected.snapshot()).hasValue(data.snapshot());
        assertThat(selected.sequence()).isEqualTo(1);
        assertThatThrownBy(() -> decoder.publication(data.uuid(), data.root(), data.metadata(),
                java.util.Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> decoder.publication(UUID.randomUUID(), data.root(), data.initial(),
                java.util.Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> decoder.publication(data.uuid(), data.root(), data.metadata(),
                java.util.Optional.of(data.metadata()))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> decoder.publication(data.uuid(), data.root(), data.metadata(),
                java.util.Optional.of(original().initial()))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readsOnlyTheExactHeaderAfterCatalogAndManifestFilesAreGone() throws Exception {
        var original = original();
        var selected = decoder.bind(TABLE, original.uuid(), original.root(), original.snapshot(), FIELDS,
                original.metadata());
        assertThat(selected.snapshotId()).hasValue(original.snapshot());
        assertThat(decoder.snapshotSequence(selected)).isEqualTo(1L);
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

    private static final SourceCatalogDeclaration CATALOG = new SourceCatalogDeclaration(
            new SourceCatalogDeployment("lake", "iceberg-inc", 1), "iceberg",
            Map.of("type", "meta", "warehouse", "s3://bucket/lake", "native.storage.s3.region", "us-east-1",
                    "native.storage.s3.endpoint", "https://storage.example.invalid",
                    "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true"),
            java.util.Set.of("tenant-a"), new IcebergConnectorFactory().storageContract());

    @Test
    void scalarSourceReadsActualParquetRowsOnlyFromItsOriginalSignedObject() throws Exception {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("lake", Map.of("warehouse", "s3://bucket/lake"));
            catalog.createNamespace(Namespace.of("sales"));
            var table = (BaseTable) catalog.createTable(TableIdentifier.of("sales", "orders"), schema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var file = appendStatisticsFile(table, "original", -7L, 9_007_199_254_740_993L);
            var current = table.operations().current();
            var metadata = read(table, current.metadataFileLocation());
            var snap = table.currentSnapshot();
            var binding = decoder.bind(TABLE, UUID.fromString(current.uuid()), table.location(), snap.snapshotId(), FIELDS, metadata);
            var selected = new SelectedTableRead("tenant-a", "lake-owner", 1, CATALOG.deployment(),
                    new QualifiedTableName("lake", "sales", "orders"), binding.schemaIdentity().orElseThrow().tableIdentity(),
                    2, snap.snapshotId(), Sha256Digests.sha256Hex("head"), metadata.receipt());
            var list = read(table, snap.manifestListLocation());
            var manifest = read(table, snap.allManifests(table.io()).get(0).path());
            var data = read(table, file.location());
            var sdk = (org.pangrova.connector.api.metadata.ManagedScalarInput) decoder;
            var scalar = sdk.selectScalar(CATALOG, selected, binding, metadata, list, manifest, data.receipt());
            assertThat(scalar.file().rowCount()).isEqualTo(2);
            var rows = scalar.open(data.bytes(), List.of("id"));
            try (rows) {
                assertThat(rows.next()).containsExactly(-7L);
                assertThat(rows.next()).containsExactly(9_007_199_254_740_993L);
                assertThat(rows.hasNext()).isFalse();
            }
            assertThat(rows.isDrained()).isTrue();
            var bad = data.bytes();
            bad[0] ^= 1;
            assertThatThrownBy(() -> scalar.open(bad, List.of("id"))).isInstanceOf(IllegalArgumentException.class);
            var replaced = object(metadata.receipt().uri(), "replaced", metadata.bytes());
            assertThatThrownBy(() -> sdk.selectScalar(CATALOG, selected, binding, replaced, list, manifest, data.receipt()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void scalarBuildTraversesEveryOriginalManifestAndDataFileExactlyOnce() throws Exception {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("lake", Map.of("warehouse", "s3://bucket/lake"));
            catalog.createNamespace(Namespace.of("sales"));
            var table =
                    (BaseTable)
                            catalog.createTable(
                                    TableIdentifier.of("sales", "orders"),
                                    schema,
                                    PartitionSpec.unpartitioned(),
                                    Map.of(
                                            "format-version",
                                            "2",
                                            "commit.manifest-merge.enabled",
                                            "false"));
            var a = appendStatisticsFile(table, "one", -1, 4);
            var b = appendStatisticsFile(table, "two", 17, 24, 29);
            var snap = table.currentSnapshot();
            var current = table.operations().current();
            var metadata = read(table, current.metadataFileLocation());
            var binding =
                    decoder.bind(
                            TABLE,
                            UUID.fromString(current.uuid()),
                            table.location(),
                            snap.snapshotId(),
                            FIELDS,
                            metadata);
            var selected =
                    new SelectedTableRead(
                            "tenant-a",
                            "lake-owner",
                            1,
                            CATALOG.deployment(),
                            new QualifiedTableName("lake", "sales", "orders"),
                            binding.schemaIdentity().orElseThrow().tableIdentity(),
                            3,
                            snap.snapshotId(),
                            Sha256Digests.sha256Hex("selected-head"),
                            metadata.receipt());
            var list = read(table, snap.manifestListLocation());
            var manifests = new java.util.ArrayList<MetadataObject>();
            for (var manifest : snap.allManifests(table.io()))
                manifests.add(read(table, manifest.path()));
            var first = read(table, a.location());
            var second = read(table, b.location());
            var sdk = (org.pangrova.connector.api.metadata.ManagedScalarInput) decoder;
            var files =
                    sdk.selectScalarFiles(
                            CATALOG,
                            selected,
                            binding,
                            metadata,
                            list,
                            manifests,
                            List.of(second.receipt(), first.receipt()));
            var bodies = new java.util.HashMap<String, MetadataObject>();
            var all = new java.util.ArrayList<>(List.of(metadata, list, first, second));
            all.addAll(manifests);
            for (var body : all) assertThat(bodies.put(body.receipt().uri(), body)).isNull();
            var nativeOriginal = new org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.NativeReadMembers() {
                public long memberCount() {return bodies.size();}
                public org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt member(String uri) throws java.io.IOException {
                    var body = bodies.get(uri);
                    if (body == null) throw new java.io.IOException("No exact original");
                    return body.receipt();
                }
                public MetadataObject metadata(org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt r,
                        long remaining) throws java.io.IOException {
                    var body = bodies.get(r.uri());
                    if (body == null || !body.receipt().equals(r) || r.revision().sizeBytes() > remaining)
                        throw new java.io.IOException("Wrong original metadata");
                    return body;
                }
            };
            var fromNative = sdk.selectNativeScalarFiles(CATALOG,selected,binding,metadata,nativeOriginal);
            assertThat(fromNative.files().stream().map(f -> f.file().path()))
                    .containsExactlyInAnyOrder(a.location(),b.location());
            assertThat(fromNative.data()).containsExactlyInAnyOrder(first.receipt(),second.receipt());
            assertThat(fromNative.metadata()).hasSize(manifests.size()+2);
            bodies.remove(second.receipt().uri());
            assertThatThrownBy(() -> sdk.selectNativeScalarFiles(CATALOG,selected,binding,metadata,nativeOriginal))
                    .isInstanceOfAny(java.io.IOException.class,IllegalArgumentException.class);
            assertThat(files).hasSize(2);
            assertThat(files.stream().map(f -> f.file().path()).toList())
                    .containsExactlyInAnyOrder(a.location(), b.location());
            assertThat(files.stream().mapToLong(f -> f.file().rowCount()).sum()).isEqualTo(5);
            for (var f : files) {
                var original = f.file().path().equals(a.location()) ? first : second;
                var wrong = f.file().path().equals(a.location()) ? second : first;
                assertThatThrownBy(() -> f.open(wrong.bytes(), List.of("id")))
                        .isInstanceOf(IllegalArgumentException.class);
                try (var rows = f.open(original.bytes(), List.of("id"))) {
                    var actual = new java.util.ArrayList<Long>();
                    while (rows.hasNext()) actual.add((Long) rows.next().get(0));
                    assertThat(actual)
                            .isEqualTo(
                                    f.file().path().equals(a.location())
                                            ? List.of(-1L, 4L)
                                            : List.of(17L, 24L, 29L));
                }
            }
            assertThatThrownBy(
                            () ->
                                    sdk.selectScalarFiles(
                                            CATALOG,
                                            selected,
                                            binding,
                                            metadata,
                                            list,
                                            manifests,
                                            List.of(first.receipt())))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(
                            () ->
                                    sdk.selectScalarFiles(
                                            CATALOG,
                                            selected,
                                            binding,
                                            metadata,
                                            list,
                                            manifests,
                                            List.of(first.receipt(), first.receipt())))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(
                            () ->
                                    sdk.selectScalarFiles(
                                            CATALOG,
                                            selected,
                                            binding,
                                            metadata,
                                            list,
                                            manifests.subList(1, manifests.size()),
                                            List.of(first.receipt(), second.receipt())))
                    .isInstanceOfAny(
                            IllegalArgumentException.class,
                            java.io.IOException.class,
                            org.apache.iceberg.exceptions.RuntimeIOException.class);
        }
    }

    @Test
    void bindsOneCompleteParquetSplitAndRejectsMembershipSubstitution() throws Exception {
        var original = original();
        var selected = decoder.bind(TABLE, original.uuid(), original.root(), original.snapshot(), FIELDS,
                original.metadata());
        var read = new SelectedTableRead("tenant-a", "lake-owner", 1, CATALOG.deployment(),
                new QualifiedTableName("lake", "sales", "orders"),
                selected.schemaIdentity().orElseThrow().tableIdentity(),
                2, original.snapshot(), Sha256Digests.sha256Hex("head"), original.metadata().receipt());
        var data = original.data();
        var split = CanonicalConnectorSplit.from(decoder.planSingleFile(CATALOG, read, original.metadata(),
                original.list(), original.manifest(), data));
        assertThat(ExactSourceReadContract.require(split)).isEqualTo(data.revision());
        assertThat(split.getStartOffset()).isZero();
        assertThat(split.getLength()).isEqualTo(data.revision().sizeBytes());
        assertThat(split.getIcebergExactTableRoot()).isEqualTo(original.root());
        assertThat(split.getFileDetail().getIceberg().getSnapshotId()).isEqualTo(original.snapshot());
        assertThat(split.getFileDetail().getIceberg().getDeleteFilesCount()).isZero();
        assertThatThrownBy(() -> decoder.planSingleFile(CATALOG, read, original.metadata(),
                original.manifest(), original.list(), data)).isInstanceOf(IllegalArgumentException.class);
        var other = object(original.root() + "/data/other.parquet", "v3", new byte[100]).receipt();
        assertThatThrownBy(() -> decoder.planSingleFile(CATALOG, read, original.metadata(),
                original.list(), original.manifest(), other)).isInstanceOf(IllegalArgumentException.class);
        var revision = data.revision();
        var foreign = new ExactObjectRevision(StorageType.S3, Sha256Digests.sha256Hex("another route"),
                revision.objectKey(), revision.versionId(), revision.sizeBytes());
        assertThatThrownBy(() -> decoder.planSingleFile(CATALOG, read, original.metadata(), original.list(),
                original.manifest(), new MetadataReceipt(data.uri(), foreign, data.sha256())))
                .isInstanceOf(PangrovaException.class);
        var copy = object(original.metadata().receipt().uri(), "version-2", original.metadata().bytes());
        assertThatThrownBy(() -> decoder.planSingleFile(CATALOG, read, copy,
                original.list(), original.manifest(), data)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void ossOriginalCreateAndFirstAppendRemainOnTheirExactRoute() throws Exception {
        String warehouse = "oss://bucket/lake";
        var properties = Map.of("type", "meta", "warehouse", warehouse,
                "native.storage.oss.endpoint", "https://oss.example.invalid",
                "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.region", "cn-hangzhou", "native.storage.oss.sse-type", "AES256");
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("lake", Map.of("warehouse", warehouse));
            catalog.createNamespace(Namespace.of("sales"));
            var table = (BaseTable) catalog.createTable(TableIdentifier.of("sales", "orders"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var uuid = UUID.fromString(table.operations().current().uuid());
            var initial = ossHead(table, properties);
            assertThat(decoder.publication(uuid, table.location(), initial, java.util.Optional.empty()).snapshot())
                    .isEmpty();
            table.newFastAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/first.parquet")
                    .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
            var appended = ossHead(table, properties);
            long snapshot = table.currentSnapshot().snapshotId();
            assertThat(decoder.publication(uuid, table.location(), appended, java.util.Optional.of(initial)).snapshot())
                    .hasValue(snapshot);
            var selected = decoder.bind(TABLE, uuid, table.location(), snapshot, FIELDS, appended);
            assertThat(selected.snapshotId()).hasValue(snapshot);
            var deployment = new SourceCatalogDeclaration(CATALOG.deployment(), "iceberg", properties,
                    CATALOG.allowedTenants(), CATALOG.storageContract());
            var read = new SelectedTableRead("tenant-a", "lake-owner", 1, deployment.deployment(),
                    new QualifiedTableName("lake", "sales", "orders"),
                    selected.schemaIdentity().orElseThrow().tableIdentity(), 2, snapshot,
                    Sha256Digests.sha256Hex("head"), appended.receipt());
            var list = ossObject(table, properties, table.currentSnapshot().manifestListLocation());
            var manifest = ossObject(table, properties, table.currentSnapshot().allManifests(table.io()).get(0).path());
            var uri = table.location() + "/data/first.parquet";
            var data = new MetadataReceipt(uri, new ExactObjectRevision(StorageType.OSS,
                    appended.receipt().revision().scopeSha256(), URI.create(uri).getPath().substring(1), "v-data",
                    100), Sha256Digests.sha256Hex(new byte[100]));
            var split = CanonicalConnectorSplit.from(decoder.planSingleFile(deployment, read, appended,
                    list, manifest, data));
            assertThat(ExactSourceReadContract.require(split)).isEqualTo(data.revision());
            assertThat(split.getIcebergExactTableRoot()).isEqualTo(table.location());
            assertThatThrownBy(() -> decoder.publication(uuid, table.location().replace("oss://", "s3://"),
                    appended, java.util.Optional.of(initial))).isInstanceOf(IllegalArgumentException.class);
            var otherRoute = new java.util.HashMap<>(properties);
            otherRoute.put("native.storage.oss.region", "cn-shanghai");
            var rebound = ossHead(table, otherRoute);
            var foreignManifest = ossObject(table, otherRoute, manifest.receipt().uri());
            assertThatThrownBy(() -> decoder.planSingleFile(deployment, read, appended, list, foreignManifest, data))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> decoder.publication(uuid, table.location(), rebound,
                    java.util.Optional.of(initial))).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static MetadataObject ossHead(BaseTable table, Map<String, String> properties) throws Exception {
        return ossObject(table, properties, table.operations().current().metadataFileLocation());
    }

    private static MetadataObject ossObject(BaseTable table, Map<String, String> properties, String uri)
            throws Exception {
        var route = IcebergStorageProfile.exactTableLocation(table.location(), StorageType.OSS, properties);
        try (var input = table.io().newInputFile(uri).newStream()) {
            var bytes = input.readAllBytes();
            var receipt = new MetadataReceipt(uri, new ExactObjectRevision(StorageType.OSS,
                    route.revisionScopeSha256(), URI.create(uri).getPath().substring(1), "v1", bytes.length),
                    Sha256Digests.sha256Hex(bytes));
            return new MetadataObject(receipt, bytes);
        }
    }

    private record Original(UUID uuid, String root, long snapshot, MetadataObject initial, MetadataObject metadata,
            MetadataObject list, MetadataObject manifest, MetadataReceipt data) {}

    private static MetadataObject read(BaseTable table, String uri) throws Exception {
        try (var input = table.io().newInputFile(uri).newStream()) {
            return object(uri, "version-1", input.readAllBytes());
        }
    }

    private static Original original() throws Exception {
        return original(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
    }

    private static Original original(Schema schema) throws Exception {
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("lake", Map.of("warehouse", "s3://bucket/lake"));
            var key = TableIdentifier.of("sales", "orders");
            catalog.createNamespace(Namespace.of("sales"));
            var table = (BaseTable) catalog.createTable(key, schema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var initial = read(table, table.operations().current().metadataFileLocation());
            table.newFastAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/part.parquet")
                    .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
            var current = table.operations().current();
            var uri = current.metadataFileLocation();
            var snapshot = current.currentSnapshot();
            return new Original(UUID.fromString(current.uuid()), current.location(), snapshot.snapshotId(), initial,
                    read(table, uri), read(table, snapshot.manifestListLocation()),
                    read(table, snapshot.allManifests(table.io()).get(0).path()),
                    object(table.location() + "/data/part.parquet", "v3", new byte[100]).receipt());
        }
    }

    private static MetadataObject object(String uri, String version, byte[] bytes) {
        return object("s3://bucket/lake/sales/orders", uri, version, bytes);
    }

    private static MetadataObject object(String root, String uri, String version, byte[] bytes) {
        var route = IcebergStorageProfile.exactTableLocation(root, StorageType.S3, CATALOG.properties());
        var revision = new ExactObjectRevision(StorageType.S3, route.revisionScopeSha256(),
                URI.create(uri).getPath().substring(1), version, bytes.length);
        return new MetadataObject(new MetadataReceipt(uri, revision, Sha256Digests.sha256Hex(bytes)), bytes);
    }
}
