package org.pangrova.connector.iceberg;

import org.pangrova.protocol.source.CanonicalConnectorSplit;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.handle.IcebergManifestTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergManifestTableSplit;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.SystemTableSplitDetail;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.types.ArrayType;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exact SDK manifest-list object binding; no Java metadata rows are generated. */
class IcebergManifestReadSelectorTest {
    @TempDir Path warehouse;

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()));

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority>
                getQueryAuthority() { return java.util.Optional.empty(); }
        @Override public String getUser() { return "manifest-test"; }
        @Override public java.util.Optional<String> getCatalog() { return java.util.Optional.of("bound"); }
        @Override public java.util.Optional<String> getSchema() { return java.util.Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
    };

    @Test
    void routesSqlHandleThroughPinnedTypedSplit() throws Exception {
        try (var catalog = catalog()) {
            Table table = catalog.createTable(TableIdentifier.of("db", "routed"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var metadata = new IcebergMetadata(catalog, "bound");
            var manager = new IcebergSplitManager("bound", catalog, new IcebergExpressionToSubstrait());
            var name = new SchemaTableName("db", "routed$manifests");
            var empty = (IcebergManifestTableHandle) metadata.getTableHandle(SESSION, name);
            assertThat(empty.empty()).isTrue();
            var emptyBinding = metadata.bindRead(SESSION, empty);
            metadata.validateReadBinding(SESSION, emptyBinding);
            var emptySource = manager.getSplits(ConnectorTransactionHandle.empty(), SESSION,
                    emptyBinding.handle(), DynamicFilter.ALL, Constraint.EMPTY);
            try {
                assertThat(emptySource.getNextBatch(10)).isEmpty();
            } finally {
                emptySource.close();
            }

            append(table);
            var selected = (IcebergManifestTableHandle) metadata.getTableHandle(SESSION, name);
            assertThat(metadata.getTableMetadata(SESSION, selected).typedColumns())
                    .containsExactlyElementsOf(selected.typedColumns());
            var binding = metadata.bindRead(SESSION, selected);
            metadata.validateReadBinding(SESSION, binding);
            var source = manager.getSplits(ConnectorTransactionHandle.empty(), SESSION,
                    binding.handle(), DynamicFilter.ALL, Constraint.EMPTY);
            try {
                var splits = source.getNextBatch(10);
                assertThat(splits).singleElement().isInstanceOf(IcebergManifestTableSplit.class);
                DataSplit split = DataSplit.parseFrom(CanonicalConnectorSplit.from(splits.get(0)).toByteArray());
                assertThat(split.getOpaqueLocation()).isEqualTo(selected.manifestListLocation());
                assertThat(split.getLength()).isEqualTo(selected.manifestListLength());
                var detail = DataSplitProtoCodec.fileDetail(split);
                assertThat(detail.getFileFormat()).isEqualTo(FileFormat.FILE_FORMAT_METADATA_AVRO);
                assertThat(detail.getSystemTable().getKind())
                        .isEqualTo(SystemTableSplitDetail.Kind.ICEBERG_MANIFESTS);
                assertThat(detail.getSystemTable().getSnapshotId())
                        .isEqualTo(selected.snapshotId().orElseThrow());
                assertThat(detail.getSystemTable().getObjectSha256().size()).isEqualTo(32);
                assertThat(detail.getSystemTable().getIcebergPartitionSpecsCount()).isPositive();
            } finally {
                source.close();
            }
        }
    }

    @Test
    void pinsSdkSchemaAndDetectsManifestListMutation() throws Exception {
        try (var catalog = catalog()) {
            Table table = catalog.createTable(TableIdentifier.of("db", "items"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var empty = IcebergManifestReadSelector.select(
                    IcebergTableHandleFactory.fromTable("db", "items", table), table);
            assertThat(empty.empty()).isTrue();
            assertThat(empty.typedColumns()).hasSize(12);
            assertThat(empty.typedColumns().get(11).name()).isEqualTo("partition_summaries");
            assertThat(empty.typedColumns().get(11).parameterizedType()).isInstanceOf(ArrayType.class);

            append(table);
            var selected = IcebergManifestReadSelector.select(
                    IcebergTableHandleFactory.fromTable("db", "items", table), table);
            assertThat(selected.empty()).isFalse();
            assertThat(selected.manifestListSha256()).matches("[0-9a-f]{64}");
            assertThat(selected.partitionSummarySpecs()).containsKey(0);
            IcebergManifestReadSelector.validate(selected, table);

            append(table);
            IcebergManifestReadSelector.validate(selected, table);
            URI manifestUri = URI.create(selected.manifestListLocation());
            Path manifestList = manifestUri.getScheme() == null
                    ? Path.of(selected.manifestListLocation()) : Path.of(manifestUri);
            byte[] bytes = Files.readAllBytes(manifestList);
            bytes[bytes.length - 1] ^= 1;
            Files.write(manifestList, bytes);
            Files.deleteIfExists(manifestList.resolveSibling("." + manifestList.getFileName() + ".crc"));
            assertThatThrownBy(() -> IcebergManifestReadSelector.validate(selected, table))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("bytes changed");
        }
    }

    @Test
    void explicitMetadataSnapshotDoesNotOpenTheCurrentManifestList() throws Exception {
        try (var catalog = catalog()) {
            var table = catalog.createTable(TableIdentifier.of("db", "historic"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            append(table);
            var old = table.currentSnapshot();
            append(table);
            var head = table.currentSnapshot();
            table.io().deleteFile(head.manifestListLocation());
            var metadata = new IcebergMetadata(catalog, "catalog");
            for (var kind : List.of(org.pangrova.connector.api.enums.MetadataTableKind.MANIFESTS,
                    org.pangrova.connector.api.enums.MetadataTableKind.FILES,
                    org.pangrova.connector.api.enums.MetadataTableKind.ENTRIES,
                    org.pangrova.connector.api.enums.MetadataTableKind.PARTITIONS)) {
                var relation = new org.pangrova.connector.api.metadata.table.RelationName(
                        "historic", java.util.Optional.of(kind));
                var discovery = metadata.discoverRelation(SESSION, "db", relation);
                var selector = discovery.handle().withTimeTravelSnapshot(Long.toString(old.snapshotId()));
                var binding = discovery.binder().bind(SESSION, selector, null);
                assertThat(binding.snapshotId()).hasValue(old.snapshotId());
                assertThat(binding.state()).isEqualTo(org.pangrova.connector.api.enums.ReadSnapshotState.SNAPSHOT);
                metadata.validateReadBinding(SESSION, binding);
                var missing = discovery.handle().withTimeTravelSnapshot(Long.toString(Long.MAX_VALUE));
                assertThatThrownBy(() -> discovery.binder().bind(SESSION, missing, null))
                        .hasMessageContaining("snapshot");
            }
        }
    }

    @Test
    void rejectsLegacyFormatWithoutNativeReader() throws Exception {
        try (var catalog = catalog()) {
            Table table = catalog.createTable(TableIdentifier.of("db", "legacy"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "1"));
            assertThatThrownBy(() -> IcebergManifestReadSelector.select(
                    IcebergTableHandleFactory.fromTable("db", "legacy", table), table))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("v2/v3");
        }
    }

    private HadoopCatalog catalog() {
        var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static void append(Table table) throws Exception {
        var writer = Parquet.<Record>writeData(table.io().newOutputFile(
                        table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(PartitionSpec.unpartitioned()).build();
        try (writer) {
            var record = GenericRecord.create(table.schema());
            record.setField("id", 1L);
            writer.write(record);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
    }
}
