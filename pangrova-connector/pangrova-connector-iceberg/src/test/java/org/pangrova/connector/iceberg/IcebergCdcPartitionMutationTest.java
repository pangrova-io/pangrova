package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.util.StructLikeWrapper;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.batch.api.page.Page;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK Parquet, exact position-delete partitions, catalog commit marker and replay. */
class IcebergCdcPartitionMutationTest {
    private static final String CATALOG = "cdc";
    private static final SchemaTableName NAME = new SchemaTableName("db", "events");
    private static final TableIdentifier IDENTIFIER = TableIdentifier.of("db", "events");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "region", Types.StringType.get()),
            Types.NestedField.required(3, "value", Types.IntegerType.get()));
    private static final Schema DELETE_SCHEMA = new Schema(
            MetadataColumns.DELETE_FILE_PATH, MetadataColumns.DELETE_FILE_POS);
    private static final ConnectorTransactionHandle TX = ConnectorTransactionHandle.empty();
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
        @Override public String getUser() { return "cdc-user"; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "cdc-tenant"); }
    };
    @TempDir Path warehouse;
    private Catalog coordinatorCatalog;
    private Catalog workerCatalog;
    private IcebergMetadata metadata;
    private IcebergConnector worker;

    @BeforeEach
    void openCatalogs() {
        HadoopTestGuard.assumeHadoopCompatible();
        coordinatorCatalog = new HadoopCatalog(new Configuration(), warehouse.toString());
        ((SupportsNamespaces) coordinatorCatalog).createNamespace(Namespace.of("db"));
        workerCatalog = new HadoopCatalog(new Configuration(), warehouse.toString());
        metadata = new IcebergMetadata(coordinatorCatalog, CATALOG);
        worker = new IcebergConnector(CATALOG, workerCatalog);
    }

    @AfterEach
    void closeCatalogs() throws Exception {
        try {
            if (worker != null) {
                worker.shutdown();
            } else if (workerCatalog instanceof AutoCloseable closeable) {
                closeable.close();
            }
        } finally {
            if (coordinatorCatalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    static void verifyJdbc(String url, String user, String password, Path warehouse) throws Exception {
        var fixture = new IcebergCdcPartitionMutationTest();
        fixture.warehouse = warehouse;
        try {
            String name = "cdc-" + java.util.UUID.randomUUID();
            var properties = Map.of("type", "jdbc", "uri", url, "warehouse", warehouse.toString(),
                    "jdbc.user", user, "jdbc.password", password, "jdbc.schema-version", "V1");
            var config = new Configuration();
            config.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
            config.setBoolean("fs.file.impl.disable.cache", true);
            fixture.coordinatorCatalog = CatalogUtil.buildIcebergCatalog(name, properties, config);
            ((SupportsNamespaces) fixture.coordinatorCatalog).createNamespace(Namespace.of("db"));
            fixture.workerCatalog = CatalogUtil.buildIcebergCatalog(name, properties, config);
            fixture.metadata = new IcebergMetadata(fixture.coordinatorCatalog, CATALOG);
            fixture.worker = new IcebergConnector(CATALOG, fixture.workerCatalog);
            fixture.orderedMovesDeletesNullPartitionsAndReplayPreserveExactRows();
            // Re-use the same physical database and catalog, with a new table lifetime.
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.conflictAndAmbiguousBeforeImageCannotPublish();
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.largeDestinationOnlyMovesPreserveRowsAndReplay();
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.ordinarySdkCustomDataLocationPreservesExactPartitionsAndHistory();
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.exactDecimalImagesMutateAndReplayWithoutChangingHistoricalRows(false);
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.exactDecimalImagesMutateAndReplayWithoutChangingHistoricalRows(true);
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.exactTemporalImagesKeepWallTimeAndInstantIdentity(false);
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.exactTemporalImagesKeepWallTimeAndInstantIdentity(true);
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.exactBinaryImagesPreserveByteContentAndReplay(false);
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.exactBinaryImagesPreserveByteContentAndReplay(true);
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.exactFloatingImagesKeepTypedIeeeValues(false);
            fixture.coordinatorCatalog.dropTable(IDENTIFIER, true);
            fixture.exactFloatingImagesKeepTypedIeeeValues(true);
        } finally {
            fixture.closeCatalogs();
        }
    }

    @Test
    void orderedMovesDeletesNullPartitionsAndReplayPreserveExactRows() throws IOException {
        var table = create(PartitionSpec.builderFor(SCHEMA).identity("region").build());
        Row a = new Row(1, "x", 4);
        Row b = new Row(2, "x", 8);
        Row keep = new Row(3, "y", 7);
        Row nullRegion = new Row(4, null, 1);
        Row literalNull = new Row(5, "null", 2);
        Row outside = new Row(6, "z", 11);
        var initial = List.of(a, b, keep, nullRegion, literalNull, outside);
        append(initial);
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        assertThat(read(table, base)).containsExactlyInAnyOrderElementsOf(initial);
        try (var files = table.newScan().planFiles()) {
            // NULL and the literal string 'null' have the same display path,
            // but are two different typed partitions and must have separate files.
            assertThat(files).hasSize(5);
        }
        Row aMoved = new Row(1, "y", 5);
        Row nMoved = new Row(4, "null", 10);
        Row lMoved = new Row(5, null, 20);
        Row cFirst = new Row(7, "transient", 3);
        Row cFinal = new Row(7, "null", 6);
        Row cancelled = new Row(8, "cancelled", 42);
        var output = roundTrip(beginMerge());
        byte[] fragment = stage(output,
                change(a, CdcRowKind.UPDATE_BEFORE), change(aMoved, CdcRowKind.UPDATE_AFTER),
                change(b, CdcRowKind.DELETE),
                change(nullRegion, CdcRowKind.UPDATE_BEFORE), change(nMoved, CdcRowKind.UPDATE_AFTER),
                change(literalNull, CdcRowKind.UPDATE_BEFORE), change(lMoved, CdcRowKind.UPDATE_AFTER),
                change(cFirst, CdcRowKind.INSERT),
                change(cFirst, CdcRowKind.UPDATE_BEFORE), change(cFinal, CdcRowKind.UPDATE_AFTER),
                change(cancelled, CdcRowKind.INSERT), change(cancelled, CdcRowKind.DELETE));
        var files = IcebergFragmentParser.collectAllFragments(table, output, List.of(fragment));
        assertThat(files.operation()).isEqualTo("CDC_MERGE");
        assertThat(files.deleteFiles()).hasSize(3);
        assertThat(files.dataFiles()).hasSize(3);
        assertDeleteFilePartitions(table, base, files.deleteFiles(), 4);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(base);
        assertThat(read(table, base)).containsExactlyInAnyOrderElementsOf(initial);
        var context = context(output, List.of(fragment), "range-1", 0, 8);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), context);
        table.refresh();
        long committed = table.currentSnapshot().snapshotId();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(base);
        assertThat(table.currentSnapshot().summary()).containsEntry(
                IcebergDistributedCommitMarker.FINGERPRINT, context.commitFingerprint());
        var expected = List.of(aMoved, keep, nMoved, lMoved, outside, cFinal);
        assertThat(read(table, committed)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(read(table, base)).containsExactlyInAnyOrderElementsOf(initial);
        var recovered = new IcebergMetadata(coordinatorCatalog, CATALOG);
        recovered.finishDistributedWrite(SESSION, roundTrip(output), List.of(fragment), context);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(committed);
        assertThat(read(table, committed)).containsExactlyInAnyOrderElementsOf(expected);
        // The old x before-image was removed by a prior position delete; it cannot be removed again.
        var next = roundTrip(beginMerge());
        assertThatThrownBy(() -> stage(next, change(a, CdcRowKind.DELETE)))
                .hasMessageContaining("exactly one live row");
        Row reinserted = new Row(2, "z", 12);
        byte[] second = stage(next, change(aMoved, CdcRowKind.DELETE), change(reinserted, CdcRowKind.INSERT));
        metadata.finishDistributedWrite(SESSION, next, List.of(second),
                context(next, List.of(second), "range-2", 8, 10));
        table.refresh();
        assertThat(read(table, table.currentSnapshot().snapshotId()))
                .containsExactlyInAnyOrder(keep, nMoved, lMoved, outside, cFinal, reinserted);
        assertThat(read(table, committed)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    void completeCompositeIdentityTupleFollowsTheSourceAndTheAfterImage() throws IOException {
        var table = create(PartitionSpec.builderFor(SCHEMA)
                .identity("region").identity("id").identity("value").build());
        Row original = new Row(1, "x", Integer.MIN_VALUE);
        Row other = new Row(2, "x", Integer.MIN_VALUE);
        append(List.of(original, other));
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        Row moved = new Row(3, null, Integer.MAX_VALUE);
        var output = roundTrip(beginMerge());
        byte[] fragment = stage(output, change(original, CdcRowKind.UPDATE_BEFORE),
                change(moved, CdcRowKind.UPDATE_AFTER));
        var staged = IcebergFragmentParser.collectAllFragments(table, output, List.of(fragment));
        assertThat(staged.deleteFiles()).hasSize(1);
        assertThat(staged.dataFiles()).hasSize(1);
        assertThat(staged.deleteFiles().get(0).partition().get(0, CharSequence.class).toString()).isEqualTo("x");
        assertThat(staged.deleteFiles().get(0).partition().get(1, Long.class)).isEqualTo(1L);
        assertThat(staged.deleteFiles().get(0).partition().get(2, Integer.class)).isEqualTo(Integer.MIN_VALUE);
        assertThat(staged.dataFiles().get(0).partition().get(0, CharSequence.class)).isNull();
        assertThat(staged.dataFiles().get(0).partition().get(1, Long.class)).isEqualTo(3L);
        assertThat(staged.dataFiles().get(0).partition().get(2, Integer.class)).isEqualTo(Integer.MAX_VALUE);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment),
                context(output, List.of(fragment), "composite", 0, 1));
        table.refresh();
        assertThat(read(table, table.currentSnapshot().snapshotId())).containsExactlyInAnyOrder(other, moved);
        assertThat(read(table, base)).containsExactlyInAnyOrder(original, other);
    }

    /** Runs through the JDBC catalog's existing whole-metadata CAS qualification. */
    private void largeDestinationOnlyMovesPreserveRowsAndReplay() throws IOException {
        var table = create(PartitionSpec.builderFor(SCHEMA).identity("region").build());
        table.updateProperties().set(org.apache.iceberg.TableProperties.DEFAULT_WRITE_METRICS_MODE, "none").commit();
        Row keep = new Row(1, "source", 1);
        Row original = new Row(2, "source", 2);
        Row removed = new Row(3, "source", 3);
        Row moved = new Row(2, "destination", 9);
        Row added = new Row(4, "destination", 4);
        Row transientRow = new Row(5, "source", 5);
        List<Row> existingDestination = java.util.stream.IntStream.rangeClosed(1000, 101000)
                .mapToObj(id -> new Row(id, "destination", id)).toList();
        append(List.of(keep, original, removed));
        append(existingDestination);
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        var output = roundTrip(beginMerge());
        byte[] fragment = stage(output,
                change(original, CdcRowKind.UPDATE_BEFORE), change(moved, CdcRowKind.UPDATE_AFTER),
                change(removed, CdcRowKind.DELETE),
                change(added, CdcRowKind.INSERT), change(added, CdcRowKind.INSERT),
                change(transientRow, CdcRowKind.INSERT), change(transientRow, CdcRowKind.DELETE));
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(base);
        var initial = new ArrayList<>(existingDestination);
        initial.addAll(List.of(keep, original, removed));
        var expected = new ArrayList<>(existingDestination);
        expected.addAll(List.of(keep, moved, added, added));
        var commit = context(output, List.of(fragment), "partition-move", 0, 6);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), commit);
        table.refresh();
        long committed = table.currentSnapshot().snapshotId();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(base);
        assertThat(sortedRows(read(table, base))).isEqualTo(sortedRows(initial));
        assertThat(sortedRows(read(table, committed))).isEqualTo(sortedRows(expected));
        var recovered = new IcebergMetadata(coordinatorCatalog, CATALOG);
        recovered.finishDistributedWrite(SESSION, roundTrip(output), List.of(fragment), commit);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(committed);
        assertThat(sortedRows(read(table, committed))).isEqualTo(sortedRows(expected));
    }

    private static List<Row> sortedRows(List<Row> rows) {
        return rows.stream().sorted(java.util.Comparator.comparingLong(Row::id)
                .thenComparing(Row::region, java.util.Comparator.nullsFirst(java.util.Comparator.naturalOrder()))
                .thenComparingInt(Row::value)).toList();
    }

    @Test
    void conflictAndAmbiguousBeforeImageCannotPublish() throws IOException {
        var table = create(PartitionSpec.builderFor(SCHEMA).identity("region").build());
        Row duplicate = new Row(1, "x", 4);
        Row unique = new Row(2, "y", 5);
        append(List.of(duplicate, duplicate, unique));
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        var rejected = beginMerge();
        assertThatThrownBy(() -> stage(rejected, change(duplicate, CdcRowKind.DELETE)))
                .hasMessageContaining("exactly one live row");
        assertThatThrownBy(() -> stage(rejected, change(unique, CdcRowKind.UPDATE_BEFORE)))
                .hasMessageContaining("partial");
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(base);
        byte[] staged = stage(rejected, change(unique, CdcRowKind.UPDATE_BEFORE),
                change(new Row(2, "new", 6), CdcRowKind.UPDATE_AFTER));
        Row racing = new Row(3, "z", 7);
        append(List.of(racing));
        table.refresh();
        long latest = table.currentSnapshot().snapshotId();
        assertThatThrownBy(() -> metadata.finishDistributedWrite(SESSION, rejected, List.of(staged),
                context(rejected, List.of(staged), "conflict", 0, 1)))
                .hasMessageContaining("CDC base snapshot changed");
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(latest);
        assertThat(read(table, latest)).containsExactlyInAnyOrder(duplicate, duplicate, unique, racing);
    }

    @Test
    void transformedAndEvolvedPartitionSpecificationsRemainUnsupported() {
        var table = create(PartitionSpec.builderFor(SCHEMA).bucket("id", 4).build());
        assertThatThrownBy(this::beginMerge).isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("stable identity-partitioned");
        table.updateSpec().removeField("id_bucket").addField("region").commit();
        table.refresh();
        assertThat(table.spec().fields()).allSatisfy(field -> assertThat(field.transform().isIdentity()).isTrue());
        assertThat(table.specs()).hasSizeGreaterThan(1);
        assertThatThrownBy(this::beginMerge).isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("stable identity-partitioned");
    }

    @Test
    void historicalRowOutsideTheDeclaredPartitionRejectsMutationBeforeStaging() throws IOException {
        var table = create(PartitionSpec.builderFor(SCHEMA).identity("region").build());
        var partition = new PartitionData(table.spec().partitionType());
        partition.set(0, "null");
        var original = new Row(1, null, 4);
        var row = GenericRecord.create(SCHEMA);
        row.setField("id", original.id());
        row.setField("region", original.region());
        row.setField("value", original.value());
        var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/historical.parquet"))
                .schema(SCHEMA).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        long base = table.currentSnapshot().snapshotId();
        var output = beginMerge();
        assertThatThrownBy(() -> stage(output, change(original, CdcRowKind.DELETE)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("before-image must identify exactly one live row");
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(base);
        try (var files = java.nio.file.Files.list(warehouse.resolve("db/events/data"))) {
            assertThat(files.filter(path -> path.toString().endsWith(".parquet"))).hasSize(1);
        }
    }

    @Test
    void identifierDeclarationFollowsTheOriginalSdkSchemaAndRetainsExactBeforeImages() throws IOException {
        var schema = new Schema(SCHEMA.columns(), Set.of(1));
        var table = coordinatorCatalog.createTable(IDENTIFIER, schema,
                PartitionSpec.builderFor(schema).identity("region").build(), Map.of("format-version", "2"));
        Row old = new Row(1, "x", 4);
        Row next = new Row(1, "y", 5);
        append(List.of(old));
        table.refresh();
        long prior = table.currentSnapshot().snapshotId();
        var output = beginMerge();
        byte[] fragment;
        try (var sink = worker.getPageSinkProvider().createCdcPageSink(TX, SESSION, output)) {
            assertThat(sink.targetKeyColumns()).singleElement().satisfies(key -> {
                assertThat(key.name()).isEqualTo("id");
                assertThat(key.type()).isEqualTo(org.pangrova.types.enums.PangrovaType.BIGINT);
                assertThat(key.fieldId()).hasValue(1);
            });
            sink.appendRow(old.typed(), CdcRowKind.UPDATE_BEFORE);
            sink.appendRow(next.typed(), CdcRowKind.UPDATE_AFTER);
            fragment = sink.finishWithMetadata();
        }
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment),
                context(output, List.of(fragment), "identifier-domain", 0, 1));
        table.refresh();
        assertThat(read(table, prior)).containsExactly(old);
        assertThat(read(table, table.currentSnapshot().snapshotId())).containsExactly(next);
    }

    @Test
    void rejectedRowDoesNotAdvanceTheOrderedUpdatePair() throws IOException {
        var table = create(PartitionSpec.builderFor(SCHEMA).identity("region").build());
        Row original = new Row(1, "x", 4);
        Row updated = new Row(1, "y", 5);
        append(List.of(original));
        var output = beginMerge();
        byte[] fragment;
        try (var sink = worker.getPageSinkProvider().createCdcPageSink(TX, SESSION, output)) {
            var incomplete = TypedRow.builder().putLong("id", 1).putString("region", "x").build();
            assertThatThrownBy(() -> sink.appendRow(incomplete, CdcRowKind.UPDATE_BEFORE))
                    .hasMessageContaining("complete row image");
            sink.appendRow(original.typed(), CdcRowKind.UPDATE_BEFORE);
            assertThatThrownBy(() -> sink.appendRow(incomplete, CdcRowKind.UPDATE_AFTER))
                    .hasMessageContaining("complete row image");
            sink.appendRow(updated.typed(), CdcRowKind.UPDATE_AFTER);
            fragment = sink.finishWithMetadata();
        }
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment),
                context(output, List.of(fragment), "pair", 0, 1));
        table.refresh();
        assertThat(read(table, table.currentSnapshot().snapshotId())).containsExactly(updated);
    }

    @Test
    void ordinarySdkCustomDataLocationPreservesExactPartitionsAndHistory() throws IOException {
        var table = create(PartitionSpec.builderFor(SCHEMA).identity("region").build());
        Row old = new Row(1, "x", 4);
        Row keep = new Row(2, "y", 8);
        append(List.of(old, keep));
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        try (var files = table.newScan().useSnapshot(base).planFiles()) {
            assertThat(files).allSatisfy(task -> assertThat(task.file().path().toString())
                    .startsWith(table.location() + "/data/").doesNotContain("/region="));
        }

        String custom = table.location() + "/ordinary-data";
        table.updateProperties().set(org.apache.iceberg.TableProperties.WRITE_DATA_LOCATION, custom).commit();
        table.refresh();
        Row added = new Row(3, "x", 7);
        Row another = new Row(4, "y", 12);
        append(List.of(added, another));
        table.refresh();
        long appendSnapshot = table.currentSnapshot().snapshotId();
        try (var files = table.newScan().useSnapshot(appendSnapshot).planFiles()) {
            var newFiles = java.util.stream.StreamSupport.stream(files.spliterator(), false)
                    .filter(task -> task.file().path().toString().startsWith(custom + "/")).toList();
            assertThat(newFiles).hasSize(2);
            assertThat(newFiles.stream().map(task -> task.file().path().toString()).toList())
                    .anyMatch(path -> path.startsWith(custom + "/region=x/"))
                    .anyMatch(path -> path.startsWith(custom + "/region=y/"));
        }

        Row moved = new Row(1, "y", 5);
        var output = roundTrip(beginMerge());
        byte[] fragment = stage(output, change(old, CdcRowKind.UPDATE_BEFORE), change(moved, CdcRowKind.UPDATE_AFTER),
                change(added, CdcRowKind.DELETE));
        var staged = IcebergFragmentParser.collectAllFragments(table, output, List.of(fragment));
        assertThat(staged.dataFiles()).singleElement().satisfies(file -> assertThat(file.path().toString())
                .startsWith(custom + "/region=y/"));
        assertThat(staged.deleteFiles()).hasSize(2).allSatisfy(file -> assertThat(file.path().toString())
                .startsWith(custom + "/region=x/"));
        assertDeleteFilePartitions(table, appendSnapshot, staged.deleteFiles(), 2);
        assertThat(read(table, appendSnapshot)).containsExactlyInAnyOrder(old, keep, added, another);

        var commit = context(output, List.of(fragment), "sdk-placement", 0, 2);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), commit);
        table.refresh();
        long committed = table.currentSnapshot().snapshotId();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(appendSnapshot);
        assertThat(read(table, committed)).containsExactlyInAnyOrder(moved, keep, another);
        assertThat(read(table, appendSnapshot)).containsExactlyInAnyOrder(old, keep, added, another);
        assertThat(read(table, base)).containsExactlyInAnyOrder(old, keep);
        new IcebergMetadata(coordinatorCatalog, CATALOG).finishDistributedWrite(
                SESSION, roundTrip(output), List.of(fragment), commit);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(committed);
    }

    @Test
    void existingUnpartitionedMutationContractStillUsesExactPositionDeletes() throws IOException {
        var table = create(PartitionSpec.unpartitioned());
        Row a = new Row(1, "x", 4);
        Row keep = new Row(2, null, 5);
        append(List.of(a, keep));
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        var output = beginMerge();
        Row updated = new Row(1, "y", 6);
        var fragment = stage(output, change(a, CdcRowKind.UPDATE_BEFORE), change(updated, CdcRowKind.UPDATE_AFTER));
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment),
                context(output, List.of(fragment), "unpartitioned", 0, 1));
        table.refresh();
        assertThat(read(table, table.currentSnapshot().snapshotId())).containsExactlyInAnyOrder(updated, keep);
        assertThat(read(table, base)).containsExactlyInAnyOrder(a, keep);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void exactDecimalImagesMutateAndReplayWithoutChangingHistoricalRows(boolean partitioned) throws IOException {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "amount", Types.DecimalType.of(30, 6)),
                Types.NestedField.required(3, "note", Types.StringType.get()));
        var spec = partitioned ? PartitionSpec.builderFor(schema).identity("amount").build()
                : PartitionSpec.unpartitioned();
        var table = coordinatorCatalog.createTable(IDENTIFIER, schema, spec, Map.of("format-version", "2"));
        var original = new DecimalRow(1, new BigDecimal("12345678901234567890.123456"), "before");
        var removed = new DecimalRow(2, new BigDecimal("-100.250000"), "delete");
        var retained = new DecimalRow(3, null, "unchanged");
        var initial = List.of(original, removed, retained);
        var insert = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, NAME));
        byte[] inserted;
        try (var sink = worker.getPageSinkProvider().createPageSink(TX, SESSION, insert)) {
            sink.appendPage(new Page(List.of("id", "amount", "note"), initial.stream().map(DecimalRow::typed).toList()));
            inserted = sink.finishWithMetadata();
        }
        metadata.finishDistributedWrite(SESSION, insert, List.of(inserted));
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        assertThat(readDecimals(table, base)).containsExactlyInAnyOrderElementsOf(initial);

        var updated = new DecimalRow(1, new BigDecimal("200.500000"), "after");
        var added = new DecimalRow(4, new BigDecimal("0.000001"), "inserted");
        var output = roundTrip(beginMerge());
        byte[] fragment;
        try (var sink = worker.getPageSinkProvider().createCdcPageSink(TX, SESSION, output)) {
            // Both input observations are exact despite source scale differences.
            sink.appendRow(new DecimalRow(1, new BigDecimal("12345678901234567890.1234560"), "before").typed(),
                    CdcRowKind.UPDATE_BEFORE);
            sink.appendRow(new DecimalRow(1, new BigDecimal("200.5"), "after").typed(), CdcRowKind.UPDATE_AFTER);
            sink.appendRow(new DecimalRow(2, new BigDecimal("-100.25"), "delete").typed(), CdcRowKind.DELETE);
            sink.appendRow(added.typed(), CdcRowKind.INSERT);
            fragment = sink.finishWithMetadata();
        }
        var staged = IcebergFragmentParser.collectAllFragments(table, output, List.of(fragment));
        assertThat(staged.deleteFiles()).hasSize(partitioned ? 2 : 1);
        assertThat(staged.dataFiles()).hasSize(partitioned ? 2 : 1);
        assertDeleteFilePartitions(table, base, staged.deleteFiles(), 2);
        var receipt = context(output, List.of(fragment), "decimal-images", 0, 3);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), receipt);
        table.refresh();
        long published = table.currentSnapshot().snapshotId();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(base);
        assertThat(readDecimals(table, published)).containsExactlyInAnyOrder(updated, retained, added);
        assertThat(readDecimals(table, base)).containsExactlyInAnyOrderElementsOf(initial);
        new IcebergMetadata(coordinatorCatalog, CATALOG).finishDistributedWrite(
                SESSION, roundTrip(output), List.of(fragment), receipt);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published);
        assertThat(readDecimals(table, published)).containsExactlyInAnyOrder(updated, retained, added);
    }

    private static List<DecimalRow> readDecimals(Table table, long snapshot) throws IOException {
        var result = new ArrayList<DecimalRow>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : records) {
                result.add(new DecimalRow(((Number) row.getField("id")).longValue(),
                        (BigDecimal) row.getField("amount"), row.getField("note").toString()));
            }
        }
        return result;
    }

    private record DecimalRow(long id, BigDecimal amount, String note) {
        TypedRow typed() {
            return TypedRow.builder().putLong("id", id).putRaw("amount", amount).putString("note", note).build();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void exactFloatingImagesKeepTypedIeeeValues(boolean partitioned) throws IOException {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "measure", Types.FloatType.get()),
                Types.NestedField.optional(3, "precision", Types.DoubleType.get()),
                Types.NestedField.required(4, "note", Types.StringType.get()));
        var spec = partitioned ? PartitionSpec.builderFor(schema).identity("measure").identity("precision").build()
                : PartitionSpec.unpartitioned();
        var table = coordinatorCatalog.createTable(IDENTIFIER, schema, spec, Map.of("format-version", "2"));
        var original = new FloatingRow(1, 0.1f, 0.1d, "before");
        var removed = new FloatingRow(2, -0.0f, -0.0d, "delete");
        var retained = new FloatingRow(3, 0.0f, 0.0d, "unchanged");
        var nulls = new FloatingRow(4, null, null, "null");
        var previous = List.of(original, removed, retained, nulls);
        var insert = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, NAME));
        byte[] inserted;
        try (var sink = worker.getPageSinkProvider().createPageSink(TX, SESSION, insert)) {
            sink.appendPage(new Page(List.of("id", "measure", "precision", "note"),
                    previous.stream().map(FloatingRow::typed).toList()));
            inserted = sink.finishWithMetadata();
        }
        metadata.finishDistributedWrite(SESSION, insert, List.of(inserted));
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        assertThat(readFloating(table, base)).containsExactlyInAnyOrderElementsOf(previous);

        var updated = new FloatingRow(1, 123.125f, -63.75d, "after");
        var added = new FloatingRow(5, -0.0f, 0.1d, "inserted");
        var output = roundTrip(beginMerge());
        byte[] fragment;
        try (var sink = worker.getPageSinkProvider().createCdcPageSink(TX, SESSION, output)) {
            sink.appendRow(original.typed(), CdcRowKind.UPDATE_BEFORE);
            sink.appendRow(updated.typed(), CdcRowKind.UPDATE_AFTER);
            sink.appendRow(removed.typed(), CdcRowKind.DELETE);
            sink.appendRow(added.typed(), CdcRowKind.INSERT);
            fragment = sink.finishWithMetadata();
        }
        var staged = IcebergFragmentParser.collectAllFragments(table, output, List.of(fragment));
        assertThat(staged.deleteFiles()).hasSize(partitioned ? 2 : 1);
        assertThat(staged.dataFiles()).hasSize(partitioned ? 2 : 1);
        assertDeleteFilePartitions(table, base, staged.deleteFiles(), 2);
        var receipt = context(output, List.of(fragment), "floating-images", 0, 3);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), receipt);
        table.refresh();
        long published = table.currentSnapshot().snapshotId();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(base);
        assertThat(readFloating(table, published)).containsExactlyInAnyOrder(updated, retained, nulls, added);
        assertThat(readFloating(table, base)).containsExactlyInAnyOrderElementsOf(previous);
        new IcebergMetadata(coordinatorCatalog, CATALOG).finishDistributedWrite(
                SESSION, roundTrip(output), List.of(fragment), receipt);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published);
        assertThat(readFloating(table, published)).containsExactlyInAnyOrder(updated, retained, nulls, added);
    }

    private static List<FloatingRow> readFloating(Table table, long snapshot) throws IOException {
        var result = new ArrayList<FloatingRow>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : records) {
                result.add(new FloatingRow(((Number) row.getField("id")).longValue(),
                        (Float) row.getField("measure"), (Double) row.getField("precision"),
                        row.getField("note").toString()));
            }
        }
        return result;
    }

    private record FloatingRow(long id, Float measure, Double precision, String note) {
        TypedRow typed() {
            return TypedRow.builder().putLong("id", id).putRaw("measure", measure)
                    .putRaw("precision", precision).putString("note", note).build();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void exactTemporalImagesKeepWallTimeAndInstantIdentity(boolean partitioned) throws IOException {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "day", Types.DateType.get()),
                Types.NestedField.optional(3, "clock", Types.TimeType.get()),
                Types.NestedField.optional(4, "wall", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(5, "event", Types.TimestampType.withZone()));
        var spec = partitioned ? PartitionSpec.builderFor(schema).identity("day").identity("clock")
                .identity("wall").identity("event").build() : PartitionSpec.unpartitioned();
        var table = coordinatorCatalog.createTable(IDENTIFIER, schema, spec, Map.of("format-version", "2"));
        var original = temporalRow(1, "1969-12-31", "23:59:59.999999", "1969-12-31T23:59:59.999999",
                "2026-11-24T08:12:31.000001");
        var removed = temporalRow(2, "2026-11-24", "08:12:31.000001", "2026-11-24T10:12:31.123456",
                "1969-12-31T23:59:59.999999");
        var retained = new TemporalRow(3, null, null, null, null);
        var initial = List.of(original, removed, retained);
        var insert = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, NAME));
        byte[] inserted;
        try (var sink = worker.getPageSinkProvider().createPageSink(TX, SESSION, insert)) {
            sink.appendPage(new Page(List.of("id", "day", "clock", "wall", "event"),
                    initial.stream().map(TemporalRow::typed).toList()));
            inserted = sink.finishWithMetadata();
        }
        metadata.finishDistributedWrite(SESSION, insert, List.of(inserted));
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        assertThat(readTemporals(table, base)).containsExactlyInAnyOrderElementsOf(initial);
        var updated = temporalRow(1, "2026-12-01", "00:00:00.000001", "2026-12-01T02:30:01.100002",
                "1970-01-01T00:00:00.000001");
        var added = temporalRow(4, "1970-01-01", "00:00:00", "1970-01-01T00:00", "1969-12-31T23:59:59");
        var output = roundTrip(beginMerge());
        byte[] fragment;
        try (var sink = worker.getPageSinkProvider().createCdcPageSink(TX, SESSION, output)) {
            sink.appendRow(original.typed(), CdcRowKind.UPDATE_BEFORE);
            sink.appendRow(updated.typed(), CdcRowKind.UPDATE_AFTER);
            sink.appendRow(removed.typed(), CdcRowKind.DELETE);
            sink.appendRow(added.typed(), CdcRowKind.INSERT);
            fragment = sink.finishWithMetadata();
        }
        var staged = IcebergFragmentParser.collectAllFragments(table, output, List.of(fragment));
        assertDeleteFilePartitions(table, base, staged.deleteFiles(), 2);
        var receipt = context(output, List.of(fragment), "temporal-images", 0, 3);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), receipt);
        table.refresh();
        long published = table.currentSnapshot().snapshotId();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(base);
        assertThat(readTemporals(table, published)).containsExactlyInAnyOrder(updated, retained, added);
        assertThat(readTemporals(table, base)).containsExactlyInAnyOrderElementsOf(initial);
        new IcebergMetadata(coordinatorCatalog, CATALOG).finishDistributedWrite(
                SESSION, roundTrip(output), List.of(fragment), receipt);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published);
        assertThat(readTemporals(table, published)).containsExactlyInAnyOrder(updated, retained, added);
    }

    private static TemporalRow temporalRow(long id, String day, String clock, String wall, String instant) {
        return new TemporalRow(id, LocalDate.parse(day), LocalTime.parse(clock), LocalDateTime.parse(wall),
                LocalDateTime.parse(instant));
    }

    private static List<TemporalRow> readTemporals(Table table, long snapshot) throws IOException {
        var result = new ArrayList<TemporalRow>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : records) {
                var event = (OffsetDateTime) row.getField("event");
                result.add(new TemporalRow(((Number) row.getField("id")).longValue(),
                        (LocalDate) row.getField("day"), (LocalTime) row.getField("clock"),
                        (LocalDateTime) row.getField("wall"),
                        event == null ? null : event.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime()));
            }
        }
        return result;
    }

    // Pangrova's existing neutral TIMESTAMP WITH TIME ZONE contract is the UTC instant,
    // while the separate without-zone column keeps its original wall time.
    private record TemporalRow(long id, LocalDate day, LocalTime clock, LocalDateTime wall, LocalDateTime instant) {
        TypedRow typed() {
            return TypedRow.builder().putLong("id", id).putRaw("day", day).putRaw("clock", clock)
                    .putRaw("wall", wall).putRaw("event", instant).build();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void exactBinaryImagesPreserveByteContentAndReplay(boolean partitioned) throws IOException {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "payload", Types.BinaryType.get()),
                Types.NestedField.optional(3, "digest", Types.FixedType.ofLength(3)));
        var spec = partitioned ? PartitionSpec.builderFor(schema).identity("payload").build()
                : PartitionSpec.unpartitioned();
        var table = coordinatorCatalog.createTable(IDENTIFIER, schema, spec, Map.of("format-version", "2"));
        var original = new BinaryRow(1, "00ff80", "010002");
        var removed = new BinaryRow(2, "", "ffffff");
        var retained = new BinaryRow(3, null, null);
        var initial = List.of(original, removed, retained);
        var insert = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, NAME));
        byte[] inserted;
        try (var sink = worker.getPageSinkProvider().createPageSink(TX, SESSION, insert)) {
            sink.appendPage(new Page(List.of("id", "payload", "digest"), initial.stream().map(BinaryRow::typed).toList()));
            inserted = sink.finishWithMetadata();
        }
        metadata.finishDistributedWrite(SESSION, insert, List.of(inserted));
        table.refresh();
        long base = table.currentSnapshot().snapshotId();
        assertThat(readBinary(table, base)).containsExactlyInAnyOrderElementsOf(initial);
        var updated = new BinaryRow(1, "00ff8100", "010003");
        var added = new BinaryRow(4, "c3a900", "000000");
        var output = roundTrip(beginMerge());
        byte[] fragment;
        try (var sink = worker.getPageSinkProvider().createCdcPageSink(TX, SESSION, output)) {
            sink.appendRow(original.typed(), CdcRowKind.UPDATE_BEFORE);
            sink.appendRow(updated.typed(), CdcRowKind.UPDATE_AFTER);
            sink.appendRow(removed.typed(), CdcRowKind.DELETE);
            sink.appendRow(added.typed(), CdcRowKind.INSERT);
            fragment = sink.finishWithMetadata();
        }
        var staged = IcebergFragmentParser.collectAllFragments(table, output, List.of(fragment));
        assertDeleteFilePartitions(table, base, staged.deleteFiles(), 2);
        var receipt = context(output, List.of(fragment), "binary-images", 0, 3);
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment), receipt);
        table.refresh();
        long published = table.currentSnapshot().snapshotId();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(base);
        assertThat(readBinary(table, published)).containsExactlyInAnyOrder(updated, retained, added);
        assertThat(readBinary(table, base)).containsExactlyInAnyOrderElementsOf(initial);
        new IcebergMetadata(coordinatorCatalog, CATALOG).finishDistributedWrite(
                SESSION, roundTrip(output), List.of(fragment), receipt);
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published);
        assertThat(readBinary(table, published)).containsExactlyInAnyOrder(updated, retained, added);
    }

    private static List<BinaryRow> readBinary(Table table, long snapshot) throws IOException {
        var result = new ArrayList<BinaryRow>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : records) {
                result.add(new BinaryRow(((Number) row.getField("id")).longValue(),
                        hex(row.getField("payload")), hex(row.getField("digest"))));
            }
        }
        return result;
    }

    private static String hex(Object raw) {
        if (raw == null) return null;
        if (raw instanceof byte[] bytes) return java.util.HexFormat.of().formatHex(bytes);
        var view = ((java.nio.ByteBuffer) raw).duplicate();
        byte[] bytes = new byte[view.remaining()];
        view.get(bytes);
        return java.util.HexFormat.of().formatHex(bytes);
    }

    private record BinaryRow(long id, String payloadHex, String digestHex) {
        TypedRow typed() {
            return TypedRow.builder().putLong("id", id).putRaw("payload", bytes(payloadHex))
                    .putRaw("digest", bytes(digestHex)).build();
        }
        private static byte[] bytes(String hex) {
            return hex == null ? null : java.util.HexFormat.of().parseHex(hex);
        }
    }

    private Table create(PartitionSpec spec) {
        return coordinatorCatalog.createTable(IDENTIFIER, SCHEMA, spec, Map.of("format-version", "2"));
    }

    private void append(List<Row> rows) {
        var handle = metadata.getTableHandle(SESSION, NAME);
        var output = metadata.beginInsert(SESSION, handle);
        byte[] fragment;
        try (var sink = worker.getPageSinkProvider().createPageSink(TX, SESSION, output)) {
            sink.appendPage(new Page(List.of("id", "region", "value"), rows.stream().map(Row::typed).toList()));
            fragment = sink.finishWithMetadata();
        }
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment));
    }

    private IcebergOutputTableHandle beginMerge() {
        return (IcebergOutputTableHandle) metadata.beginCdcMerge(SESSION, metadata.getTableHandle(SESSION, NAME));
    }

    private static IcebergOutputTableHandle roundTrip(IcebergOutputTableHandle output) {
        var codec = new IcebergOutputHandleCodec();
        return (IcebergOutputTableHandle) codec.deserialize(codec.codecVersion(), codec.serialize(output));
    }

    private byte[] stage(IcebergOutputTableHandle output, Mutation... changes) {
        try (var sink = worker.getPageSinkProvider().createCdcPageSink(TX, SESSION, output)) {
            for (Mutation change : changes) sink.appendRow(change.row().typed(), change.kind());
            return sink.finishWithMetadata();
        }
    }

    private static Mutation change(Row row, CdcRowKind kind) { return new Mutation(row, kind); }

    private static DistributedWriteCommitContext context(IcebergOutputTableHandle output, List<byte[]> fragments,
            String execution, long start, long end) {
        byte[] binding = IcebergCommitHandleFixtures.binding(output);
        var receipt = IcebergWriteReceiptFixtures.receipt();
        var journalSource = new CdcSourceCommitIdentity("stream", "owner",
                List.of(new CdcSourceCommitIdentity.OffsetRange("topic", 0, start, end)), Optional.empty(), Optional.empty(), Optional.empty());
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                execution, "cdc-tenant", CATALOG, NAME.toString(), output.writeMode(), output.baseSnapshotId(),
                binding, SESSION.getUser(), receipt, null, journalSource), fragments);
        return new DistributedWriteCommitContext(execution, "cdc-tenant", output.baseSnapshotId(),
                binding, fingerprint, SESSION.getUser(), receipt, null, journalSource);
    }

    private static void assertDeleteFilePartitions(Table table, long snapshot, List<DeleteFile> deleteFiles,
            int expectedPositions) throws IOException {
        Map<String, DataFile> original = new java.util.HashMap<>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) original.put(task.file().path().toString(), task.file().copy());
        }
        int total = 0;
        for (var delete : deleteFiles) {
            assertThat(delete.content()).isEqualTo(FileContent.POSITION_DELETES);
            try (var records = records(table, delete.path().toString(), DELETE_SCHEMA)) {
                for (var record : records) {
                    DataFile source = original.get(record.get(0).toString());
                    assertThat(source).isNotNull();
                    assertThat(delete.specId()).isEqualTo(source.specId());
                    assertThat(StructLikeWrapper.forType(table.spec().partitionType()).set(delete.partition()))
                            .isEqualTo(StructLikeWrapper.forType(table.spec().partitionType()).set(source.partition()));
                    assertThat(((Number) record.get(1)).longValue()).isBetween(0L, source.recordCount() - 1L);
                    total++;
                }
            }
        }
        assertThat(total).isEqualTo(expectedPositions);
    }

    // Independent physical oracle: the SDK chooses files/delete files; read raw Parquet
    // row positions and independently apply the file-matched position deletes.
    private static List<Row> read(Table table, long snapshot) throws IOException {
        List<Row> result = new ArrayList<>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) {
                Set<Long> deleted = new HashSet<>();
                for (var delete : task.deletes()) {
                    try (var records = records(table, delete.path().toString(), DELETE_SCHEMA)) {
                        for (var record : records) {
                            if (record.get(0).toString().equals(task.file().path().toString())) {
                                deleted.add(((Number) record.get(1)).longValue());
                                if (task.spec().isPartitioned()) {
                                    assertThat(StructLikeWrapper.forType(task.spec().partitionType()).set(delete.partition()))
                                            .isEqualTo(StructLikeWrapper.forType(task.spec().partitionType())
                                                    .set(task.file().partition()));
                                }
                            }
                        }
                    }
                }
                try (var records = records(table, task.file().path().toString(), SCHEMA)) {
                    long position = 0;
                    for (var record : records) {
                        var row = new Row(((Number) record.getField("id")).longValue(),
                                Objects.toString(record.getField("region"), null),
                                ((Number) record.getField("value")).intValue());
                        for (int i = 0; i < task.spec().fields().size(); i++) {
                            Object partitionValue = task.file().partition().get(i, Object.class);
                            switch (task.spec().fields().get(i).sourceId()) {
                                case 1 -> assertThat(partitionValue).isEqualTo(row.id());
                                case 2 -> assertThat(Objects.toString(partitionValue, null)).isEqualTo(row.region());
                                case 3 -> assertThat(partitionValue).isEqualTo(row.value());
                                default -> throw new AssertionError("unexpected partition source");
                            }
                        }
                        if (!deleted.contains(position)) result.add(row);
                        position++;
                    }
                }
            }
        }
        return result;
    }

    private static CloseableIterable<Record> records(Table table, String path, Schema schema) {
        return Parquet.read(table.io().newInputFile(path)).project(schema)
                .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(schema, fileSchema)).build();
    }

    private record Mutation(Row row, CdcRowKind kind) {}

    private record Row(long id, String region, int value) {
        TypedRow typed() {
            return TypedRow.builder().putLong("id", id).putString("region", region).putInt("value", value).build();
        }
    }
}
