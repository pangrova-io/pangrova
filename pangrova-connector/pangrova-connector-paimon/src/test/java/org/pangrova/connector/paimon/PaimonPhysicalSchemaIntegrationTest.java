package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.scan.PaimonPartitionExtractor;
import org.pangrova.connector.paimon.scan.PaimonDataFileExtractor;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Physical schema mapping is derived from actual SDK revisions and immutable field IDs. */
class PaimonPhysicalSchemaIntegrationTest {
    @TempDir
    Path directory;

    @Test
    void oldSingleFileMapsRenameAndNewSameNameByFieldIdWithExactTypePromotion() throws Exception {
        Options options = new Options();
        options.setString("warehouse", directory.toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            var id = Identifier.create("db", "evolved");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("label", DataTypes.STRING()).option("bucket", "1").option("bucket-key", "id")
                    .option("file.format", "lance").build(), false);
            var initial = (FileStoreTable) catalog.getTable(id);
            var builder = initial.newBatchWriteBuilder();
            try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
                writer.write(GenericRow.of(1, BinaryString.fromString("original")));
                commit.commit(writer.prepareCommit());
            }
            catalog.alterTable(id, List.of(SchemaChange.renameColumn("label", "renamed"),
                    SchemaChange.addColumn("label", DataTypes.STRING()),
                    SchemaChange.updateColumnType("id", DataTypes.BIGINT())), false);
            var current = (FileStoreTable) catalog.getTable(id);
            var split = (DataSplit) current.newReadBuilder().newScan().plan().splits().get(0);
            var physical = split.dataFiles().get(0);
            assertThat(physical.schemaId()).isZero();
            assertThat(current.schema().id()).isPositive();
            var mappings = new PaimonPartitionExtractor.SchemaEvolution(current);
            var evolution = mappings.forSource(physical.schemaId(), physical.fileFormat());
            assertThat(mappings.forSource(physical.schemaId(), physical.fileFormat())).isSameAs(evolution);
            assertThat(evolution.columnMappings()).filteredOn(mapping -> mapping.targetName().equals("renamed"))
                    .singleElement().satisfies(mapping -> {
                        assertThat(mapping.sourceName()).isEqualTo("label");
                        assertThat(mapping.sourceFieldId()).isEqualTo(mapping.targetFieldId());
                    });
            assertThat(evolution.columnMappings()).filteredOn(mapping -> mapping.targetName().equals("label"))
                    .singleElement().satisfies(mapping -> assertThat(mapping.sourceFieldId()).isEqualTo(-1));
            assertThat(evolution.typePromotions()).singleElement().satisfies(promotion -> {
                assertThat(promotion.columnName()).isEqualTo("id");
                assertThat(promotion.sourceType()).isEqualTo("INTEGER");
                assertThat(promotion.targetType()).isEqualTo("BIGINT");
            });
            var currentMapping = mappings.forSource(current.schema().id(), physical.fileFormat());
            assertThat(currentMapping.typePromotions()).isEmpty();
            assertThat(currentMapping.columnMappings()).allSatisfy(mapping -> {
                assertThat(mapping.sourceName()).isEqualTo(mapping.targetName());
                assertThat(mapping.sourceFieldId()).isEqualTo(mapping.targetFieldId());
            });
            var lsm = PaimonDataFileExtractor.extractLsmLevels(mappings, split).get(0).files().get(0);
            assertThat(lsm.columnMappings()).isEqualTo(evolution.columnMappings());
            assertThat(lsm.typePromotions()).isEqualTo(evolution.typePromotions());
        }
    }

    @Test
    void timePartitionsUseCanonicalMicrosecondsFromActualSdkRows() throws Exception {
        Options options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            var id = Identifier.create("db", "captures");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("capture_time", DataTypes.TIME(3)).partitionKeys("capture_time")
                    .option("bucket", "1").option("bucket-key", "id")
                    .option("file.format", "parquet").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            var expected = Map.of(1L, 0, 2L, 45_296_789, 3L, 86_399_999);
            var write = table.newBatchWriteBuilder();
            try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                    var writer = write.newWrite(); var commit = write.newCommit()) {
                writer.withIOManager(io);
                for (var row : expected.entrySet()) {
                    writer.write(GenericRow.of(row.getKey(), row.getValue()));
                }
                commit.commit(writer.prepareCommit());
            }
            var reopened = (FileStoreTable) catalog.getTable(id);
            var builder = reopened.newReadBuilder();
            var plan = builder.newScan().plan();
            var partitions = new HashSet<String>();
            for (var split : plan.splits()) {
                var data = (DataSplit) split;
                long micros = data.partition().getInt(0) * 1_000L;
                var values = PaimonPartitionExtractor.extractPartitionValues(data, reopened);
                assertThat(values).containsExactlyEntriesOf(Map.of("capture_time", Long.toString(micros)));
                partitions.add(values.get("capture_time"));
            }
            assertThat(partitions).containsExactlyInAnyOrder("0", "45296789000", "86399999000");
            try (var rows = builder.newRead().createReader(plan).toCloseableIterator()) {
                Map<Long, Integer> values = new HashMap<>();
                while (rows.hasNext()) {
                    var row = rows.next();
                    values.put(row.getLong(0), row.getInt(1));
                }
                assertThat(values).containsExactlyInAnyOrderEntriesOf(expected);
            }
        }
    }

    @Test
    void decimalPartitionsPreserveSignedUnscaledValuesAndScaleFromActualSdkRows() throws Exception {
        Options options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            var id = Identifier.create("db", "measurements");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("short_decimal", DataTypes.DECIMAL(12, 3))
                    .column("long_decimal", DataTypes.DECIMAL(38, 12))
                    .partitionKeys("short_decimal", "long_decimal")
                    .option("bucket", "1").option("bucket-key", "id")
                    .option("file.format", "parquet").build(), false);
            var shortValues = Map.of(1L, new BigDecimal("-123456789.012"),
                    2L, new BigDecimal("999999999.999"), 3L, new BigDecimal("0.000"));
            var longValues = Map.of(1L, new BigDecimal("-12345678901234567890123456.123456789012"),
                    2L, new BigDecimal("99999999999999999999999999.999999999999"),
                    3L, new BigDecimal("0.000000000001"));
            var table = (FileStoreTable) catalog.getTable(id);
            var write = table.newBatchWriteBuilder();
            try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                    var writer = write.newWrite(); var commit = write.newCommit()) {
                writer.withIOManager(io);
                for (var row : shortValues.entrySet()) {
                    writer.write(GenericRow.of(row.getKey(), Decimal.fromBigDecimal(row.getValue(), 12, 3),
                            Decimal.fromBigDecimal(longValues.get(row.getKey()), 38, 12)));
                }
                commit.commit(writer.prepareCommit());
            }
            var reopened = (FileStoreTable) catalog.getTable(id);
            var builder = reopened.newReadBuilder();
            var plan = builder.newScan().plan();
            var partitions = new HashSet<Map<String, String>>();
            for (var split : plan.splits()) {
                var data = (DataSplit) split;
                var shortValue = data.partition().getDecimal(0, 12, 3).toBigDecimal();
                var longValue = data.partition().getDecimal(1, 38, 12).toBigDecimal();
                var extracted = PaimonPartitionExtractor.extractPartitionValues(data, reopened);
                assertThat(extracted).containsExactlyInAnyOrderEntriesOf(Map.of(
                        "short_decimal", shortValue.toPlainString(), "long_decimal", longValue.toPlainString()));
                partitions.add(extracted);
            }
            assertThat(partitions).containsExactlyInAnyOrderElementsOf(shortValues.entrySet().stream()
                    .map(row -> Map.of("short_decimal", row.getValue().toPlainString(),
                            "long_decimal", longValues.get(row.getKey()).toPlainString())).toList());
            try (var rows = builder.newRead().createReader(plan).toCloseableIterator()) {
                Map<Long, BigDecimal> actualShort = new HashMap<>();
                Map<Long, BigDecimal> actualLong = new HashMap<>();
                while (rows.hasNext()) {
                    var row = rows.next();
                    actualShort.put(row.getLong(0), row.getDecimal(1, 12, 3).toBigDecimal());
                    actualLong.put(row.getLong(0), row.getDecimal(2, 38, 12).toBigDecimal());
                }
                assertThat(actualShort).containsExactlyInAnyOrderEntriesOf(shortValues);
                assertThat(actualLong).containsExactlyInAnyOrderEntriesOf(longValues);
            }
        }
    }

    @Test
    void lanceTimeColumnsRetainExactPhysicalMillisAcrossHistoricalFieldRename() throws Exception {
        Options options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            var id = Identifier.create("db", "lance_clock");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("capture_time", DataTypes.TIME(3)).option("bucket", "1").option("bucket-key", "id")
                    .option("file.format", "lance").build(), false);
            var initial = (FileStoreTable) catalog.getTable(id);
            var before = new LinkedHashMap<Long, Integer>();
            before.put(1L, 0);
            before.put(2L, 45_296_789);
            before.put(3L, null);
            writeTimeRows(initial, before);
            catalog.alterTable(id, List.of(SchemaChange.renameColumn("capture_time", "observed_time")), false);
            var current = (FileStoreTable) catalog.getTable(id);
            var after = Map.of(4L, 86_399_999, 5L, 1);
            writeTimeRows(current, after);
            var reopened = (FileStoreTable) catalog.getTable(id);
            var builder = reopened.newReadBuilder();
            var plan = builder.newScan().plan();
            var mappings = new PaimonPartitionExtractor.SchemaEvolution(reopened);
            var seenSchemas = new HashSet<Long>();
            for (var split : plan.splits()) {
                var data = (DataSplit) split;
                for (var file : data.dataFiles()) {
                    seenSchemas.add(file.schemaId());
                    assertThat(file.fileFormat()).isEqualTo("lance");
                    var source = mappings.forSource(file.schemaId(), file.fileFormat());
                    assertThat(source.typePromotions()).singleElement().satisfies(promotion -> {
                        assertThat(promotion.columnName()).isEqualTo("observed_time");
                        assertThat(promotion.sourceType()).isEqualTo("TIME(3)");
                        assertThat(promotion.targetType()).isEqualTo("TIME(6)");
                        assertThat(promotion.fieldId()).isEqualTo(reopened.rowType().getFields().get(1).id());
                    });
                    assertThat(source.columnMappings()).filteredOn(m -> m.targetName().equals("observed_time"))
                            .singleElement().satisfies(mapping -> {
                                assertThat(mapping.sourceName()).isEqualTo(file.schemaId() == initial.schema().id()
                                        ? "capture_time" : "observed_time");
                                assertThat(mapping.targetFieldId()).isEqualTo(mapping.sourceFieldId());
                            });
                    assertThat(mappings.forSource(file.schemaId(), file.fileFormat())).isSameAs(source);
                    // A distinct physical format must not inherit the Lance
                    // reader conversion (even at the same source schema ID).
                    assertThat(mappings.forSource(file.schemaId(), "parquet").typePromotions()).isEmpty();
                }
                assertThat(PaimonDataFileExtractor.extractLsmLevels(mappings, data)
                        .stream().flatMap(level -> level.files().stream()))
                        .allSatisfy(file -> assertThat(file.typePromotions()).hasSize(1));
            }
            assertThat(seenSchemas).containsExactlyInAnyOrder(initial.schema().id(), reopened.schema().id());
            // Execute ordinary public split planning as well as the SDK
            // metadata helper; the same declaration must reach the wire.
            try (var registry = new PaimonSplitRegistry()) {
                var metadata = new PaimonMetadata(catalog, "metadata", registry);
                var session = new ReadSession();
                metadata.beginQuery(session);
                var handle = metadata.getTableHandle(session, new SchemaTableName("db", "lance_clock"));
                var binding = metadata.bindRead(session, handle);
                var splits = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry)
                        .getBoundSplits(null, session, metadata, binding, DynamicFilter.ALL,
                                Constraint.EMPTY, SplitPlanningBudget.standard())
                        .getNextBatch(16).stream().map(PaimonSplit.class::cast).toList();
                assertThat(splits).hasSize(2).allSatisfy(split -> {
                    assertThat(split.typePromotions()).hasSize(1);
                    var wire = DataSplitProtoCodec.fileDetail(split.toDataSplit());
                    assertThat(wire.getSchemaEvolution().getTypePromotionsList())
                            .singleElement().satisfies(promotion -> {
                                assertThat(promotion.getColumnName()).isEqualTo("observed_time");
                                assertThat(promotion.getSourceType()).isEqualTo("TIME(3)");
                                assertThat(promotion.getTargetType()).isEqualTo("TIME(6)");
                            });
                    assertThat(wire.getPhysicalFileScan().getSchemaEvolution()).isEqualTo(wire.getSchemaEvolution());
                });
                metadata.validateReadBinding(session, binding);
            }
            var expected = new HashMap<>(before);
            expected.putAll(after);
            try (var rows = builder.newRead().createReader(plan).toCloseableIterator()) {
                var values = new HashMap<Long, Integer>();
                while (rows.hasNext()) {
                    var row = rows.next();
                    values.put(row.getLong(0), row.isNullAt(1) ? null : row.getInt(1));
                }
                assertThat(values).containsExactlyInAnyOrderEntriesOf(expected);
            }
        }
    }

    @Test
    void lanceTimePartitionsRetainExactPhysicalTypesForNullableAppendAndMergeFiles() throws Exception {
        Options options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            for (boolean primary : new boolean[] {false, true}) {
                String tableName = primary ? "partition_pk" : "partition_append";
                var id = Identifier.create("db", tableName);
                var schema = Schema.newBuilder().column("id", DataTypes.BIGINT())
                        .column("capture_time", DataTypes.TIME(3)).column("amount", DataTypes.BIGINT())
                        .partitionKeys("capture_time").option("bucket", "1").option("bucket-key", "id")
                        .option("file.format", "lance");
                if (primary) schema.primaryKey("capture_time", "id");
                catalog.createTable(id, schema.build(), false);
                var table = (FileStoreTable) catalog.getTable(id);
                if (primary) {
                    writePartitionRows(table, GenericRow.of(1L, 45_296_789, 10L),
                            GenericRow.of(2L, 45_296_789, 20L));
                    writePartitionRows(table, GenericRow.of(1L, 45_296_789, 30L),
                            GenericRow.of(3L, 45_296_789, 40L));
                } else {
                    writePartitionRows(table, GenericRow.of(1L, 45_296_789, 10L),
                            GenericRow.of(2L, null, 20L), GenericRow.of(3L, 0, 30L));
                    writePartitionRows(table, GenericRow.of(4L, null, 40L),
                            GenericRow.of(5L, 86_399_999, 50L));
                }
                var reopened = (FileStoreTable) catalog.getTable(id);
                try (var registry = new PaimonSplitRegistry()) {
                    var metadata = new PaimonMetadata(catalog, "metadata", registry);
                    var session = new ReadSession();
                    metadata.beginQuery(session);
                    var handle = metadata.getTableHandle(session, new SchemaTableName("db", tableName));
                    var binding = metadata.bindRead(session, handle);
                    var splits = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry)
                            .getBoundSplits(null, session, metadata, binding, DynamicFilter.ALL,
                                    Constraint.EMPTY, SplitPlanningBudget.standard())
                            .getNextBatch(16).stream().map(PaimonSplit.class::cast).toList();
                    assertThat(splits).hasSize(primary ? 1 : 5);
                    assertThat(splits).allSatisfy(split -> {
                        assertThat(split.needsMerge()).isEqualTo(primary);
                        var wire = DataSplitProtoCodec.fileDetail(split.toDataSplit());
                        assertThat(wire.getSchemaEvolution().getTypePromotionsList())
                                .singleElement().satisfies(promotion -> {
                                    assertThat(promotion.getColumnName()).isEqualTo("capture_time");
                                    assertThat(promotion.getSourceType()).isEqualTo("TIME(3)");
                                    assertThat(promotion.getTargetType()).isEqualTo("TIME(6)");
                                });
                        assertThat(wire.getPhysicalFileScan().getSchemaEvolution())
                                .isEqualTo(wire.getSchemaEvolution());
                        assertThat(wire.getPaimon().getLsmLevelsList().stream()
                                .flatMap(level -> level.getFilesList().stream()))
                                .hasSize(primary ? 2 : 1).allSatisfy(file ->
                                        assertThat(file.getScan().getSchemaEvolution()).isEqualTo(wire.getSchemaEvolution()));
                    });
                    if (primary) {
                        assertThat(splits.get(0).partitionValues())
                                .containsExactlyEntriesOf(Map.of("capture_time", "45296789000"));
                    } else {
                        assertThat(splits.stream().filter(split -> split.partitionValues().isEmpty())).hasSize(2);
                        assertThat(splits.stream().filter(split -> !split.partitionValues().isEmpty())
                                .map(split -> split.partitionValues().get("capture_time")))
                                .containsExactlyInAnyOrder("0", "45296789000", "86399999000");
                    }
                    metadata.validateReadBinding(session, binding);
                }
                var reader = reopened.newReadBuilder();
                var expected = primary ? Map.of(1L, "45296789:30", 2L, "45296789:20", 3L, "45296789:40")
                        : Map.of(1L, "45296789:10", 2L, "NULL:20", 3L, "0:30", 4L, "NULL:40", 5L, "86399999:50");
                try (var rows = reader.newRead().createReader(reader.newScan().plan()).toCloseableIterator()) {
                    var actual = new HashMap<Long, String>();
                    while (rows.hasNext()) {
                        var row = rows.next();
                        String millis = row.isNullAt(1) ? "NULL" : Integer.toString(row.getInt(1));
                        actual.put(row.getLong(0), millis + ":" + row.getLong(2));
                    }
                    assertThat(actual).containsExactlyInAnyOrderEntriesOf(expected);
                }
            }
        }
    }

    private void writePartitionRows(FileStoreTable table, GenericRow... rows) throws Exception {
        var write = table.newBatchWriteBuilder();
        try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                var writer = write.newWrite().withIOManager(io); var commit = write.newCommit()) {
            for (var row : rows) writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    @Test
    void localZonedParquetPartitionsUseExactEpochMicrosFromTheSdk() throws Exception {
        Options options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            var id = Identifier.create("db", "observations");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("observed", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)).partitionKeys("observed")
                    .option("bucket", "1").option("bucket-key", "id")
                    .option("file.format", "parquet").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            var expected = Map.of(1L, Instant.parse("1969-12-31T23:59:59.123456Z"),
                    2L, Instant.parse("2026-12-09T12:34:56.789123Z"));
            writePartitionRows(table, GenericRow.of(1L, Timestamp.fromInstant(expected.get(1L))),
                    GenericRow.of(2L, Timestamp.fromInstant(expected.get(2L))), GenericRow.of(3L, null));
            var current = (FileStoreTable) catalog.getTable(id);
            var read = current.newReadBuilder();
            var plan = read.newScan().plan();
            var exactValues = new HashSet<String>();
            for (var raw : plan.splits()) {
                var data = (DataSplit) raw;
                var values = PaimonPartitionExtractor.extractPartitionValues(data, current);
                if (data.partition().isNullAt(0)) {
                    assertThat(values).isEmpty();
                } else {
                    var instant = data.partition().getTimestamp(0, 6).toInstant();
                    var micros = Long.toString(instant.getEpochSecond() * 1_000_000 + instant.getNano() / 1_000);
                    assertThat(values).containsExactlyEntriesOf(Map.of("observed", micros));
                    exactValues.add(micros);
                }
            }
            assertThat(exactValues).containsExactlyInAnyOrder("-876544", "1796819696789123");
            try (var registry = new PaimonSplitRegistry()) {
                var metadata = new PaimonMetadata(catalog, "metadata", registry);
                var session = new ReadSession();
                metadata.beginQuery(session);
                var handle = metadata.getTableHandle(session, new SchemaTableName("db", "observations"));
                var binding = metadata.bindRead(session, handle);
                var splits = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry)
                        .getBoundSplits(null, session, metadata, binding, DynamicFilter.ALL,
                                Constraint.EMPTY, SplitPlanningBudget.standard())
                        .getNextBatch(16).stream().map(PaimonSplit.class::cast).toList();
                assertThat(splits).hasSize(3).allSatisfy(split -> {
                    assertThat(split.typePromotions()).isEmpty();
                    assertThat(split.toDataSplit().getPartitionValuesList()).hasSize(split.partitionValues().size());
                });
                assertThat(splits.stream().filter(split -> split.partitionValues().isEmpty())).hasSize(1);
                assertThat(splits.stream().filter(split -> !split.partitionValues().isEmpty())
                        .map(split -> split.partitionValues().get("observed")))
                        .containsExactlyInAnyOrderElementsOf(exactValues);
                metadata.validateReadBinding(session, binding);
            }
            try (var rows = read.newRead().createReader(plan).toCloseableIterator()) {
                var actual = new HashMap<Long, Instant>();
                while (rows.hasNext()) {
                    var row = rows.next();
                    actual.put(row.getLong(0), row.isNullAt(1) ? null : row.getTimestamp(1, 6).toInstant());
                }
                assertThat(actual).hasSize(3).containsAllEntriesOf(expected).containsEntry(3L, null);
            }
        }
    }

    private static final class ReadSession implements ConnectorSession, ConnectorQueryAuthority {
        @Override public String queryId() { return "lance-time-read"; }
        @Override public boolean isClosed() { return false; }
        @Override public void requireDrained() { throw new AssertionError("Read planning cannot claim cleanup"); }
        @Override public ConnectorQueryOperation enterOperation() { return () -> { }; }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
    }

    private void writeTimeRows(FileStoreTable table, Map<Long, Integer> rows) throws Exception {
        var write = table.newBatchWriteBuilder();
        try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                var writer = write.newWrite(); var commit = write.newCommit()) {
            writer.withIOManager(io);
            for (var row : rows.entrySet()) {
                writer.write(GenericRow.of(row.getKey(), row.getValue()));
            }
            commit.commit(writer.prepareCommit());
        }
    }

    @Test
    void timestampPartitionsAndLosslessPrecisionEvolutionUseActualSdkSchema() throws Exception {
        Options options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            verifyTimestampMetadata(catalog, directory.resolve("spill"));
        }
    }

    static void verifyTimestampMetadata(Catalog catalog, Path spill) throws Exception {
        catalog.createDatabase("db", false);
        var id = Identifier.create("db", "events");
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                .column("event_time", DataTypes.TIMESTAMP(6)).column("observed", DataTypes.TIMESTAMP(3))
                .partitionKeys("event_time").option("bucket", "1").option("bucket-key", "id")
                .option("file.format", "parquet").build(), false);
        var before = Timestamp.fromLocalDateTime(LocalDateTime.parse("1969-12-31T23:59:59.987654"));
        var after = Timestamp.fromLocalDateTime(LocalDateTime.parse("1970-01-01T00:00:00.123456"));
        var observed = Timestamp.fromLocalDateTime(LocalDateTime.parse("2026-12-09T10:08:07.123"));
        var precise = Timestamp.fromLocalDateTime(LocalDateTime.parse("2026-12-09T10:08:07.123456"));
        var initial = (FileStoreTable) catalog.getTable(id);
        var initialSchema = initial.schema().id();
        writeTimestamp(initial, spill, GenericRow.of(1, before, observed));
        catalog.alterTable(id, List.of(SchemaChange.updateColumnType("observed", DataTypes.TIMESTAMP(6))), false);
        var current = (FileStoreTable) catalog.getTable(id);
        assertThat(current.schema().id()).isGreaterThan(initialSchema);
        writeTimestamp(current, spill, GenericRow.of(2, after, precise));

        var reopened = (FileStoreTable) catalog.getTable(id);
        var mappings = new PaimonPartitionExtractor.SchemaEvolution(reopened);
        Map<String, Long> actual = new HashMap<>();
        var builder = reopened.newReadBuilder();
        var plan = builder.newScan().plan();
        for (var split : plan.splits()) {
            var data = (DataSplit) split;
            assertThat(data.dataFiles()).hasSize(1);
            var physicalSchema = data.dataFiles().get(0).schemaId();
            var partition = data.partition().getTimestamp(0, 6);
            var extracted = PaimonPartitionExtractor.extractPartitionValues(data, reopened);
            assertThat(extracted).containsExactlyEntriesOf(Map.of("event_time", Long.toString(partition.toMicros())));
            actual.put(extracted.get("event_time"), physicalSchema);
            var evolution = mappings.forSource(physicalSchema, data.dataFiles().get(0).fileFormat());
            assertThat(evolution.typePromotions()).isEmpty();
            assertThat(evolution.columnMappings()).allSatisfy(mapping ->
                    assertThat(mapping.sourceFieldId()).isEqualTo(mapping.targetFieldId()));
        }
        assertThat(actual).containsExactlyInAnyOrderEntriesOf(Map.of("-12346", initialSchema,
                "123456", reopened.schema().id()));
        try (var rows = builder.newRead().createReader(plan).toCloseableIterator()) {
            Map<Integer, LocalDateTime> values = new HashMap<>();
            while (rows.hasNext()) {
                var row = rows.next();
                values.put(row.getInt(0), row.getTimestamp(2, 6).toLocalDateTime());
            }
            assertThat(values).containsExactlyInAnyOrderEntriesOf(Map.of(1, observed.toLocalDateTime(),
                    2, precise.toLocalDateTime()));
        }
    }

    private static void writeTimestamp(FileStoreTable table, Path spill, GenericRow row) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var io = new IOManagerImpl(spill.toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(io);
            writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

}
