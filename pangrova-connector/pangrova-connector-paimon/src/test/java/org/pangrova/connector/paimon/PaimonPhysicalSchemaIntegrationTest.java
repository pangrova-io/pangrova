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

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.List;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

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
            var evolution = mappings.forSource(physical.schemaId());
            assertThat(mappings.forSource(physical.schemaId())).isSameAs(evolution);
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
            var currentMapping = mappings.forSource(current.schema().id());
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
            var evolution = mappings.forSource(physicalSchema);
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
