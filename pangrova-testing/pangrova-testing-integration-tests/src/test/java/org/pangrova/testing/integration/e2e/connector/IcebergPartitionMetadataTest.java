package org.pangrova.testing.integration.e2e.connector;

import java.util.List;
import java.util.UUID;
import java.time.Duration;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Real SQL/JNI manifest partition projection, including spec evolution. */
class IcebergPartitionMetadataTest extends SqlE2ETestBase {
    private static final String CATALOG = "partition_metadata";
    private String tableName;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(
                CATALOG, "default", icebergWarehouse().toString()));
    }

    @BeforeEach
    void uniqueTable() {
        tableName = "partition_" + UUID.randomUUID().toString().replace("-", "");
    }

    private String table() { return CATALOG + ".default." + tableName; }

    @AfterEach
    void physicalQueryOwnershipDrains() {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(queryManager.getActiveQueryIds()).isEmpty();
            assertThat(queryManager.getActiveQueryCount()).isZero();
        });
    }

    private void createAndInsert(int version) {
        sqlRunner.executeDdl("CREATE TABLE " + table()
                + " (id BIGINT, region VARCHAR) PARTITIONED BY (region)"
                + " TBLPROPERTIES ('format-version' = '" + version + "')");
        sqlRunner.execute("INSERT INTO " + table()
                + " VALUES (1, 'apac'), (2, 'apac'), (3, 'emea'), (4, NULL)");
    }

    @Test
    void groupsRealManifestPartitionStructsIncludingNull() {
        createAndInsert(2);
        var rows = sqlRunner.execute("SELECT f.\"partition\".region AS region,"
                + " SUM(record_count) AS records FROM " + table() + "$files f"
                + " GROUP BY f.\"partition\".region");
        assertThat(rows).hasSize(3);
        var totals = new java.util.HashMap<String, Long>();
        rows.forEach(row -> totals.put(row.getString("region"), row.getLong("records")));
        assertThat(totals).containsEntry("apac", 2L).containsEntry("emea", 1L).containsEntry(null, 1L);
    }

    @Test
    void fullFileProjectionRetainsStructIdentityAndNestedNullsThroughFlight() {
        createAndInsert(2);
        var rows = sqlRunner.execute("SELECT * FROM " + table() + "$files");
        assertThat(rows).hasSize(3);
        var regions = new java.util.HashSet<Object>();
        for (var row : rows) {
            assertThat(row.columnNames()).containsExactly(
                    "content", "file_path", "file_format", "spec_id", "partition",
                    "record_count", "file_size_in_bytes", "column_sizes", "value_counts", "null_value_counts",
                    "nan_value_counts", "lower_bounds", "upper_bounds", "key_metadata", "split_offsets",
                    "equality_ids", "sort_order_id", "first_row_id", "referenced_data_file",
                    "content_offset", "content_size_in_bytes", "readable_metrics");
            assertThat(row.getRaw("partition")).isInstanceOf(java.util.Map.class);
            var partition = (java.util.Map<?, ?>) row.getRaw("partition");
            assertThat(partition.size()).isEqualTo(1);
            assertThat(partition.containsKey("region")).isTrue();
            regions.add(partition.get("region"));
        }
        assertThat(regions).containsExactlyInAnyOrder("apac", "emea", null);

    }

    @Test
    void renamedFieldRetainsValueAndOldSpecHasNullForNewDimension() {
        createAndInsert(2);
        var iceberg = new HadoopTables(new Configuration()).load(
                icebergWarehouse().resolve("default").resolve(tableName).toString());
        iceberg.updateSpec().renameField("region", "market")
                .addField("id_bucket", Expressions.bucket("id", 16)).commit();
        var rows = sqlRunner.execute("SELECT f.\"partition\".market AS market,"
                + " f.\"partition\".id_bucket AS id_bucket, record_count FROM " + table() + "$files f");
        assertThat(rows).hasSize(3);
        assertThat(rows).allSatisfy(row -> assertThat(row.getInt("id_bucket")).isNull());
        assertThat(rows.stream().map(row -> row.getString("market")))
                .containsExactlyInAnyOrder("apac", "emea", null);
        assertThat(rows.stream().mapToLong(row -> row.getLong("record_count")).sum()).isEqualTo(4);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void nestedEntriesMatchSdkDataAndDeleteManifestProjections(int version) throws Exception {
        createAndInsert(version);
        var iceberg = new HadoopTables(new Configuration()).load(
                icebergWarehouse().resolve("default").resolve(tableName).toString());
        // The feature under test reads real SDK-written manifests; delete payload files are not scanned.
        var position = org.apache.iceberg.FileMetadata.deleteFileBuilder(iceberg.spec()).ofPositionDeletes()
                .withFileSizeInBytes(33).withRecordCount(1).withPartitionPath("region=apac");
        if (version == 3) {
            try (var tasks = iceberg.newScan().filter(Expressions.equal("region", "apac")).planFiles()) {
                position.withFormat(org.apache.iceberg.FileFormat.PUFFIN)
                        .withPath(iceberg.location() + "/data/position-delete.puffin")
                        .withReferencedDataFile(tasks.iterator().next().file().location())
                        .withContentOffset(4).withContentSizeInBytes(16);
            }
        } else {
            position.withPath(iceberg.location() + "/data/position-delete.parquet");
        }
        var equality = org.apache.iceberg.FileMetadata.deleteFileBuilder(iceberg.spec()).ofEqualityDeletes(1)
                .withPath(iceberg.location() + "/data/equality-delete.parquet").withFileSizeInBytes(44)
                .withRecordCount(2).withPartitionPath("region=emea")
                .withEncryptionKeyMetadata(java.nio.ByteBuffer.wrap(new byte[]{0, -1, 7}))
                .withMetrics(new org.apache.iceberg.Metrics(2L,
                        java.util.Map.of(1, 22L), java.util.Map.of(1, 2L), java.util.Map.of(1, 1L),
                        java.util.Map.of(), java.util.Map.of(1, longBound(-7)), java.util.Map.of(1, longBound(99))))
                .build();
        iceberg.newRowDelta().addDeletes(position.build()).addDeletes(equality).commit();
        assertFileRows(iceberg, org.apache.iceberg.MetadataTableType.ENTRIES, 5, java.util.Set.of(0, 1, 2));
        assertFileRows(iceberg, org.apache.iceberg.MetadataTableType.FILES, 5, java.util.Set.of(0, 1, 2));
    }

    @Test
    void readableMetricsUseSourceIdsAcrossRenameAndPrimitivePromotion() {
        sqlRunner.executeDdl("CREATE TABLE " + table()
                + " (old_id INTEGER, reading FLOAT) TBLPROPERTIES ('format-version' = '2')");
        var iceberg = new HadoopTables(new Configuration()).load(
                icebergWarehouse().resolve("default").resolve(tableName).toString());
        var intType = org.apache.iceberg.types.Types.IntegerType.get();
        var floatType = org.apache.iceberg.types.Types.FloatType.get();
        var bounds = java.util.Map.of(
                1, org.apache.iceberg.types.Conversions.toByteBuffer(intType, -7),
                2, org.apache.iceberg.types.Conversions.toByteBuffer(floatType, 1.25f));
        var file = org.apache.iceberg.DataFiles.builder(iceberg.spec())
                .withPath(iceberg.location() + "/data/metrics.parquet").withFileSizeInBytes(100).withRecordCount(1)
                .withMetrics(new org.apache.iceberg.Metrics(1L, null, java.util.Map.of(1, 1L, 2, 1L),
                        null, null, bounds, bounds)).build();
        iceberg.newAppend().appendFile(file).commit();
        iceberg.updateSchema().renameColumn("old_id", "new_id")
                .updateColumn("old_id", org.apache.iceberg.types.Types.LongType.get())
                .updateColumn("reading", org.apache.iceberg.types.Types.DoubleType.get())
                .addColumn("missing", org.apache.iceberg.types.Types.StringType.get()).commit();
        for (String selector : List.of("files", "entries")) {
            var rows = sqlRunner.execute("SELECT * FROM " + table() + "$" + selector);
            assertThat(rows).singleElement().satisfies(row -> {
                var metrics = (java.util.Map<?, ?>) row.getRaw("readable_metrics");
                assertThat(metrics.containsKey("old_id")).isFalse();
                var renamed = (java.util.Map<?, ?>) metrics.get("new_id");
                assertThat(renamed.get("lower_bound")).isEqualTo(-7L);
                assertThat(renamed.get("value_count")).isEqualTo(1L);
                var reading = (java.util.Map<?, ?>) metrics.get("reading");
                assertThat(reading.get("upper_bound")).isEqualTo(1.25d);
                var missing = (java.util.Map<?, ?>) metrics.get("missing");
                assertThat(missing.values()).allMatch(java.util.Objects::isNull);
            });
        }
    }

    @Test
    void readableMetricsMatchOfficialPrimitiveBoundsAcrossFlight() throws Exception {
        sqlRunner.executeDdl("CREATE TABLE " + table() + " (id BIGINT) TBLPROPERTIES ('format-version' = '3')");
        var iceberg = new HadoopTables(new Configuration()).load(
                icebergWarehouse().resolve("default").resolve(tableName).toString());
        record Sample(String name, org.apache.iceberg.types.Type type, Object value) {}
        var samples = List.of(
                new Sample("flag", Types.BooleanType.get(), true),
                new Sample("count32", Types.IntegerType.get(), -3),
                new Sample("weight", Types.FloatType.get(), -1.5f),
                new Sample("weight64", Types.DoubleType.get(), 2.25d),
                new Sample("day_value", Types.DateType.get(), -1),
                new Sample("clock_value", Types.TimeType.get(), 35_123_456_789L),
                new Sample("event_time", Types.TimestampType.withoutZone(), -123L),
                new Sample("instant_value", Types.TimestampType.withZone(), -1L),
                new Sample("nano_time", Types.TimestampNanoType.withoutZone(), -123_456_789L),
                new Sample("text_value", Types.StringType.get(), "冰山"),
                new Sample("uuid_value", Types.UUIDType.get(), java.util.UUID.fromString(
                        "88112233-4455-6677-8899-aabbccddeeff")),
                new Sample("bytes_value", Types.BinaryType.get(), java.nio.ByteBuffer.wrap(new byte[]{0, -1, 1})),
                new Sample("fixed_value", Types.FixedType.ofLength(3), java.nio.ByteBuffer.wrap(new byte[]{0, -1, 1})),
                new Sample("amount", Types.DecimalType.of(9, 2), new java.math.BigDecimal("-12.34")),
                new Sample("large_amount", Types.DecimalType.of(38, 4),
                        new java.math.BigDecimal("123456789012345678901234567890.9876")));
        var update = iceberg.updateSchema();
        samples.forEach(sample -> update.addColumn(sample.name(), sample.type()));
        update.commit();
        var bounds = new java.util.HashMap<Integer, java.nio.ByteBuffer>();
        samples.forEach(sample -> bounds.put(iceberg.schema().findField(sample.name()).fieldId(),
                org.apache.iceberg.types.Conversions.toByteBuffer(sample.type(), sample.value())));
        var file = org.apache.iceberg.DataFiles.builder(iceberg.spec())
                .withPath(iceberg.location() + "/data/all-types.parquet").withFileSizeInBytes(200).withRecordCount(1)
                .withMetrics(new org.apache.iceberg.Metrics(1L, null, null, null, null, bounds, bounds)).build();
        iceberg.newAppend().appendFile(file).commit();
        assertFileRows(iceberg, org.apache.iceberg.MetadataTableType.FILES, 1, java.util.Set.of(0));
        assertFileRows(iceberg, org.apache.iceberg.MetadataTableType.ENTRIES, 1, java.util.Set.of(0));
    }

    @Test
    void geospatialManifestRowsAllowPhysicalProjectionAndRejectWholeMetrics() {
        sqlRunner.executeDdl("CREATE TABLE " + table() + " (id BIGINT) TBLPROPERTIES ('format-version' = '3')");
        var iceberg = new HadoopTables(new Configuration()).load(
                icebergWarehouse().resolve("default").resolve(tableName).toString());
        iceberg.updateSchema().addColumn("geom", Types.GeometryType.crs84())
                .addColumn("geog", Types.GeographyType.crs84()).commit();
        String path = iceberg.location() + "/data/geospatial.parquet";
        iceberg.newAppend().appendFile(org.apache.iceberg.DataFiles.builder(iceberg.spec())
                .withPath(path).withFileSizeInBytes(100).withRecordCount(7).build()).commit();
        for (String selector : List.of("files", "entries")) {
            String from = " FROM " + table() + "$" + selector + " f";
            String file = selector.equals("files") ? "f." : "f.data_file.";
            var row = sqlRunner.execute("SELECT " + file + "file_path AS location, "
                    + file + "record_count AS n" + from).get(0);
            assertThat(row.getString("location")).isEqualTo(path);
            assertThat(row.getLong("n")).isEqualTo(7);
            assertThatThrownBy(() -> sqlRunner.execute("SELECT readable_metrics" + from))
                    .hasStackTraceContaining("GeospatialBound");
            assertThatThrownBy(() -> sqlRunner.execute("SELECT readable_metrics AS metrics" + from))
                    .hasStackTraceContaining("GeospatialBound");
            assertThatThrownBy(() -> sqlRunner.execute("SELECT *" + from))
                    .hasStackTraceContaining("GeospatialBound");
        }
    }

    private void assertFileRows(org.apache.iceberg.Table iceberg,
            org.apache.iceberg.MetadataTableType metadataType, int rowCount,
            java.util.Set<Integer> expectedContents) throws Exception {
        var sdk = org.apache.iceberg.MetadataTableUtils.createMetadataTableInstance(iceberg, metadataType);
        var columns = sdk.schema().columns().stream().map(org.apache.iceberg.types.Types.NestedField::name)
                .toList();
        var schema = sdk.schema().select(columns);
        var expected = new java.util.HashMap<String, Object>();
        try (var tasks = sdk.newScan().select(columns).planFiles()) {
            for (var task : tasks) {
                try (var values = ((org.apache.iceberg.DataTask) task).rows()) {
                    for (var value : values) {
                        var row = (java.util.Map<?, ?>) sdkValue(schema.asStruct(), value);
                        var file = metadataType == org.apache.iceberg.MetadataTableType.ENTRIES
                                ? (java.util.Map<?, ?>) row.get("data_file") : row;
                        expected.put(file.get("file_path").toString(), row);
                    }
                }
            }
        }
        var actual = sqlRunner.execute("SELECT * FROM " + table() + "$"
                + metadataType.name().toLowerCase(java.util.Locale.ROOT));
        assertThat(actual).hasSize(rowCount);
        var contents = new java.util.HashSet<Object>();
        for (var row : actual) {
            var fields = new java.util.LinkedHashMap<String, Object>();
            row.columnNames().forEach(name -> fields.put(name, normalizeBinary(row.getRaw(name))));
            var file = metadataType == org.apache.iceberg.MetadataTableType.ENTRIES
                    ? (java.util.Map<?, ?>) fields.get("data_file") : fields;
            contents.add(file.get("content"));
            assertThat(fields).isEqualTo(expected.remove(file.get("file_path").toString()));
        }
        assertThat(contents).isEqualTo(expectedContents);
        assertThat(expected).isEmpty();
    }

    private static java.nio.ByteBuffer longBound(long value) {
        return org.apache.iceberg.types.Conversions.toByteBuffer(org.apache.iceberg.types.Types.LongType.get(), value);
    }

    private static Object normalizeBinary(Object value) {
        if (value instanceof byte[] bytes) return java.nio.ByteBuffer.wrap(bytes);
        if (value instanceof java.util.Map<?, ?> map) {
            var copy = new java.util.LinkedHashMap<Object, Object>();
            map.forEach((key, item) -> copy.put(key, normalizeBinary(item)));
            return copy;
        }
        return value;
    }

    private static Object sdkValue(org.apache.iceberg.types.Type type, Object value) {
        if (value == null) return null;
        return switch (type.typeId()) {
            case STRUCT -> {
                var fields = type.asStructType().fields();
                var struct = (org.apache.iceberg.StructLike) value;
                var values = new java.util.LinkedHashMap<String, Object>();
                for (int i = 0; i < fields.size(); i++) {
                    var field = fields.get(i);
                    values.put(field.name(), sdkValue(field.type(), struct.get(i, Object.class)));
                }
                yield values;
            }
            case LIST -> ((java.util.List<?>) value).stream()
                    .map(item -> sdkValue(type.asListType().elementType(), item)).toList();
            case MAP -> {
                var values = new java.util.LinkedHashMap<Object, Object>();
                ((java.util.Map<?, ?>) value).forEach((key, item) -> values.put(
                        sdkValue(type.asMapType().keyType(), key), sdkValue(type.asMapType().valueType(), item)));
                yield values;
            }
            case DATE -> java.time.LocalDate.ofEpochDay((Integer) value);
            case TIME -> java.time.LocalTime.ofNanoOfDay((Long) value * 1_000);
            case TIMESTAMP, TIMESTAMP_NANO -> {
                long units = type.typeId() == org.apache.iceberg.types.Type.TypeID.TIMESTAMP ? 1_000_000 : 1_000_000_000;
                long ticks = (Long) value;
                yield java.time.LocalDateTime.ofInstant(java.time.Instant.ofEpochSecond(
                        Math.floorDiv(ticks, units), Math.floorMod(ticks, units) * (1_000_000_000L / units)),
                        java.time.ZoneOffset.UTC);
            }
            case STRING -> value.toString();
            default -> value;
        };
    }
}
