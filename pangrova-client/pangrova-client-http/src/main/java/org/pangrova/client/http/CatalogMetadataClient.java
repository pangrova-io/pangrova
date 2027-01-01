package org.pangrova.client.http;

import org.pangrova.client.http.catalog.enums.CatalogFileStorage;
import org.pangrova.client.http.catalog.enums.CatalogVolumeType;
import org.pangrova.client.http.catalog.enums.CatalogStageType;
import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.metadata.MetadataNamePattern;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.transport.client.ResultCursor;
import org.pangrova.filesystem.api.profile.StorageLocationUri;

import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Native SQL catalog metadata, shared across all connectors; no separate catalog transport or provider routing. */
public final class CatalogMetadataClient {
    public static final int MAX_SCHEMA_NAMES = 4096;
    public static final int MAX_SCHEMA_BYTES = 16 * 1024 * 1024;
    // DESCRIBE emits the exact FILE row display name proven by FileColumnDeclaration's FILE_SIGNATURE.
    private static final String FILE_ROW_DECLARATION = "ROW(uri VARCHAR,mime_type VARCHAR,size BIGINT,checksum VARCHAR,"
            + "created_at TIMESTAMP)";
    private static final List<CatalogMetadataPlan.Field> CATALOG = List.of(textField("catalog_name"));
    private static final List<CatalogMetadataPlan.Field> SCHEMA = List.of(textField("schema_name"));
    private static final List<CatalogMetadataPlan.Field> TABLE = List.of(textField("table_name"));
    private static final List<CatalogMetadataPlan.Field> COLUMN =
            List.of(textField("column_name"), textField("data_type"));
    private static final List<CatalogMetadataPlan.Field> EXTENDED_COLUMN =
            List.of(textField("column_name"), textField("data_type"), textField("file_storage"),
                    textField("write_default"));
    private static final List<CatalogMetadataPlan.Field> CATALOG_DESCRIPTION =
            List.of(textField("catalog_name"), textField("catalog_type"), textField("provider"),
                    textField("catalog_state"), new CatalogMetadataPlan.Field("revision", Types.BIGINT));

    private static final List<CatalogMetadataPlan.Field> VIEW = List.of(textField("view_name"));
    private static final List<CatalogMetadataPlan.Field> STAGE = List.of(textField("name"), textField("type"),
            textField("url"), textField("storage_profile"), new CatalogMetadataPlan.Field("directory_enabled",
                    Types.BOOLEAN), textField("comment"), textField("owner"));
    private static final List<CatalogMetadataPlan.Field> VOLUME = List.of(textField("name"), textField("type"),
            textField("storage_profile"), textField("location"), textField("comment"), textField("owner"));
    private static final List<CatalogMetadataPlan.Field> TABLE_CONTROL = List.of(
            textField("catalog_name"), textField("schema_name"), textField("table_name"), textField("ownership_mode"),
            textField("state"), textField("table_id"), textField("format"), textField("format_table_uuid"),
            textField("version_token"), bigintField("metadata_revision"), textField("provenance"),
            textField("updated_at"), bigintField("stats_version"), bigintField("stats_row_count"),
            bigintField("stats_data_size"), textField("stats_computed_at"));

    private static final List<CatalogMetadataPlan.Field> STREAM = List.of(
            textField("stream_name"), textField("tenant_id"), textField("state"), textField("target_table"),
            textField("source_format"), textField("created_at"));
    private static final List<CatalogMetadataPlan.Field> STREAM_DESCRIPTION = java.util.stream.Stream.concat(
            STREAM.stream(), java.util.stream.Stream.of(textField("source_provider"), textField("updated_at"),
                    textField("target_kind"), textField("event_worker_capacity")))
            .toList();
    private static final List<CatalogMetadataPlan.Field> INDEX = List.of(
            textField("index_name"), textField("index_type"), textField("columns"), textField("state"),
            textField("stale_reason"), textField("created_at"), textField("algorithm"), textField("metric"),
            textField("index_id"), new CatalogMetadataPlan.Field("generation", Types.INTEGER),
            textField("build_snapshot_id"), textField("last_indexed_snapshot_id"), textField("updated_at"));

    private static final List<CatalogMetadataPlan.Field> INDEX_STATUS = java.util.stream.Stream.concat(
            INDEX.stream(), java.util.stream.Stream.of(textField("current_snapshot_id"),
                    new CatalogMetadataPlan.Field("publication_generation", Types.INTEGER),
                    textField("publication_snapshot_id"), textField("published_at"), textField("freshness_status"),
                    textField("coverage_status"), bigintField("published_source_objects"), bigintField("current_files"),
                    bigintField("covered_files"), new CatalogMetadataPlan.Field("coverage_ratio", Types.DOUBLE)))
            .toList();

    private static final List<CatalogMetadataPlan.Field> MATERIALIZATION = List.of(
            textField("name"), textField("tenant_id"), textField("kind"), textField("state"),
            bigintField("object_revision"), bigintField("definition_revision"), textField("definer"),
            textField("security_mode"), textField("requested_refresh_mode"),
            textField("requested_incremental_strategy"),
            textField("active_attempt_id"), textField("active_attempt_state"), textField("active_attempt_trigger"),
            textField("effective_refresh_kind"), bigintField("active_attempt_definition_revision"),
            bigintField("active_attempt_base_object_revision"),
            new CatalogMetadataPlan.Field("active_attempt_matches_current_revision", Types.BOOLEAN),
            textField("published_generation"), bigintField("published_definition_revision"),
            textField("published_refresh_kind"), textField("published_table"), textField("published_at"),
            new CatalogMetadataPlan.Field("published_readable", Types.BOOLEAN), textField("source_freshness"),
            textField("source_observed_at"), textField("schedule_state"), bigintField("schedule_version"),
            textField("target_lag"), textField("next_due_at"), textField("last_success_at"),
            new CatalogMetadataPlan.Field("consecutive_failures", Types.INTEGER), textField("created_at"),
            textField("updated_at"));

    private static final List<CatalogMetadataPlan.Field> SEMANTIC_VIEW = List.of(
            textField("catalog_name"), textField("schema_name"), textField("view_name"),
            bigintField("version"), new CatalogMetadataPlan.Field("active", Types.BOOLEAN),
            bigintField("active_version"), bigintField("publication_epoch"), textField("validation_state"),
            textField("owner"), textField("created_at"));

    private static final List<CatalogMetadataPlan.Field> EMBEDDING_MODEL = List.of(
            textField("name"), textField("provider"), textField("endpoint"),
            new CatalogMetadataPlan.Field("dimension", Types.INTEGER),
            new CatalogMetadataPlan.Field("max_batch_size", Types.INTEGER),
            new CatalogMetadataPlan.Field("version", Types.INTEGER),
            textField("deployment_version"), textField("deployment_signature_sha256"));

    private static final List<CatalogMetadataPlan.Field> STORAGE_PROFILE = List.of(
            textField("name"), textField("type"), textField("bucket"), textField("region"), textField("endpoint"));

    private static final List<CatalogMetadataPlan.Field> STAGE_DESCRIPTION = withTimestamps(STAGE);
    private static final List<CatalogMetadataPlan.Field> VOLUME_DESCRIPTION = withTimestamps(VOLUME);

    private final QueryClient client;

    CatalogMetadataClient(QueryClient client) {
        this.client = Objects.requireNonNull(client, "Query transport owner");
    }

    public CatalogMetadataCursor<String> listCatalogs(Duration timeout) {
        return listCatalogs(new QueryObservation(timeout));
    }

    /** Lists catalogs within a caller-owned shared observation budget. */
    public CatalogMetadataCursor<String> listCatalogs(QueryObservation observation) {
        return open(plan("SHOW CATALOGS", CATALOG, row -> text(row, 0), ignored -> true), observation);
    }

    public CatalogMetadataCursor<String> listSchemas(String catalog, String pattern, Duration timeout) {
        return listSchemas(catalog, pattern, new QueryObservation(timeout));
    }

    /** Lists schemas without extending the caller's original observation budget. */
    public CatalogMetadataCursor<String> listSchemas(String catalog, String pattern, QueryObservation observation) {
        return schemas(catalog, MetadataNamePattern.compile(pattern), observation);
    }

    private CatalogMetadataCursor<String> schemas(String catalog, MetadataNamePattern pattern,
            QueryObservation observation) {
        return open(plan("SHOW SCHEMAS IN " + identifier(catalog), SCHEMA, row -> text(row, 0),
                pattern::matches), observation);
    }

    /** A catalog or exact catalog/schema list; patterns use standard case-sensitive JDBC metadata semantics. */
    public CatalogTableCursor listTables(List<String> namespace, String schemaPattern, String tablePattern,
            Duration timeout) {
        return listTables(namespace, new TableScanOptions(schemaPattern, tablePattern, MAX_SCHEMA_NAMES,
                MAX_SCHEMA_BYTES, timeout));
    }

    /** Traverses tables using the same budget as preceding and following metadata queries. */
    public CatalogTableCursor listTables(List<String> namespace, String schemaPattern, String tablePattern,
            QueryObservation observation) {
        return scanTables(namespace, schemaPattern, tablePattern, MAX_SCHEMA_NAMES, MAX_SCHEMA_BYTES, observation);
    }

    /** The catalog-wide manifest is bounded and fully drained before issuing any table query. */
    public CatalogTableCursor listTables(List<String> namespace, TableScanOptions options) {
        Objects.requireNonNull(options, "Table scan options");
        return scanTables(namespace, options.schemaPattern(), options.tablePattern(), options.maxSchemas(),
                options.maxSchemaBytes(), new QueryObservation(options.timeout()));
    }

    private CatalogTableCursor scanTables(List<String> namespace, String schemaPattern, String tablePattern,
            int maxSchemas, int maxSchemaBytes, QueryObservation observation) {
        Objects.requireNonNull(observation, "Catalog observation");
        var names = List.copyOf(namespace);
        if (names.isEmpty() || names.size() > 2) throw new IllegalArgumentException("Expected catalog or schema");
        names.forEach(CatalogMetadataClient::identifier);
        var schemas = MetadataNamePattern.compile(schemaPattern);
        var tables = MetadataNamePattern.compile(tablePattern);
        String catalog = names.get(0);
        Function<String, CatalogMetadataCursor<MetadataTableIdentifier>> openTables =
                schema -> tables(catalog, schema, tables, observation);
        if (names.size() == 2) {
            String schema = names.get(1);
            return new CatalogTableCursor(schemas.matches(schema) ? List.of(schema) : List.of(), openTables);
        }
        var manifest = new LinkedHashSet<String>();
        long bytes = 0;
        try (var scan = schemas(catalog, schemas, observation)) {
            while (scan.next()) {
                String schema = scan.row();
                if (manifest.contains(schema)) continue;
                bytes += schema.getBytes(StandardCharsets.UTF_8).length;
                if (manifest.size() >= maxSchemas || bytes > maxSchemaBytes) {
                    throw new PangrovaClientException("CATALOG_SCHEMA_MANIFEST_LIMIT",
                            "Catalog schema manifest exceeds its explicit bound; select an exact schema", null);
                }
                manifest.add(schema);
            }
            scan.awaitDrained();
        }
        return new CatalogTableCursor(List.copyOf(manifest), openTables);
    }

    public record TableScanOptions(String schemaPattern, String tablePattern, int maxSchemas, int maxSchemaBytes,
            Duration timeout) {
        public TableScanOptions {
            if (maxSchemas < 1 || maxSchemas > MAX_SCHEMA_NAMES || maxSchemaBytes < 1
                    || maxSchemaBytes > MAX_SCHEMA_BYTES) {
                throw new IllegalArgumentException("Invalid catalog schema manifest bounds");
            }
            Objects.requireNonNull(timeout, "Catalog table scan timeout");
        }
    }

    private CatalogMetadataCursor<MetadataTableIdentifier> tables(String catalog, String schema,
            MetadataNamePattern pattern, QueryObservation observation) {
        var namespace = List.of(catalog, schema);
        return open(plan("SHOW TABLES IN " + qualified(namespace), TABLE,
                row -> new MetadataTableIdentifier(namespace, text(row, 0)),
                row -> pattern.matches(row.name())), observation);
    }

    public CatalogMetadataCursor<ColumnDescription> describeTable(MetadataTableIdentifier table, Duration timeout) {
        return describeTable(table, new QueryObservation(timeout));
    }

    /** Describes the complete ordered columns within a shared observation budget. */
    public CatalogMetadataCursor<ColumnDescription> describeTable(MetadataTableIdentifier table,
            QueryObservation observation) {
        return columns(table, null, observation);
    }

    /** Streams actual table columns filtered by the existing JDBC metadata pattern semantics. */
    public CatalogMetadataCursor<ColumnDescription> listColumns(MetadataTableIdentifier table, String pattern,
            Duration timeout) {
        return columns(table, pattern, new QueryObservation(timeout));
    }

    private CatalogMetadataCursor<ColumnDescription> columns(MetadataTableIdentifier table, String pattern,
            QueryObservation observation) {
        var names = MetadataNamePattern.compile(pattern);
        return open(plan("DESCRIBE TABLE " + tableName(table), COLUMN,
                row -> new ColumnDescription(text(row, 0), text(row, 1)), row -> names.matches(row.columnName())),
                observation);
    }

    public CatalogMetadataCursor<ExtendedColumnDescription> describeTableExtended(MetadataTableIdentifier table,
            Duration timeout) {
        return open(plan("DESCRIBE TABLE " + tableName(table) + " EXTENDED", EXTENDED_COLUMN,
                CatalogMetadataClient::extendedColumn, ignored -> true), new QueryObservation(timeout));
    }

    public CatalogMetadataCursor<CatalogDescription> describeCatalog(String catalog, Duration timeout) {
        return open(plan("DESCRIBE CATALOG " + identifier(catalog), CATALOG_DESCRIPTION,
                row -> catalogDescription(catalog, row),
                ignored -> true), new QueryObservation(timeout));
    }

    public CatalogMetadataCursor<String> listViews(List<String> namespace, Duration timeout) {
        return open(plan("SHOW VIEWS FROM " + schemaName(namespace), VIEW, row -> text(row, 0), ignored -> true),
                new QueryObservation(timeout));
    }

    public CatalogMetadataCursor<StageInfo> listStages(List<String> namespace, Duration timeout) {
        return open(plan("SHOW STAGES IN " + schemaName(namespace), STAGE,
                CatalogMetadataClient::stageInfo, ignored -> true), new QueryObservation(timeout));
    }

    public CatalogMetadataCursor<VolumeInfo> listVolumes(List<String> namespace, Duration timeout) {
        return open(plan("SHOW VOLUMES FROM " + schemaName(namespace), VOLUME,
                CatalogMetadataClient::volumeInfo, ignored -> true), new QueryObservation(timeout));
    }

    public CatalogMetadataCursor<FileSpaceDescription<StageInfo>> describeStage(List<String> namespace,
            String name, Duration timeout) {
        return open(plan("DESCRIBE STAGE " + schemaName(namespace) + "." + identifier(name), STAGE_DESCRIPTION,
                row -> describeFileSpace(name, stageInfo(row), row, STAGE.size()), ignored -> true),
                new QueryObservation(timeout));
    }

    public CatalogMetadataCursor<FileSpaceDescription<VolumeInfo>> describeVolume(List<String> namespace,
            String name, Duration timeout) {
        return open(plan("DESCRIBE VOLUME " + schemaName(namespace) + "." + identifier(name), VOLUME_DESCRIPTION,
                row -> describeFileSpace(name, volumeInfo(row), row, VOLUME.size()), ignored -> true),
                new QueryObservation(timeout));
    }

    /** Actual connector-native snapshots; the format may reject an unsupported metadata relation. */
    public CatalogMetadataCursor<CatalogMetadataRow> listSnapshots(MetadataTableIdentifier table, Duration timeout) {
        return connectorMetadata("SHOW SNAPSHOTS FROM ", table, timeout);
    }

    public CatalogMetadataCursor<CatalogMetadataRow> listDataFiles(MetadataTableIdentifier table, Duration timeout) {
        return connectorMetadata("SHOW FILES FROM ", table, timeout);
    }

    public CatalogMetadataCursor<CatalogMetadataRow> listManifests(MetadataTableIdentifier table, Duration timeout) {
        return connectorMetadata("SHOW MANIFESTS FROM ", table, timeout);
    }

    public CatalogMetadataCursor<CatalogMetadataRow> listPartitions(MetadataTableIdentifier table, Duration timeout) {
        return connectorMetadata("SHOW PARTITIONS FROM ", table, timeout);
    }

    /** The stable Pangrova table control schema, retaining native nulls and numeric statistics sentinels. */
    public CatalogMetadataCursor<CatalogMetadataRow> listTableControls(List<String> namespace, Duration timeout) {
        var scope = List.copyOf(namespace);
        String sql = "SHOW TABLE CONTROLS FROM " + schemaName(scope);
        return fixedMetadata(sql, TABLE_CONTROL,
                row -> scope.get(0).equals(row.value(0)) && scope.get(1).equals(row.value(1))
                        && row.value(2) instanceof String table && !table.isEmpty(), timeout);
    }

    /** Tenant-visible public stream metadata, not provider configuration or private runtime diagnostics. */
    public CatalogMetadataCursor<CatalogMetadataRow> listStreams(Duration timeout) {
        return fixedMetadata("SHOW STREAMS", STREAM, ignored -> true, timeout);
    }

    public CatalogMetadataCursor<CatalogMetadataRow> describeStream(String name, Duration timeout) {
        return fixedMetadata("DESCRIBE STREAM " + identifier(name), STREAM_DESCRIPTION,
                row -> name.equals(row.value(0)), timeout);
    }

    /** Visible storage profile metadata from the existing SQL listing, including native SQL nulls. */
    public CatalogMetadataCursor<CatalogMetadataRow> listStorageProfiles(Duration timeout) {
        return fixedMetadata("SHOW STORAGE PROFILES", STORAGE_PROFILE, ignored -> true, timeout);
    }

    /** Visible Semantic View versions in the session namespace, retaining SQL nulls. */
    public CatalogMetadataCursor<CatalogMetadataRow> listSemanticViews(Duration timeout) {
        return fixedMetadata("SHOW SEMANTIC VIEWS", SEMANTIC_VIEW, ignored -> true, timeout);
    }

    /** Visible Semantic View versions in one schema or a catalog-qualified schema. */
    public CatalogMetadataCursor<CatalogMetadataRow> listSemanticViews(List<String> namespace, Duration timeout) {
        var scope = List.copyOf(namespace);
        if (scope.size() != 1 && scope.size() != 2) {
            throw new IllegalArgumentException("Expected schema or catalog and schema");
        }
        return fixedMetadata("SHOW SEMANTIC VIEWS FROM " + qualified(scope), SEMANTIC_VIEW,
                ignored -> true, timeout);
    }

    /** The existing public embedding model listing with exact integer and text fields. */
    public CatalogMetadataCursor<CatalogMetadataRow> listEmbeddingModels(Duration timeout) {
        return fixedMetadata("SHOW EMBEDDING MODELS", EMBEDDING_MODEL, ignored -> true, timeout);
    }

    /** Tenant-visible, read-only materialization status, including unpublished objects and native SQL nulls. */
    public CatalogMetadataCursor<CatalogMetadataRow> listMaterializations(Duration timeout) {
        return fixedMetadata("SHOW MATERIALIZATIONS", MATERIALIZATION, ignored -> true, timeout);
    }

    /** Native index descriptors; the generation remains an INTEGER, even for an empty result. */
    public CatalogMetadataCursor<CatalogMetadataRow> listIndexes(MetadataTableIdentifier table, Duration timeout) {
        return fixedMetadata("SHOW INDEXES FROM " + tableName(table), INDEX, ignored -> true, timeout);
    }

    /** Read-only index publication and coverage status; unknown or restricted measurements remain SQL null. */
    public CatalogMetadataCursor<CatalogMetadataRow> listIndexesWithStatus(MetadataTableIdentifier table,
            Duration timeout) {
        return fixedMetadata("SHOW INDEXES FROM " + tableName(table) + " WITH STATUS", INDEX_STATUS,
                ignored -> true, timeout);
    }

    public CatalogMetadataCursor<CatalogMetadataRow> listBranches(MetadataTableIdentifier table, Duration timeout) {
        return connectorMetadata("SHOW BRANCHES ON ", table, timeout);
    }

    public CatalogMetadataCursor<CatalogMetadataRow> listTags(MetadataTableIdentifier table, Duration timeout) {
        return connectorMetadata("SHOW TAGS ON ", table, timeout);
    }

    private CatalogMetadataCursor<CatalogMetadataRow> fixedMetadata(String sql,
            List<CatalogMetadataPlan.Field> schema, Predicate<CatalogMetadataRow> valid, Duration timeout) {
        return open(new CatalogMetadataPlan<>(sql, new CatalogMetadataPlan.FixedSchema(schema),
                (row, columns) -> {
                    var decoded = CatalogMetadataRow.read(row, columns);
                    if (!valid.test(decoded)) throw CatalogMetadataPlan.invalid();
                    return decoded;
                }, ignored -> true), new QueryObservation(timeout));
    }

    private CatalogMetadataCursor<CatalogMetadataRow> connectorMetadata(String command, MetadataTableIdentifier table,
            Duration timeout) {
        return open(new CatalogMetadataPlan<>(command + tableName(table), CatalogMetadataPlan.ConnectorSchema.INSTANCE,
                CatalogMetadataRow::read, ignored -> true), new QueryObservation(timeout));
    }

    public sealed interface FileSpaceInfo permits StageInfo, VolumeInfo {
        String name();
    }

    public record StageInfo(String name, CatalogStageType type, String url, String storageProfile,
            boolean directoryEnabled, String comment, String owner) implements FileSpaceInfo {}

    public record VolumeInfo(String name, CatalogVolumeType type, String storageProfile, String location,
            String comment, String owner) implements FileSpaceInfo {}

    /** The actual native metadata timestamps, not a FILE object version or provider credential. */
    public record FileSpaceDescription<T extends FileSpaceInfo>(T definition, Instant createdAt, Instant updatedAt) {}

    private static List<CatalogMetadataPlan.Field> withTimestamps(List<CatalogMetadataPlan.Field> schema) {
        var result = new java.util.ArrayList<>(schema);
        result.add(textField("created_at"));
        result.add(textField("updated_at"));
        return List.copyOf(result);
    }

    private static StageInfo stageInfo(ResultCursor row) {
        CatalogStageType type = switch (text(row, 1)) {
            case "INTERNAL" -> CatalogStageType.INTERNAL;
            case "EXTERNAL" -> CatalogStageType.EXTERNAL;
            default -> throw CatalogMetadataPlan.invalid();
        };
        if (!(row.value(4) instanceof Boolean directory)) throw CatalogMetadataPlan.invalid();
        return new StageInfo(text(row, 0), type, location(row, 2, type == CatalogStageType.EXTERNAL),
                string(row, 3), directory, string(row, 5), text(row, 6));
    }

    private static VolumeInfo volumeInfo(ResultCursor row) {
        CatalogVolumeType type = switch (text(row, 1)) {
            case "MANAGED" -> CatalogVolumeType.MANAGED;
            case "EXTERNAL" -> CatalogVolumeType.EXTERNAL;
            default -> throw CatalogMetadataPlan.invalid();
        };
        return new VolumeInfo(text(row, 0), type, string(row, 2),
                location(row, 3, type == CatalogVolumeType.EXTERNAL), string(row, 4), text(row, 5));
    }

    private static <T extends FileSpaceInfo> FileSpaceDescription<T> describeFileSpace(String expected, T definition,
            ResultCursor row, int offset) {
        if (!expected.equals(definition.name())) throw CatalogMetadataPlan.invalid();
        return new FileSpaceDescription<>(definition, instant(row, offset), instant(row, offset + 1));
    }

    private static Instant instant(ResultCursor row, int index) {
        try {
            return Instant.parse(text(row, index));
        } catch (DateTimeParseException failure) {
            throw CatalogMetadataPlan.invalid();
        }
    }

    private static String location(ResultCursor row, int index, boolean external) {
        String value = string(row, index);
        if (external == value.isEmpty()) throw CatalogMetadataPlan.invalid();
        if (!value.isEmpty()) {
            try {
                StorageLocationUri.parse(value);
            } catch (IllegalArgumentException failure) {
                throw CatalogMetadataPlan.invalid();
            }
        }
        return value;
    }

    private static String schemaName(List<String> namespace) {
        var names = List.copyOf(namespace);
        if (names.size() != 2) throw new IllegalArgumentException("Expected catalog and schema");
        return qualified(names);
    }

    public record ColumnDescription(String columnName, String dataType) {}

    /** Selected column metadata. writeDefault is display text or null when no value is declared. */
    public record ExtendedColumnDescription(String columnName, String dataType, CatalogFileStorage fileStorage,
            String writeDefault) {}

    public record CatalogDescription(String catalogName, String catalogType, String provider,
            String catalogState, long revision) {}

    private static ExtendedColumnDescription extendedColumn(ResultCursor row) {
        String name = text(row, 0);
        String type = text(row, 1);
        String writeDefault = row.value(3) == null ? null : string(row, 3);
        Object value = row.value(2);
        if (value == null) return new ExtendedColumnDescription(name, type, null, writeDefault);
        if (!(value instanceof String storage) || !fileRowDeclaration(type)) throw CatalogMetadataPlan.invalid();
        return switch (storage) {
            case "MANAGED" -> new ExtendedColumnDescription(name, type, CatalogFileStorage.MANAGED, writeDefault);
            case "EXTERNAL" -> new ExtendedColumnDescription(name, type, CatalogFileStorage.EXTERNAL, writeDefault);
            default -> throw CatalogMetadataPlan.invalid();
        };
    }

    private static boolean fileRowDeclaration(String type) {
        // Preserve the existing family-only declaration; marked parameterized rows must match the FILE signature.
        return "STRUCT".equals(type) || FILE_ROW_DECLARATION.equals(type);
    }

    private static String text(ResultCursor row, int index) {
        String value = string(row, index);
        if (value.isEmpty()) throw CatalogMetadataPlan.invalid();
        return value;
    }

    private static String string(ResultCursor row, int index) {
        if (!(row.value(index) instanceof String value)) throw CatalogMetadataPlan.invalid();
        return value;
    }

    private static CatalogDescription catalogDescription(String expected, ResultCursor row) {
        String name = text(row, 0);
        if (!expected.equals(name) || !(row.value(4) instanceof Long revision) || revision <= 0) {
            throw CatalogMetadataPlan.invalid();
        }
        return new CatalogDescription(name, text(row, 1), text(row, 2), text(row, 3), revision);
    }

    private static CatalogMetadataPlan.Field textField(String name) {
        return new CatalogMetadataPlan.Field(name, Types.VARCHAR);
    }

    private static CatalogMetadataPlan.Field bigintField(String name) {
        return new CatalogMetadataPlan.Field(name, Types.BIGINT);
    }

    private static <T> CatalogMetadataPlan<T> plan(String sql, List<CatalogMetadataPlan.Field> schema,
            Function<ResultCursor, T> decoder, Predicate<T> filter) {
        return new CatalogMetadataPlan<>(sql, new CatalogMetadataPlan.FixedSchema(schema),
                (row, columns) -> decoder.apply(row), filter);
    }

    private static String tableName(MetadataTableIdentifier table) {
        Objects.requireNonNull(table, "Table identity");
        if (table.namespace().size() != 2) throw new IllegalArgumentException("Expected catalog and schema");
        return qualified(List.of(table.namespace().get(0), table.namespace().get(1), table.name()));
    }

    private static String qualified(List<String> parts) {
        return parts.stream().map(CatalogMetadataClient::identifier).collect(Collectors.joining("."));
    }

    static String identifier(String value) {
        if (value == null || value.isEmpty() || value.codePoints().anyMatch(point -> Character.isISOControl(point)
                || point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE)) {
            throw new IllegalArgumentException("Metadata identifier requires exact nonempty logical text");
        }
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }

    private <T> CatalogMetadataCursor<T> open(CatalogMetadataPlan<T> plan, QueryObservation observation) {
        return open(plan, observation, Map.of());
    }

    <T> CatalogMetadataCursor<T> open(CatalogMetadataPlan<T> plan, QueryObservation observation,
            Map<String, String> session) {
        observation.checkActive();
        QueryExecution query = client.beginQuery(plan.sql(), session);
        ResultCursor result = null;
        boolean failedTerminal = false;
        try {
            var status = observation.await(query, QueryWaitTarget.RESULT_OR_TERMINAL);
            failedTerminal = status.lifecycleState().unsuccessful();
            if (failedTerminal) throw CatalogMetadataCursor.queryFailure(status);
            if (status.resultDisposition() != ResultDisposition.STREAM || status.resultEndpoint() == null) {
                throw CatalogMetadataPlan.invalid();
            }
            result = client.openResult(status.resultEndpoint(), observation.deadlineEpochMillis());
            var columns = List.copyOf(result.columns());
            plan.schema().validate(columns);
            return new CatalogMetadataCursor<>(query, observation, result, plan, columns);
        } catch (RuntimeException | Error failure) {
            if (result != null) {
                try {
                    result.close();
                } catch (RuntimeException | Error cleanup) {
                    if (cleanup != failure) failure.addSuppressed(cleanup);
                }
            }
            if (!failedTerminal) {
                try {
                    if (query.cancel() == CancelOutcome.NOT_FOUND) {
                        failure.addSuppressed(new PangrovaClientException("METADATA_CANCEL_UNCONFIRMED",
                                "Catalog query cancellation could not establish its outcome", null));
                    }
                } catch (RuntimeException | Error cleanup) {
                    if (cleanup != failure) failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
    }
}
