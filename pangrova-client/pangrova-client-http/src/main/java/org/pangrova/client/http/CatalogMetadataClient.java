package org.pangrova.client.http;

import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.metadata.MetadataNamePattern;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.transport.client.ResultCursor;

import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Duration;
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
    private static final List<CatalogMetadataPlan.Field> CATALOG = List.of(textField("catalog_name"));
    private static final List<CatalogMetadataPlan.Field> SCHEMA = List.of(textField("schema_name"));
    private static final List<CatalogMetadataPlan.Field> TABLE = List.of(textField("table_name"));
    private static final List<CatalogMetadataPlan.Field> COLUMN =
            List.of(textField("column_name"), textField("data_type"));
    private static final List<CatalogMetadataPlan.Field> EXTENDED_COLUMN =
            List.of(textField("column_name"), textField("data_type"), textField("file_storage"));
    private static final List<CatalogMetadataPlan.Field> CATALOG_DESCRIPTION =
            List.of(textField("catalog_name"), textField("catalog_type"), textField("provider"),
                    textField("catalog_state"), new CatalogMetadataPlan.Field("revision", Types.BIGINT));

    private final QueryClient client;

    CatalogMetadataClient(QueryClient client) {
        this.client = Objects.requireNonNull(client, "Query transport owner");
    }

    public CatalogMetadataCursor<String> listCatalogs(Duration timeout) {
        return open(plan("SHOW CATALOGS", CATALOG, row -> text(row, 0), ignored -> true),
                new QueryObservation(timeout));
    }

    public CatalogMetadataCursor<String> listSchemas(String catalog, String pattern, Duration timeout) {
        return schemas(catalog, MetadataNamePattern.compile(pattern), new QueryObservation(timeout));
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

    /** The catalog-wide manifest is bounded and fully drained before issuing any table query. */
    public CatalogTableCursor listTables(List<String> namespace, TableScanOptions options) {
        Objects.requireNonNull(options, "Table scan options");
        var names = List.copyOf(namespace);
        if (names.isEmpty() || names.size() > 2) throw new IllegalArgumentException("Expected catalog or schema");
        names.forEach(CatalogMetadataClient::identifier);
        var schemas = MetadataNamePattern.compile(options.schemaPattern());
        var tables = MetadataNamePattern.compile(options.tablePattern());
        var observation = new QueryObservation(options.timeout());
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
                if (manifest.size() >= options.maxSchemas() || bytes > options.maxSchemaBytes()) {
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
        return listColumns(table, null, timeout);
    }

    /** Streams actual table columns filtered by the existing JDBC metadata pattern semantics. */
    public CatalogMetadataCursor<ColumnDescription> listColumns(MetadataTableIdentifier table, String pattern,
            Duration timeout) {
        var names = MetadataNamePattern.compile(pattern);
        return open(plan("DESCRIBE TABLE " + tableName(table), COLUMN,
                row -> new ColumnDescription(text(row, 0), text(row, 1)), row -> names.matches(row.columnName())),
                new QueryObservation(timeout));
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

    public record ColumnDescription(String columnName, String dataType) {}

    public record ExtendedColumnDescription(String columnName, String dataType, FileStorage fileStorage) {}

    public enum FileStorage { MANAGED, EXTERNAL }

    public record CatalogDescription(String catalogName, String catalogType, String provider,
            String catalogState, long revision) {}

    private static ExtendedColumnDescription extendedColumn(ResultCursor row) {
        String name = text(row, 0);
        String type = text(row, 1);
        Object value = row.value(2);
        if (value == null) return new ExtendedColumnDescription(name, type, null);
        if (!(value instanceof String storage) || !"STRUCT".equals(type)) throw CatalogMetadataPlan.invalid();
        return switch (storage) {
            case "MANAGED" -> new ExtendedColumnDescription(name, type, FileStorage.MANAGED);
            case "EXTERNAL" -> new ExtendedColumnDescription(name, type, FileStorage.EXTERNAL);
            default -> throw CatalogMetadataPlan.invalid();
        };
    }

    private static String text(ResultCursor row, int index) {
        if (!(row.value(index) instanceof String value) || value.isEmpty()) throw CatalogMetadataPlan.invalid();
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

    private static <T> CatalogMetadataPlan<T> plan(String sql, List<CatalogMetadataPlan.Field> schema,
            Function<ResultCursor, T> decoder, Predicate<T> filter) {
        return new CatalogMetadataPlan<>(sql, schema, decoder, filter);
    }

    private static String tableName(MetadataTableIdentifier table) {
        Objects.requireNonNull(table, "Table identity");
        if (table.namespace().size() != 2) throw new IllegalArgumentException("Expected catalog and schema");
        return qualified(List.of(table.namespace().get(0), table.namespace().get(1), table.name()));
    }

    private static String qualified(List<String> parts) {
        return parts.stream().map(CatalogMetadataClient::identifier).collect(Collectors.joining("."));
    }

    private static String identifier(String value) {
        if (value == null || value.isEmpty() || value.codePoints().anyMatch(point -> Character.isISOControl(point)
                || point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE)) {
            throw new IllegalArgumentException("Metadata identifier requires exact nonempty logical text");
        }
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }

    private <T> CatalogMetadataCursor<T> open(CatalogMetadataPlan<T> plan, QueryObservation observation) {
        observation.checkActive();
        QueryExecution query = client.beginQuery(plan.sql(), Map.of());
        ResultCursor result = null;
        boolean failedTerminal = false;
        try {
            var status = observation.await(query, QueryWaitTarget.RESULT_OR_TERMINAL);
            failedTerminal = "FAILED".equals(status.state()) || "CANCELLED".equals(status.state());
            if (failedTerminal) throw CatalogMetadataCursor.queryFailure(status);
            if (status.resultDisposition() != ResultDisposition.STREAM || status.resultEndpoint() == null) {
                throw CatalogMetadataPlan.invalid();
            }
            result = client.openResult(status.resultEndpoint(), observation.deadlineEpochMillis());
            plan.validate(result.columns());
            return new CatalogMetadataCursor<>(query, observation, result, plan);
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
