package org.pangrova.client.jdbc;

import org.pangrova.common.client.metadata.MetadataNamePattern;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;
import org.pangrova.client.http.CatalogMetadataClient;
import org.pangrova.transport.client.schema.CanonicalTypeDeclarations;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.client.http.CatalogMetadataCursor;
import org.pangrova.client.http.QueryObservation;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.client.http.PangrovaRestClient;

import java.nio.charset.StandardCharsets;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.Comparator;
import java.util.function.Consumer;

/**
 * Builds the ResultSet payloads returned by {@link PangrovaDatabaseMetaData}
 * catalog-discovery queries: catalogs, schemas, tables, columns, and type info.
 */
final class MetadataResultSets {

    private static final List<String> CATALOG_COLUMNS = Collections.singletonList("TABLE_CAT");
    private static final List<Integer> CATALOG_TYPES = Collections.singletonList(Types.VARCHAR);
    private static final List<String> SCHEMA_COLUMNS = List.of("TABLE_SCHEM", "TABLE_CATALOG");
    private static final List<Integer> SCHEMA_TYPES = List.of(Types.VARCHAR, Types.VARCHAR);
    private static final List<String> TABLE_COLUMNS = List.of(
            "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE", "REMARKS", "TYPE_CAT", "TYPE_SCHEM",
            "TYPE_NAME", "SELF_REFERENCING_COL_NAME", "REF_GENERATION");
    private static final List<Integer> TABLE_TYPES = Collections.nCopies(TABLE_COLUMNS.size(), Types.VARCHAR);
    private static final List<String> COLUMN_COLUMNS = List.of(
            "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME",
            "DATA_TYPE", "TYPE_NAME", "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS", "NUM_PREC_RADIX",
            "NULLABLE", "REMARKS", "COLUMN_DEF", "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "CHAR_OCTET_LENGTH",
            "ORDINAL_POSITION", "IS_NULLABLE", "SCOPE_CATALOG", "SCOPE_SCHEMA", "SCOPE_TABLE", "SOURCE_DATA_TYPE",
            "IS_AUTOINCREMENT", "IS_GENERATEDCOLUMN");
    private static final List<Integer> COLUMN_TYPES = List.of(
            Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR,
            Types.INTEGER, Types.VARCHAR, Types.INTEGER, Types.INTEGER, Types.INTEGER, Types.INTEGER,
            Types.INTEGER, Types.VARCHAR, Types.VARCHAR, Types.INTEGER, Types.INTEGER, Types.INTEGER,
            Types.INTEGER, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.SMALLINT,
            Types.VARCHAR, Types.VARCHAR);
    private static final int MAX_METADATA_ROWS = 4096;
    private static final long MAX_METADATA_BYTES = 16L * 1024 * 1024;
    private static final String LIMIT_CODE = "JDBC_METADATA_LIMIT";
    private static final Comparator<MetadataTableIdentifier> TABLE_ORDER =
            Comparator.comparing((MetadataTableIdentifier table) -> table.namespace().get(0))
                    .thenComparing(MetadataResultSets::schemaOf).thenComparing(MetadataTableIdentifier::name);
    private static final List<String> TYPE_INFO_NAMES = List.of(
            "TYPE_NAME", "DATA_TYPE", "PRECISION", "LITERAL_PREFIX", "LITERAL_SUFFIX", "CREATE_PARAMS",
            "NULLABLE", "CASE_SENSITIVE", "SEARCHABLE", "UNSIGNED_ATTRIBUTE", "FIXED_PREC_SCALE",
            "AUTO_INCREMENT", "LOCAL_TYPE_NAME", "MINIMUM_SCALE", "MAXIMUM_SCALE", "SQL_DATA_TYPE",
            "SQL_DATETIME_SUB", "NUM_PREC_RADIX");
    private static final List<Integer> TYPE_INFO_TYPES = List.of(
            Types.VARCHAR, Types.INTEGER, Types.INTEGER, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR,
            Types.SMALLINT, Types.BOOLEAN, Types.SMALLINT, Types.BOOLEAN, Types.BOOLEAN, Types.BOOLEAN,
            Types.VARCHAR, Types.SMALLINT, Types.SMALLINT, Types.SMALLINT, Types.SMALLINT, Types.SMALLINT);

    /** Widest value a column of this JDBC code may hold, for the codes whose domain the engine fixes. */
    private static final Map<Integer, Integer> FIXED_PRECISION = Map.of(
            Types.TINYINT, 3, Types.SMALLINT, 5, Types.INTEGER, 10, Types.BIGINT, 19,
            Types.REAL, 7, Types.DOUBLE, 15, Types.BOOLEAN, 1);

    /** JDBC codes whose values are exact, so a client may plan an arithmetic-safe column. */
    private static final Set<Integer> EXACT_NUMERIC_CODES = Set.of(
            Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.DECIMAL);

    /** JDBC codes whose text is quoted in SQL, which is what getTypeInfo reports as a literal delimiter. */
    private static final Set<Integer> QUOTED_CODES = Set.of(
            Types.VARCHAR, Types.CHAR, Types.BINARY, Types.VARBINARY);

    /** The declaration parameter a client must supply when it creates a column of the published type. */
    private static final Map<String, String> CREATE_PARAMS = Map.of(
            "DECIMAL", "precision, scale", "VARCHAR", "length", "CHAR", "length",
            "VARBINARY", "length", "BINARY", "length", "VECTOR", "dimension");

    private MetadataResultSets() {}

    /** Builds a bounded, detached catalog result from the authenticated native SQL metadata authority. */
    static ResultSet catalogs(PangrovaRestClient restClient) throws SQLException {
        try {
            var scope = scope(restClient);
            var rows = new BoundedRows<Object[]>();
            for (String catalog : catalogsToSearch(scope, null)) {
                addRow(rows, new Object[]{catalog});
            }
            return new StaticResultSet(CATALOG_COLUMNS, CATALOG_TYPES, rows.snapshot());
        } catch (RuntimeException failure) {
            throw metadataFailure("catalogs", failure);
        }
    }

    /** Builds the getSchemas() result set, optionally scoped to one catalog. */
    static ResultSet schemas(PangrovaRestClient restClient, String catalog, String schemaPattern) throws SQLException {
        try {
            var scope = scope(restClient);
            var rows = new BoundedRows<Object[]>();
            for (String name : catalogsToSearch(scope, catalog)) {
                consume(scope.client().listSchemas(name, schemaPattern, scope.observation()),
                        schema -> addRow(rows, new Object[]{schema, name}));
            }
            var sorted = rows.sorted(Comparator.comparing((Object[] row) -> (String) row[1])
                    .thenComparing(row -> (String) row[0]));
            return new StaticResultSet(SCHEMA_COLUMNS, SCHEMA_TYPES, sorted);
        } catch (RuntimeException failure) {
            throw metadataFailure("schemas", failure);
        }
    }

    /** Builds the getTables() result set with optional catalog/schema/name filters. */
    static ResultSet tables(PangrovaRestClient restClient, String catalog,
                            String schemaPattern, String tableNamePattern, String[] types) throws SQLException {
        if (types != null && java.util.Arrays.stream(types).noneMatch("TABLE"::equals)) {
            return empty(TABLE_COLUMNS, TABLE_TYPES);
        }
        try {
            var scope = scope(restClient);
            var rows = new BoundedRows<Object[]>();
            visitTables(scope, catalog, schemaPattern, tableNamePattern, table -> addRow(rows,
                    new Object[]{table.namespace().get(0), schemaOf(table), table.name(), "TABLE",
                            "", null, null, null, null, null}));
            var sorted = rows.sorted(Comparator.comparing((Object[] row) -> (String) row[0])
                    .thenComparing(row -> (String) row[1]).thenComparing(row -> (String) row[2]));
            return new StaticResultSet(TABLE_COLUMNS, TABLE_TYPES, sorted);
        } catch (RuntimeException failure) {
            throw metadataFailure("tables", failure);
        }
    }

    /** Describes one table at a time after the bounded table manifest has physically drained. */
    static ResultSet columns(PangrovaRestClient restClient, String catalog, String schemaPattern,
                             String tableNamePattern, String columnNamePattern) throws SQLException {
        try {
            var scope = scope(restClient);
            var tables = new BoundedRows<MetadataTableIdentifier>();
            visitTables(scope, catalog, schemaPattern, tableNamePattern, table ->
                    tables.add(table, payloadBytes(table.namespace().get(0), schemaOf(table), table.name())));
            var rows = new BoundedRows<Object[]>();
            var pattern = MetadataNamePattern.compile(columnNamePattern);
            for (var table : tables.sorted(TABLE_ORDER)) {
                appendColumnRows(rows, scope, table, pattern);
            }
            return new StaticResultSet(COLUMN_COLUMNS, COLUMN_TYPES, rows.snapshot());
        } catch (RuntimeException failure) {
            throw metadataFailure("columns", failure);
        }
    }

    /** Builds the getTableTypes() result set listing the single supported type. */
    static ResultSet tableTypes() {
        return new StaticResultSet(Collections.singletonList("TABLE_TYPE"),
                Collections.singletonList(Types.VARCHAR),
                Collections.singletonList(new Object[]{"TABLE"}));
    }

    /** Builds the getTypeInfo() result set describing common SQL types. */
    static ResultSet typeInfo() {
        var rows = new ArrayList<Object[]>();
        for (ColumnDescriptor column : CanonicalTypeDeclarations.published()) {
            rows.add(typeInfoRow(column));
        }
        // JDBC orders type information by DATA_TYPE; retain existing relative order within each code.
        rows.sort(Comparator.comparingInt(row -> (Integer) row[1]));
        return new StaticResultSet(TYPE_INFO_NAMES, TYPE_INFO_TYPES, rows);
    }

    /**
     * One {@code getTypeInfo()} row derived from a published declaration.
     *
     * <p>The list a driver advertises must be the list of types the engine actually publishes, so it is read
     * from that vocabulary instead of a hand-kept set. The attributes below are JDBC presentation, and each is
     * stated for the whole type family rather than per column: precision and scale that depend on a column's
     * declaration stay in {@code getColumns()}.</p>
     */
    private static Object[] typeInfoRow(ColumnDescriptor column) {
        int sqlType = column.sqlType();
        boolean quoted = QUOTED_CODES.contains(sqlType);
        boolean exact = EXACT_NUMERIC_CODES.contains(sqlType);
        boolean floating = sqlType == Types.REAL || sqlType == Types.DOUBLE;
        String name = column.sqlTypeName();
        String createParams = CREATE_PARAMS.get(name.substring(0, parenIndex(name)));
        int scale = column.scale();
        return new Object[]{name, sqlType, typeInfoPrecision(column),
                quoted ? "'" : null, quoted ? "'" : null, createParams,
                DatabaseMetaData.typeNullable, quoted, DatabaseMetaData.typeSearchable,
                exact || floating ? false : null, exact, false, name,
                scale, scale, 0, 0, radixOrZero(sqlType)};
    }

    private static int typeInfoPrecision(ColumnDescriptor column) {
        int declared = column.precision();
        if (declared > 0) {
            return declared;
        }
        return FIXED_PRECISION.getOrDefault(column.sqlType(), 0);
    }

    private static int radixOrZero(int sqlType) {
        Integer radix = numericRadix(sqlType);
        return radix == null ? 0 : radix;
    }

    private static int parenIndex(String name) {
        int index = name.indexOf('(');
        return index < 0 ? name.length() : index;
    }

    /** Builds an empty result set with the given column layout. */
    static ResultSet empty(List<String> columnNames, List<Integer> columnTypes) {
        return new StaticResultSet(columnNames, columnTypes, Collections.emptyList());
    }

    private static MetadataScope scope(PangrovaRestClient restClient) {
        return new MetadataScope(restClient.catalogMetadata(),
                new QueryObservation(restClient.config().requestTimeout()));
    }

    private static List<String> catalogsToSearch(MetadataScope scope, String catalog) {
        if (catalog != null) return catalog.isEmpty() ? List.of() : List.of(catalog);
        var catalogs = new BoundedRows<String>();
        consume(scope.client().listCatalogs(scope.observation()),
                value -> catalogs.add(value, payloadBytes(value)));
        return catalogs.sorted(Comparator.naturalOrder());
    }

    private static void visitTables(MetadataScope scope, String catalog, String schemaPattern,
            String tablePattern, Consumer<MetadataTableIdentifier> consumer) {
        for (String name : catalogsToSearch(scope, catalog)) {
            try (var tables = scope.client().listTables(
                    List.of(name), schemaPattern, tablePattern, scope.observation())) {
                while (tables.next()) consumer.accept(tables.row());
                if (!tables.complete()) throw new IllegalStateException("Catalog traversal did not complete");
            }
        }
    }

    private static <T> void consume(CatalogMetadataCursor<T> cursor, Consumer<T> consumer) {
        try (cursor) {
            while (cursor.next()) consumer.accept(cursor.row());
            cursor.awaitDrained();
        }
    }

    private static void appendColumnRows(BoundedRows<Object[]> rows, MetadataScope scope,
            MetadataTableIdentifier table, MetadataNamePattern pattern) {
        try (var columns = scope.client().describeTable(table, scope.observation())) {
            int ordinal = 0;
            while (columns.next()) {
                ordinal = Math.incrementExact(ordinal);
                var column = columns.row();
                if (pattern.matches(column.columnName())) {
                    addColumnRow(rows, table, column, ordinal);
                }
            }
            columns.awaitDrained();
        }
    }

    private static void addColumnRow(BoundedRows<Object[]> rows, MetadataTableIdentifier table,
            CatalogMetadataClient.ColumnDescription column, int ordinal) {
        ColumnDescriptor type = describe(column.columnName(), column.dataType());
        // Native DESCRIBE reports name and declared type, but no nullability or default value.
        addRow(rows, new Object[]{
                table.namespace().get(0), schemaOf(table), table.name(), column.columnName(),
                type.sqlType(), type.sqlTypeName(), columnSize(type), null,
                decimalDigits(type), numericRadix(type.sqlType()),
                DatabaseMetaData.columnNullableUnknown, null, null, null, null, null,
                ordinal, "", null, null, null, null, "", ""
        });
    }

    private static String schemaOf(MetadataTableIdentifier table) {
        return table.namespace().get(1);
    }

    private static void addRow(BoundedRows<Object[]> rows, Object[] row) {
        rows.add(row, payloadBytes(row));
    }

    private static long payloadBytes(Object... values) {
        long bytes = 0;
        for (Object value : values) {
            if (value instanceof String text) {
                bytes = Math.addExact(bytes, text.getBytes(StandardCharsets.UTF_8).length);
            } else if (value != null) {
                bytes = Math.addExact(bytes, Long.BYTES);
            }
        }
        return bytes;
    }

    private static SQLException metadataFailure(String operation, RuntimeException failure) {
        if (failure instanceof PangrovaClientException client && (LIMIT_CODE.equals(client.errorCode())
                || "CATALOG_SCHEMA_MANIFEST_LIMIT".equals(client.errorCode()))) {
            return new SQLException("Metadata exceeds its bounded result; narrow the catalog, schema or name pattern",
                    "HY001", failure);
        }
        return new SQLException("Failed to fetch " + operation, failure);
    }

    private record MetadataScope(CatalogMetadataClient client, QueryObservation observation) {}

    /** Bounds both a detached JDBC result and intermediate identity manifests before retaining each row. */
    private static final class BoundedRows<T> {
        private final List<T> rows = new ArrayList<>();
        private long bytes;

        void add(T row, long size) {
            if (size < 0 || rows.size() >= MAX_METADATA_ROWS || size > MAX_METADATA_BYTES - bytes) {
                throw new PangrovaClientException(LIMIT_CODE, "JDBC metadata exceeded its explicit bound", null);
            }
            rows.add(row);
            bytes += size;
        }

        List<T> sorted(Comparator<T> comparator) {
            rows.sort(comparator);
            return snapshot();
        }

        List<T> snapshot() {
            return List.copyOf(rows);
        }
    }

    /**
     * Resolves a declared column type through the same authority that reads a result schema.
     *
     * <p>Text the engine declares but this driver has no JDBC code for keeps its published name and reports
     * {@link Types#OTHER}; the previous table mapped unknown words to the nearest JDBC code, which told a
     * client a column was a type the engine never publishes.</p>
     */
    private static ColumnDescriptor describe(String columnName, String declaration) {
        try {
            return CanonicalTypeDeclarations.describe(columnName, declaration);
        } catch (IllegalArgumentException undeclared) {
            return new ColumnDescriptor(columnName, Types.OTHER, declaration, 0, 0, true,
                    Optional.empty(), Optional.empty());
        }
    }

    private static Integer columnSize(ColumnDescriptor column) {
        int declared = column.precision();
        if (declared > 0) {
            return declared;
        }
        return FIXED_PRECISION.get(column.sqlType());
    }

    private static Integer decimalDigits(ColumnDescriptor column) {
        return column.scale() > 0 ? column.scale() : null;
    }

    private static Integer numericRadix(int sqlType) {
        if (EXACT_NUMERIC_CODES.contains(sqlType)) {
            return 10;
        }
        return sqlType == Types.REAL || sqlType == Types.DOUBLE ? 2 : null;
    }
}
