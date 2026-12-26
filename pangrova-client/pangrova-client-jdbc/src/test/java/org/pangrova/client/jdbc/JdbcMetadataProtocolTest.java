package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.nio.file.Path;

import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual HTTP/JDBC metadata protocol behavior, not a deployed catalog authorization test. */
class JdbcMetadataProtocolTest {
    @Test
    void detachedMetadataReportsTheClassesOfItsActualJdbcValues() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            var metadata = connection.getMetaData();
            try (var types = metadata.getTypeInfo()) {
                var schema = types.getMetaData();
                assertThat(types.next()).isTrue();
                do {
                    for (int column = 1; column <= schema.getColumnCount(); column++) {
                        Object value = types.getObject(column);
                        if (value != null) {
                            assertThat(schema.getColumnClassName(column)).as(schema.getColumnLabel(column))
                                    .isEqualTo(value.getClass().getName());
                        }
                    }
                } while (types.next());
            }
            try (var columns = metadata.getColumns("lakehouse", "public", "orders", null)) {
                var schema = columns.getMetaData();
                assertThat(columns.next()).isTrue();
                assertThat(schema.getColumnClassName(columns.findColumn("COLUMN_NAME")))
                        .isEqualTo(String.class.getName());
                assertThat(schema.getColumnClassName(columns.findColumn("ORDINAL_POSITION")))
                        .isEqualTo(Integer.class.getName());
                assertThat(columns.getObject("SOURCE_DATA_TYPE")).isNull();
                assertThat(schema.getColumnClassName(columns.findColumn("SOURCE_DATA_TYPE")))
                        .isEqualTo(Integer.class.getName());
            }
            peer.assertSequentialDrain();
        }
    }

    @Test
    void detachedMetadataReportsSignedJdbcMetadataTypes() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect();
             var types = connection.getMetaData().getTypeInfo()) {
            var schema = types.getMetaData();
            assertThat(schema.isSigned(types.findColumn("DATA_TYPE"))).isTrue();
            assertThat(schema.isSigned(types.findColumn("NULLABLE"))).isTrue();
            assertThat(schema.isSigned(types.findColumn("CASE_SENSITIVE"))).isFalse();
        }
    }

    @Test
    void detachedSmallintArrayRowsKeepTheirDeclaredClassesEvenWhenEmptyOrNull() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            var array = connection.createArrayOf("SMALLINT", new Object[]{1, null, -9});
            try {
                try (var empty = array.getResultSet(1, 0)) {
                    var schema = empty.getMetaData();
                    assertThat(schema.getColumnClassName(1)).isEqualTo(Long.class.getName());
                    assertThat(schema.getColumnClassName(2)).isEqualTo(Short.class.getName());
                    assertThat(empty.next()).isFalse();
                }
                try (var rows = array.getResultSet()) {
                    var schema = rows.getMetaData();
                    assertThat(schema.getColumnClassName(1)).isEqualTo(Long.class.getName());
                    assertThat(schema.getColumnClassName(2)).isEqualTo(Short.class.getName());
                    assertThat(schema.isSigned(1)).isTrue();
                    assertThat(schema.isSigned(2)).isTrue();
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getObject("INDEX")).isEqualTo(1L);
                    assertThat(rows.getObject("VALUE")).isEqualTo((short) 1);
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getObject("VALUE")).isNull();
                    assertThat(rows.wasNull()).isTrue();
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getObject("VALUE")).isEqualTo((short) -9);
                    assertThat(rows.next()).isFalse();
                }
            } finally {
                array.free();
            }
        }
    }

    @Test
    void nestedArrayValueColumnsDescribeTheDetachedJavaArrayRepresentation() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            var array = connection.createArrayOf("ARRAY(BIGINT)",
                    new Object[]{new Object[]{7L, null}, null, new Object[0]});
            try {
                try (var empty = array.getResultSet(1, 0)) {
                    assertThat(empty.getMetaData().getColumnClassName(2)).isEqualTo(Object[].class.getName());
                    assertThat(empty.next()).isFalse();
                }
                try (var rows = array.getResultSet()) {
                    assertThat(rows.getMetaData().getColumnClassName(2)).isEqualTo(Object[].class.getName());
                    assertThat(rows.next()).isTrue();
                    assertThat((Object[]) rows.getObject(2)).containsExactly(7L, null);
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getObject(2)).isNull();
                    assertThat(rows.next()).isTrue();
                    assertThat((Object[]) rows.getObject(2)).isEmpty();
                    assertThat(rows.next()).isFalse();
                }
            } finally {
                array.free();
            }
        }
    }

    @Test
    void schemasIncludeEmptyNamespaceOnceAndHonorPattern() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            var metadata = connection.getMetaData();
            try (var schemas = metadata.getSchemas("lakehouse", null)) {
                assertThat(names(schemas, "TABLE_SCHEM")).containsExactly("empty", "public");
            }
            try (var schemas = metadata.getSchemas("lakehouse", "pub_ic")) {
                assertThat(schemas.next()).isTrue();
                assertThat(schemas.getString("TABLE_SCHEM")).isEqualTo("public");
                assertThat(schemas.getString("TABLE_CATALOG")).isEqualTo("lakehouse");
                assertThat(schemas.next()).isFalse();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("patterns")
    void patternsAreJdbcWildcardsNotRegularExpressions(String pattern, List<String> expected) throws Exception {
        try (var peer = new NativeMetadataProtocolPeer()) {
            peer.names(NativeMetadataProtocolPeer.TABLES, "table_name", "a.b", "axb", "a_b", "a%b", "a[b]", "a😀b");
            try (var connection = peer.connect(); var tables = connection.getMetaData()
                    .getTables("lakehouse", "public", pattern, new String[]{"TABLE"})) {
                assertThat(names(tables, "TABLE_NAME")).containsExactlyInAnyOrderElementsOf(expected);
            }
        }
    }

    static Stream<Arguments> patterns() {
        return Stream.of(Arguments.of("a.b", List.of("a.b")), Arguments.of("a\\_b", List.of("a_b")),
                Arguments.of("a\\%b", List.of("a%b")), Arguments.of("a[b]", List.of("a[b]")),
                Arguments.of("a_b", List.of("a.b", "axb", "a_b", "a%b", "a😀b")), Arguments.of("", List.of()),
                Arguments.of((String) null, List.of("a.b", "axb", "a_b", "a%b", "a[b]", "a😀b")));
    }

    @Test
    void filteredColumnKeepsSourceOrdinalAndParameterizedType() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect();
             var columns = connection.getMetaData().getColumns("lakehouse", "public", "orders", "amount")) {
            assertThat(columns.getMetaData().getColumnCount()).isEqualTo(24);
            assertThat(columns.next()).isTrue();
            assertThat(columns.getString("TABLE_SCHEM")).isEqualTo("public");
            assertThat(columns.getInt("ORDINAL_POSITION")).isEqualTo(3);
            assertThat(columns.getInt(17)).isEqualTo(3);
            assertThat(columns.getInt("DATA_TYPE")).isEqualTo(Types.DECIMAL);
            assertThat(columns.getString("TYPE_NAME")).isEqualTo("DECIMAL(12,2)");
            assertThat(columns.getInt("COLUMN_SIZE")).isEqualTo(12);
            assertThat(columns.getInt("DECIMAL_DIGITS")).isEqualTo(2);
            assertThat(columns.getInt("NULLABLE")).isEqualTo(DatabaseMetaData.columnNullableUnknown);
            assertThat(columns.getString("IS_NULLABLE")).isEmpty();
            assertThat(columns.next()).isFalse();
        }
    }

    @Test
    void bigintIsNotIntegerAndUpstreamNullabilityRemainsUnknown() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect();
             var columns = connection.getMetaData().getColumns("lakehouse", "public", "orders", "order\\_id")) {
            assertThat(columns.next()).isTrue();
            assertThat(columns.getInt("DATA_TYPE")).isEqualTo(Types.BIGINT);
            assertThat(columns.getInt("COLUMN_SIZE")).isEqualTo(19);
            assertThat(columns.getInt("NULLABLE")).isEqualTo(DatabaseMetaData.columnNullableUnknown);
            assertThat(columns.getString("IS_NULLABLE")).isEmpty();
            assertThat(columns.getInt("ORDINAL_POSITION")).isEqualTo(1);
            assertThat(columns.next()).isFalse();
        }
    }

    @Test
    void emptyCatalogAndUnsupportedTableTypeDoNotSearchAllCatalogs() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            try (var rows = connection.getMetaData().getTables("", null, null, null)) {
                assertThat(rows.next()).isFalse();
            }
            try (var rows = connection.getMetaData().getTables("lakehouse", null, null, new String[]{"VIEW"})) {
                assertThat(rows.next()).isFalse();
            }
            assertThat(peer.commands()).isEmpty();
        }
    }

    @Test
    void validEmptyResponsesRemainEmpty() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer()) {
            peer.names(NativeMetadataProtocolPeer.CATALOGS, "catalog_name");
            peer.names(NativeMetadataProtocolPeer.TABLES, "table_name");
            peer.names(NativeMetadataProtocolPeer.SCHEMAS, "schema_name");
            try (var connection = peer.connect()) {
                try (var catalogs = connection.getMetaData().getCatalogs()) {
                    assertThat(catalogs.next()).isFalse();
                }
                try (var schemas = connection.getMetaData().getSchemas("lakehouse", null)) {
                    assertThat(schemas.next()).isFalse();
                }
                try (var tables = connection.getMetaData().getTables("lakehouse", null, null, null)) {
                    assertThat(tables.next()).isFalse();
                }
                try (var columns = connection.getMetaData().getColumns("lakehouse", null, null, null)) {
                    assertThat(columns.next()).isFalse();
                }
            }
        }
    }

    @Test
    void indexInfoIsExplicitlyUnsupportedInsteadOfReturningMisleadingEmptyMetadata() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            assertThatThrownBy(() -> connection.getMetaData()
                    .getIndexInfo("lakehouse", "public", "orders", false, false))
                    .isInstanceOf(SQLFeatureNotSupportedException.class)
                    .hasMessageContaining("SHOW INDEXES");
        }
    }

    @ParameterizedTest
    @MethodSource("failures")
    void failuresAreSqlExceptionsWithOriginalCause(String path, int status, String body, String operation) throws Exception {
        try (var peer = new NativeMetadataProtocolPeer()) {
            peer.failure(path, status, body);
            try (var connection = peer.connect()) {
                assertThatThrownBy(() -> discover(connection.getMetaData(), operation)).isInstanceOf(SQLException.class)
                        .hasCauseInstanceOf(org.pangrova.common.client.exception.PangrovaClientException.class);
            }
        }
    }

    static Stream<Arguments> failures() {
        String denied = "{\"error_code\":\"FORBIDDEN\",\"message\":\"metadata denied\"}";
        return Stream.of(Arguments.of(NativeMetadataProtocolPeer.CATALOGS, 403, denied, "catalogs"),
                Arguments.of(NativeMetadataProtocolPeer.SCHEMAS, 500, denied, "schemas"),
                Arguments.of(NativeMetadataProtocolPeer.TABLES, 401, denied, "tables"),
                Arguments.of(NativeMetadataProtocolPeer.ORDERS, 404, denied, "columns"),
                Arguments.of(NativeMetadataProtocolPeer.CATALOGS, 200, "{}", "catalogs"));
    }

    @Test
    void actualOneSlotMetadataTraversalConfirmsDrainBeforeEveryChild() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            var metadata = connection.getMetaData();
            try (var catalog = metadata.getCatalogs()) {
                assertThat(names(catalog, "TABLE_CAT")).containsExactly("lakehouse");
            }
            try (var columns = metadata.getColumns(null, null, null, null)) {
                assertThat(names(columns, "COLUMN_NAME")).containsExactly(
                        "order_id", "customer_name", "amount", "unqualified_decimal");
            }
            assertThat(peer.commands()).containsExactly(NativeMetadataProtocolPeer.CATALOGS,
                    NativeMetadataProtocolPeer.CATALOGS, NativeMetadataProtocolPeer.SCHEMAS,
                    NativeMetadataProtocolPeer.TABLES, NativeMetadataProtocolPeer.EMPTY_TABLES,
                    NativeMetadataProtocolPeer.ORDERS);
            peer.assertSequentialDrain();
            assertThat(peer.cancellations()).isZero();
        }
    }

    @Test
    void decimalWithoutUpstreamPrecisionKeepsJdbcNull() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect();
             var columns = connection.getMetaData().getColumns("lakehouse", "public", "orders", "unqualified%")) {
            assertThat(columns.next()).isTrue();
            assertThat(columns.getObject("COLUMN_SIZE")).isNull();
            assertThat(columns.getObject("DECIMAL_DIGITS")).isNull();
            assertThat(columns.getString("TYPE_NAME")).isEqualTo("DECIMAL");
            assertThat(columns.next()).isFalse();
        }
    }

    @Test
    void wrongNativeArrowMetadataSchemaFailsAndReturnsNoPartialResults() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            peer.names(NativeMetadataProtocolPeer.ORDERS, "not_a_column_schema", "customer");
            assertThatThrownBy(() -> connection.getMetaData().getColumns("lakehouse", "public", "orders", null))
                    .isInstanceOf(SQLException.class)
                    .hasCauseInstanceOf(org.pangrova.common.client.exception.PangrovaClientException.class);
            assertThat(peer.cancellations()).isOne();
        }
    }

    @Test
    void terminalFailureAfterValidArrowRowsFailsWithoutPartialResults() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            peer.failAfterRows(NativeMetadataProtocolPeer.ORDERS);
            assertThatThrownBy(() -> connection.getMetaData().getColumns("lakehouse", "public", "orders", null))
                    .isInstanceOf(SQLException.class)
                    .hasCauseInstanceOf(org.pangrova.common.client.exception.PangrovaClientException.class);
            peer.assertSequentialDrain();
        }
    }

    @Test
    void exceedingDetachedRowLimitCancelsOwnedQueryAndReturnsNoPartialResults() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            String[] tables = java.util.stream.IntStream.range(0, 4097).mapToObj(i -> "table_" + i)
                    .toArray(String[]::new);
            peer.names(NativeMetadataProtocolPeer.TABLES, "table_name", tables);
            assertThatThrownBy(() -> connection.getMetaData().getTables("lakehouse", "public", null, null))
                    .isInstanceOfSatisfying(SQLException.class, failure -> assertThat(failure.getSQLState())
                            .isEqualTo("HY001"));
            assertThat(peer.cancellations()).isOne();
        }
    }

    @Test
    void exceedingDetachedByteLimitBeforeRowLimitReturnsNoPartialResults() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            String name = "a".repeat(4200);
            String[] tables = java.util.stream.IntStream.range(0, 4096).mapToObj(i -> name + i)
                    .toArray(String[]::new);
            peer.names(NativeMetadataProtocolPeer.TABLES, "table_name", tables);
            assertThatThrownBy(() -> connection.getMetaData().getTables("lakehouse", "public", null, null))
                    .isInstanceOfSatisfying(SQLException.class, failure -> assertThat(failure.getSQLState())
                            .isEqualTo("HY001"));
            assertThat(peer.cancellations()).isOne();
        }
    }

    /**
     * The type list a BI tool reads from {@code getTypeInfo()} must be the types this engine publishes, and
     * each row must agree with the JDBC code the same driver reports for a result column of that name. Before
     * this, {@code getTypeInfo()} listed five hand-kept types while {@code getColumns()} guessed from aliases,
     * so a tool could be told a 32-bit float is {@code Types.FLOAT} in one view and {@code Types.REAL} in the
     * other.
     */
    @Test
    void publishedTypeInfoAgreesWithTheResultTypeAuthority() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect();
             var types = connection.getMetaData().getTypeInfo()) {
            var listed = new java.util.LinkedHashMap<String, Integer>();
            while (types.next()) {
                listed.put(types.getString("TYPE_NAME"), types.getInt("DATA_TYPE"));
            }
            assertThat(listed.keySet()).contains("FLOAT", "DECIMAL(38,0)", "DATE", "TIME(6)", "TIMESTAMP(6)",
                    "TIMESTAMP_TZ(6)", "VARBINARY", "ARRAY(INTEGER)", "ROW(a INTEGER)", "MAP(VARCHAR,INTEGER)",
                    "VECTOR(1)", "UUID", "NULL_ONLY");
            assertThat(listed.get("FLOAT")).isEqualTo(Types.REAL);
            assertThat(listed.get("UUID")).isEqualTo(Types.OTHER);
            try (var columns = connection.getMetaData().getColumns("lakehouse", "public", "orders", null)) {
                while (columns.next()) {
                    Integer reported = listed.get(columns.getString("TYPE_NAME"));
                    if (reported != null) {
                        assertThat(columns.getInt("DATA_TYPE"))
                                .as(columns.getString("TYPE_NAME"))
                                .isEqualTo(reported);
                    }
                }
            }
        }
    }

    @Test
    void nativeTemporalAndBinaryTypeNamesKeepTheirJdbcTypes() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect()) {
            peer.describe(NativeMetadataProtocolPeer.ORDERS, List.of(List.of("instant", "TIMESTAMP_TZ"),
                    List.of("precise", "TIMESTAMP_NS"), List.of("payload", "VARBINARY"), List.of("hash", "FIXED")));
            try (var columns = connection.getMetaData().getColumns("lakehouse", "public", "orders", null)) {
                var types = new ArrayList<Integer>();
                var sizes = new ArrayList<Integer>();
                var digits = new ArrayList<Object>();
                while (columns.next()) {
                    types.add(columns.getInt("DATA_TYPE"));
                    sizes.add(columns.getInt("COLUMN_SIZE"));
                    digits.add(columns.getObject("DECIMAL_DIGITS"));
                }
                assertThat(types).containsExactly(Types.TIMESTAMP_WITH_TIMEZONE, Types.TIMESTAMP,
                        Types.VARBINARY, Types.BINARY);
                // A declared temporal scale is now reported instead of withheld; a type whose width the
                // connector never declared still reports none.
                assertThat(sizes).containsExactly(6, 9, 0, 0);
                assertThat(digits).containsExactly(6, 9, null, null);
            }
            peer.assertSequentialDrain();
        }
    }

    @Test
    void actualTlsAndFlightMetadataUseTheSameBoundedOwner(@TempDir Path directory) throws Exception {
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("jdbc-metadata", "localhost", false);
            var trustStore = directory.resolve("trust.jks");
            TestHttpsEndpoint.writeTrustStore(trustStore, authority.root(), "changeit".toCharArray());
            try (var peer = new NativeMetadataProtocolPeer(authority, identity, trustStore);
                 var connection = peer.connect()) {
                try (var columns = connection.getMetaData().getColumns("lakehouse", "public", "orders", null)) {
                    assertThat(names(columns, "COLUMN_NAME")).containsExactly(
                            "order_id", "customer_name", "amount", "unqualified_decimal");
                }
                peer.assertSequentialDrain();
            }
        }
    }

    private static void discover(DatabaseMetaData metadata, String operation) throws SQLException {
        var result = switch (operation) {
            case "catalogs" -> metadata.getCatalogs();
            case "schemas" -> metadata.getSchemas("lakehouse", null);
            case "tables" -> metadata.getTables("lakehouse", null, null, null);
            case "columns" -> metadata.getColumns("lakehouse", "public", "orders", null);
            default -> throw new IllegalArgumentException("Unknown operation");
        };
        try (result) {
            result.next();
        }
    }

    private static List<String> names(ResultSet rows, String column) throws SQLException {
        var result = new ArrayList<String>();
        while (rows.next()) result.add(rows.getString(column));
        return result;
    }
}
