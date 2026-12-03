package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real official Iceberg JDBC metadata discovery, SQL DDL, physical Parquet rows and independent catalog owners. */
class IcebergJdbcCatalogScopeIntegrationTest extends ContainerTestBase {
    private static final String CATALOG = "scoped-catalog";
    private static final TableIdentifier TABLE = TableIdentifier.of("data", "events");
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final ConnectorSession READER = new ConnectorSession() {
        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
        @Override public Optional<String> getSchema() { return Optional.of("data"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "fixture"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    };
    @TempDir Path warehouse;

    @Test
    void exactPhysicalSchemaAndCaseDoNotBorrowAnotherCatalogsTablesDuringCreateOrUpgrade() throws Exception {
        var postgres = IcebergJdbcTestDatabase.instance();
        verify(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), warehouse);
    }

    @Test
    void independentInitializersOfTheSamePhysicalSchemaConvergeOnTheOfficialV1Catalog() throws Exception {
        var postgres = IcebergJdbcTestDatabase.instance();
        verifyConcurrent(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), warehouse);
    }

    static void verify(String uri, String user, String password, Path warehouse) throws Exception {
        try (var fixture = new Fixture(uri, user, password, warehouse)) {
            String first = fixture.schema("Scope_A_%");
            String second = fixture.schema("ScopeXA");
            String absent = fixture.schema("Scope_missing_");
            fixture.execute(first, "CREATE TABLE \"ICEBERG_TABLES\" (id BIGINT)");
            fixture.execute(first, "CREATE TABLE icebergXtables (id BIGINT)");
            fixture.execute(first, "CREATE TABLE icebergXnamespaceXproperties (id BIGINT)");
            try (var original = fixture.catalog(first, "V0", true)) {
                assertThat(original.getClass()).isEqualTo(JdbcCatalog.class);
                create(original, 11);
                assertThat(fixture.columns(first, "iceberg_tables")).doesNotContain("iceberg_type");
            }
            fixture.execute(first, "ALTER TABLE iceberg_tables ADD COLUMN icebergXtype VARCHAR(5)");
            try (var other = fixture.catalog(second, "V1", true)) {
                create(other, 22);
                assertThat(fixture.columns(second, "iceberg_tables")).contains("iceberg_type");
                try (var upgraded = fixture.catalog(first, "V1", true)) {
                    assertThat(fixture.columns(first, "iceberg_tables")).contains("iceberg_type", "icebergxtype");
                    assertThat(read(upgraded.loadTable(TABLE))).containsExactly(11L);
                    assertThat(read(other.loadTable(TABLE))).containsExactly(22L);
                    assertThat(upgraded.loadTable(TABLE).location()).isNotEqualTo(other.loadTable(TABLE).location());
                    verifyFactory(fixture, first, upgraded.loadTable(TABLE));
                    verifyFactory(fixture, second, other.loadTable(TABLE));
                    assertThat(fixture.columns(first, "ICEBERG_TABLES")).containsExactly("id");
                    assertThat(fixture.columns(first, "icebergxtables")).containsExactly("id");
                    assertThat(fixture.columns(first, "icebergxnamespacexproperties")).containsExactly("id");
                    // Explicit pre-provisioning cannot borrow a later valid schema in the search path.
                    assertThatThrownBy(() -> fixture.catalog(List.of(absent, second), "V1", false))
                            .hasMessageContaining("Iceberg JDBC schema lacks iceberg_tables");
                    assertThat(fixture.columns(absent, "iceberg_tables")).isEmpty();
                    assertThat(read(other.loadTable(TABLE))).containsExactly(22L);
                    // The failed startup releases its exact bootstrap owner; the correct empty schema can initialize.
                    verifyRecovered(fixture, absent);
                }
            }
        }
    }

    private static void verifyFactory(Fixture fixture, String schema, Table expected) {
        var connector = new IcebergConnectorFactory().create(CATALOG, fixture.properties(List.of(schema), "V1", false), null);
        try {
            var metadata = connector.getMetadata(READER);
            assertThat(metadata.supportsExactTableNameLookup()).isTrue();
            var handle = (IcebergTableHandle) metadata.getTableHandle(READER, new SchemaTableName("data", "events"));
            assertThat(handle.tableLocation()).isEqualTo(expected.location());
            assertThat(metadata.bindRead(READER, handle).snapshotId()).hasValue(expected.currentSnapshot().snapshotId());
        } finally {
            connector.shutdown();
        }
    }

    private static void verifyRecovered(Fixture fixture, String schema) throws IOException {
        try (var recovered = fixture.catalog(schema, "V1", true)) {
            create(recovered, 44);
            assertThat(read(recovered.loadTable(TABLE))).containsExactly(44L);
        }
    }

    static void verifyConcurrent(String uri, String user, String password, Path warehouse) throws Exception {
        try (var fixture = new Fixture(uri, user, password, warehouse)) {
            for (int attempt = 0; attempt < 3; attempt++) {
                String name = fixture.schema("concurrent_");
                try (var original = fixture.catalog(name, "V0", true)) {
                    create(original, 33);
                }
                var executor = Executors.newFixedThreadPool(2);
                var start = new CyclicBarrier(2);
                try {
                    var left = executor.submit(() -> {
                        start.await(10, TimeUnit.SECONDS);
                        try (var catalog = fixture.catalog(name, "V1", true)) {
                            return read(catalog.loadTable(TABLE));
                        }
                    });
                    var right = executor.submit(() -> {
                        start.await(10, TimeUnit.SECONDS);
                        try (var catalog = fixture.catalog(name, "V1", true)) {
                            return read(catalog.loadTable(TABLE));
                        }
                    });
                    assertThat(left.get(30, TimeUnit.SECONDS)).containsExactly(33L);
                    assertThat(right.get(30, TimeUnit.SECONDS)).containsExactly(33L);
                } finally {
                    executor.shutdownNow();
                    assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
                }
                assertThat(fixture.columns(name, "iceberg_tables")).contains("iceberg_type");
            }
        }
    }

    private static void create(JdbcCatalog catalog, long value) throws IOException {
        catalog.createNamespace(Namespace.of("data"));
        var table = catalog.createTable(TABLE, SCHEMA);
        var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/row.parquet"))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create).withSpec(table.spec()).build();
        try (writer) {
            var row = GenericRecord.create(SCHEMA);
            row.setField("id", value);
            writer.write(row);
        }
        assertThat(writer.toDataFile().format()).isEqualTo(FileFormat.PARQUET);
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<Long> read(Table table) throws IOException {
        var values = new ArrayList<Long>();
        try (var rows = IcebergGenerics.read(table).build()) {
            for (var row : rows) values.add((Long) row.getField("id"));
        }
        return List.copyOf(values);
    }

    private static final class Fixture implements AutoCloseable {
        private final String uri;
        private final String user;
        private final String password;
        private final Path warehouse;
        private final List<String> names = new ArrayList<>();
        private final Map<String, Path> locations = new HashMap<>();

        private Fixture(String uri, String user, String password, Path warehouse) {
            this.uri = uri;
            this.user = user;
            this.password = password;
            this.warehouse = warehouse;
        }

        private String schema(String prefix) throws SQLException {
            String name = prefix + UUID.randomUUID().toString().replace("-", "");
            try (var connection = connection(List.of("public")); var statement = connection.createStatement()) {
                statement.execute("CREATE SCHEMA " + quote(name));
            }
            names.add(name);
            locations.put(name, warehouse.resolve("warehouse-" + UUID.randomUUID()));
            return name;
        }

        private Connection connection(List<String> searchPath) throws SQLException {
            return DriverManager.getConnection(url(searchPath), user, password);
        }

        private String url(List<String> searchPath) {
            String exact = String.join(",", searchPath.stream().map(Fixture::quote).toList());
            return uri + (uri.contains("?") ? "&" : "?") + "currentSchema="
                    + URLEncoder.encode(exact, StandardCharsets.UTF_8);
        }

        private JdbcCatalog catalog(String schema, String version, boolean initialize) {
            return catalog(List.of(schema), version, initialize);
        }

        private JdbcCatalog catalog(List<String> searchPath, String version, boolean initialize) {
            var config = new Configuration();
            config.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
            config.setBoolean("fs.file.impl.disable.cache", true);
            return IcebergJdbcCatalogScope.open(CATALOG, properties(searchPath, version, initialize), config, null);
        }

        private Map<String, String> properties(List<String> searchPath, String version, boolean initialize) {
            return Map.of("type", "jdbc", "uri", url(searchPath),
                    "warehouse", locations.get(searchPath.get(0)).toString(), "jdbc.user", user,
                    "jdbc.password", password, "jdbc.schema-version", version,
                    "jdbc.init-catalog-tables", Boolean.toString(initialize));
        }

        private void execute(String schema, String sql) throws SQLException {
            try (var connection = connection(List.of(schema)); var statement = connection.createStatement()) {
                assertThat(connection.getSchema()).isEqualTo(schema);
                statement.execute(sql);
            }
        }

        private List<String> columns(String schema, String table) throws SQLException {
            try (var connection = connection(List.of("public")); var statement = connection.prepareStatement("""
                    SELECT column_name FROM information_schema.columns
                    WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position
                    """)) {
                statement.setString(1, schema);
                statement.setString(2, table);
                var values = new ArrayList<String>();
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) values.add(rows.getString(1));
                }
                return List.copyOf(values);
            }
        }

        private static String quote(String name) { return "\"" + name.replace("\"", "\"\"") + "\""; }

        @Override public void close() throws SQLException {
            try (var connection = connection(List.of("public")); var statement = connection.createStatement()) {
                for (String name : names) statement.execute("DROP SCHEMA " + quote(name) + " CASCADE");
            }
        }
    }
}
