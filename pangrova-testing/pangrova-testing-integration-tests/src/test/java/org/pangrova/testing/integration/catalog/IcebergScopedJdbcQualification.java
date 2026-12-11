package org.pangrova.testing.integration.catalog;

import org.pangrova.batch.api.page.Page;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Explicit qualification of the official JDBC SDK in a physically installed, SDK-free host role. */
public final class IcebergScopedJdbcQualification {
    private static final Logger LOG = LoggerFactory.getLogger(IcebergScopedJdbcQualification.class);
    private static final SchemaTableName TABLE = new SchemaTableName("db", "docs");

    private IcebergScopedJdbcQualification() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("Expected installed plugin root and fresh scratch path");
        Path plugins = Path.of(args[0]).toRealPath();
        Path scratch = Files.createDirectory(Path.of(args[1]));
        String url = System.getenv("PANGROVA_TEST_PG_URL");
        var db = url == null ? MigratedPostgres.create() : MigratedPostgres.create(url,
                System.getenv("PANGROVA_TEST_PG_USER"), System.getenv("PANGROVA_TEST_PG_PASSWORD"));
        exercise(db, scratch, plugins);
        LOG.info("event=isolated_iceberg_jdbc_qualified catalogs=4 independentLoaders=2 privateDriverRegistered=false");
    }

    private record Opened(CatalogHandle handle, ConnectorSession session, ClassLoader owner, long snapshot)
            implements AutoCloseable {
        @Override public void close() { handle.shutdown(); }
    }

    static void exercise(DataSource db, Path scratch, Path plugins) throws Exception {
        ClassLoader host = IcebergScopedJdbcQualification.class.getClassLoader();
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        assertThatThrownBy(() -> host.loadClass("org.apache.iceberg.Table")).isInstanceOf(ClassNotFoundException.class);
        var hostDriver = host.loadClass("org.postgresql.Driver");
        Object hostRegistered = hostDriver.getMethod("isRegistered").invoke(null);
        var firstRole = factory(host, plugins);
        var independentRole = factory(host, plugins);
        ClassLoader secondOwner;
        String service = "META-INF/services/org.pangrova.connector.api.plugin.ConnectorFactory";
        try {
            try (var independent = create(independentRole, db, scratch, "jdbc_independent", 404)) {
                secondOwner = independent.owner();
                ClassLoader firstOwner = exerciseSharedLoader(firstRole, db, scratch, host, secondOwner);
                firstRole.shutdown();
                assertThat(firstOwner.getResource(service)).isNull();
                assertThat(read(independent)).containsExactly(404L);
                assertPrivateDriverReleased(secondOwner);
            }
        } finally {
            try {
                firstRole.shutdown();
            } finally {
                independentRole.shutdown();
            }
        }
        assertThat(secondOwner.getResource(service)).isNull();
        assertThat(hostDriver.getMethod("isRegistered").invoke(null)).isEqualTo(hostRegistered);
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
    }

    private static ClassLoader exerciseSharedLoader(PluginConnectorHandleFactory firstRole, DataSource db,
            Path scratch, ClassLoader host, ClassLoader secondOwner) throws Exception {
        ClassLoader firstOwner;
        try (var second = create(firstRole, db, scratch, "jdbc_second", 202)) {
            firstOwner = second.owner();
            assertThat(firstOwner).isNotSameAs(host).isNotSameAs(secondOwner);
            assertThat(firstOwner.loadClass("org.postgresql.Driver"))
                    .isNotSameAs(secondOwner.loadClass("org.postgresql.Driver"));
            try (var first = create(firstRole, db, scratch, "jdbc_first", 101)) {
                assertThat(first.owner()).isSameAs(firstOwner);
                assertThat(read(first)).containsExactly(101L);
            }
            // Closing a neighbor must neither remove the SDK owner nor prevent new connections.
            assertThat(read(second)).containsExactly(202L);
            assertPrivateDriverReleased(firstOwner);
            try (var third = create(firstRole, db, scratch, "jdbc_third", 303)) {
                assertThat(third.owner()).isSameAs(firstOwner);
                assertThat(read(third)).containsExactly(303L);
            }
            assertThat(read(second)).containsExactly(202L);
            assertPrivateDriverReleased(firstOwner);
        }
        return firstOwner;
    }

    private static PluginConnectorHandleFactory factory(ClassLoader host, Path root) {
        return new PluginConnectorHandleFactory(host, new SecretResolverRegistry(), ignored -> Optional.empty(),
                ignored -> Optional.empty(), Optional.of(root));
    }

    private static Opened create(PluginConnectorHandleFactory factory, DataSource db, Path scratch, String name,
            long value) throws Exception {
        var properties = new HashMap<String, String>();
        properties.put("type", "jdbc");
        properties.put("warehouse", Files.createDirectory(scratch.resolve(name)).toUri().toString());
        try (var connection = db.getConnection()) {
            properties.put("uri", connection.getMetaData().getURL().split("\\?", 2)[0]);
            properties.put("jdbc.user", connection.getMetaData().getUserName());
            properties.put("jdbc.schema-version", "V1");
            properties.put("jdbc.currentSchema", connection.getSchema());
        }
        String password = System.getenv("PANGROVA_TEST_PG_PASSWORD");
        if (db instanceof org.postgresql.ds.PGSimpleDataSource pg && pg.getPassword() != null) {
            password = pg.getPassword();
        }
        if (password != null) properties.put("jdbc.password", password);
        var descriptor = factory.sealForPublication(new CatalogDescriptor(name, CatalogType.CONNECTOR, "iceberg",
                CatalogState.ACTIVE, properties, "", Set.of("fixture")));
        var handle = factory.create(descriptor);
        boolean open = false;
        try {
            var session = session(name);
            var metadata = handle.getMetadata(session);
            metadata.createSchema(session, TABLE.schema(), Map.of());
            var definition = new ConnectorTableMetadata(TABLE, List.of("id"),
                    List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)), Map.of("format-version", "2"));
            var output = metadata.createTable(session, definition);
            byte[] fragment;
            try (var sink = handle.getPageSinkProvider().createPageSink(ConnectorTransactionHandle.empty(), session,
                    output)) {
                sink.appendPage(new Page(definition.columns(), List.of(TypedRow.builder().putRaw("id", value).build())));
                fragment = sink.finishWithMetadata();
            }
            metadata.finishDistributedWrite(session, output, List.of(fragment));
            var table = metadata.getTableHandle(session, TABLE);
            var owner = table.getClass().getClassLoader();
            assertThat(owner.loadClass("org.apache.iceberg.Table").getClassLoader()).isSameAs(owner);
            assertThat(owner.loadClass("org.postgresql.Driver").getClassLoader()).isSameAs(owner);
            assertPrivateDriverReleased(owner);
            long snapshot = metadata.bindRead(session, table).snapshotId().orElseThrow();
            open = true;
            return new Opened(handle, session, owner, snapshot);
        } finally {
            if (!open) handle.shutdown();
        }
    }

    private static void assertPrivateDriverReleased(ClassLoader owner) throws Exception {
        // Invoke the official pgjdbc public registration status in its actual owning loader.
        var driver = owner.loadClass("org.postgresql.Driver");
        assertThat(driver.getMethod("isRegistered").invoke(null)).isEqualTo(false);
    }

    private static List<Long> read(Opened catalog) {
        var handle = catalog.handle();
        var session = catalog.session();
        var metadata = handle.getMetadata(session);
        var table = metadata.getTableHandle(session, TABLE).withTimeTravelSnapshot(Long.toString(catalog.snapshot()));
        var selected = metadata.bindRead(session, table);
        var column = metadata.getColumnHandles(session, selected.handle()).get("id");
        var transaction = ConnectorTransactionHandle.empty();
        var splits = handle.getSplitManager().getBoundSplits(transaction, session, metadata, selected, null,
                Constraint.EMPTY, SplitPlanningBudget.standard());
        var rows = new ArrayList<Long>();
        try {
            while (!splits.isFinished()) {
                for (var split : splits.getNextBatch(128)) {
                    var reader = handle.getPageSourceProvider().createPageSource(transaction, session, split,
                            selected.handle(), List.of(column), null);
                    try {
                        while (!reader.isFinished()) {
                            var page = reader.getNextPage();
                            if (page != null) {
                                for (var row : page.rows()) rows.add(row.getLong("id"));
                            }
                        }
                    } finally {
                        reader.close();
                    }
                }
            }
        } finally {
            splits.close();
        }
        return rows;
    }

    private static ConnectorSession session(String catalog) {
        return new ConnectorSession() {
            @Override public String getUser() { return "fixture"; }
            @Override public Optional<String> getCatalog() { return Optional.of(catalog); }
            @Override public Optional<String> getSchema() { return Optional.of(TABLE.schema()); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "fixture"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }
}
