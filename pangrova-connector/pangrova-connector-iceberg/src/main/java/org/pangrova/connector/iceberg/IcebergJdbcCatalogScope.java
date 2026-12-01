package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ClientPool;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.jdbc.JdbcClientPool;
import org.apache.iceberg.jdbc.UncheckedSQLException;
import org.apache.iceberg.util.PropertyUtil;
import org.pangrova.common.lifecycle.ResourceCloser;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Exact physical JDBC catalog initialization using the official Iceberg client-pool extension.
 * Iceberg 1.12's bootstrap metadata probes use JDBC patterns without a schema. The facade scopes
 * only those discovery calls; the SDK still owns DDL, SQL transactions, pointer CAS and retry.
 */
final class IcebergJdbcCatalogScope {
    private static final String CATALOG_TABLE = "iceberg_tables";
    private static final String NAMESPACE_TABLE = "iceberg_namespace_properties";
    private static final long BOOTSTRAP_LOCK_NAMESPACE = 207578820L;
    private static final int BOOTSTRAP_LOCK_TIMEOUT_SECONDS = 30;

    private IcebergJdbcCatalogScope() {}

    /** The returned object is the official, unmodified SDK JdbcCatalog. */
    static JdbcCatalog open(String name, Map<String, String> properties, Configuration conf, FileIO provided) {
        var pool = new ScopedClientPool(properties.get("uri"), properties);
        FileIO selected = provided;
        JdbcCatalog catalog = null;
        try {
            if (selected == null) {
                selected = CatalogUtil.loadFileIO(properties.getOrDefault("io-impl", HadoopFileIO.class.getName()),
                        properties, conf);
            }
            FileIO owned = selected;
            catalog = new JdbcCatalog(ignored -> owned, ignored -> pool, true);
            catalog.setConf(conf);
            try (var bootstrap = BootstrapLock.acquire(pool, properties.get("uri"))) {
                if (!PropertyUtil.propertyAsBoolean(properties, "jdbc.init-catalog-tables", true)) {
                    // An explicitly pre-provisioned catalog must not search another schema for either table.
                    pool.requireCatalogTables();
                }
                catalog.initialize(name, properties);
                pool.requireCatalogTables();
            }
            pool.finishInitialization();
            return catalog;
        } catch (RuntimeException | Error failure) {
            if (catalog != null) ResourceCloser.closeOnFailure(failure, catalog);
            ResourceCloser.closeOnFailure(failure, pool);
            if (provided == null && selected != null) ResourceCloser.closeOnFailure(failure, selected);
            throw failure;
        }
    }

    /** Serializes only the official PostgreSQL schema bootstrap, never normal catalog operations. */
    private static final class BootstrapLock implements AutoCloseable {
        private final Connection connection;

        private BootstrapLock(Connection connection) { this.connection = connection; }

        static BootstrapLock acquire(ScopedClientPool pool, String uri) {
            // The official V0-to-V1 ALTER is check-then-act. PostgreSQL initializers in independent
            // processes must serialize that original SDK sequence in the same physical database/schema.
            if (!uri.startsWith("jdbc:postgresql:")) return new BootstrapLock(null);
            Connection connection = pool.newClient(); // A dedicated session, independent of configured pool size.
            try {
                String schema = pool.requireIdentity(connection, connection.getMetaData()).schema();
                connection.setAutoCommit(false);
                try (var lock = connection.prepareStatement(
                        "SELECT pg_advisory_xact_lock(hashtextextended(?, ?))")) {
                    lock.setString(1, schema);
                    lock.setLong(2, BOOTSTRAP_LOCK_NAMESPACE);
                    lock.setQueryTimeout(BOOTSTRAP_LOCK_TIMEOUT_SECONDS);
                    try (var result = lock.executeQuery()) {
                        if (!result.next()) throw new IllegalStateException("Iceberg JDBC bootstrap lock not acquired");
                    }
                }
                return new BootstrapLock(connection);
            } catch (SQLException failure) {
                ResourceCloser.closeOnFailure(failure, connection);
                throw new UncheckedSQLException(failure, "Cannot acquire exact Iceberg JDBC schema bootstrap lock");
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, connection);
                throw failure;
            }
        }

        @Override public void close() {
            if (connection == null) return;
            try (var locked = connection) {
                locked.rollback(); // The advisory lock is transaction-scoped and also releases on session loss.
            } catch (SQLException failure) {
                throw new UncheckedSQLException(failure, "Cannot release Iceberg JDBC schema bootstrap lock");
            }
        }
    }

    private static final class ScopedClientPool extends JdbcClientPool {
        private Identity identity;
        private volatile boolean initializing = true;

        private ScopedClientPool(String uri, Map<String, String> properties) {
            super(uri, properties);
        }

        @Override protected Connection newClient() {
            Connection connection = super.newClient();
            try {
                requireIdentity(connection, connection.getMetaData());
                return connection;
            } catch (SQLException failure) {
                ResourceCloser.closeOnFailure(failure, connection);
                throw new UncheckedSQLException(failure, "Cannot observe the exact Iceberg JDBC catalog scope");
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, connection);
                throw failure;
            }
        }

        private synchronized Identity requireIdentity(Connection connection, DatabaseMetaData metadata)
                throws SQLException {
            Identity actual = Identity.observe(connection, metadata);
            if (identity == null) identity = actual;
            if (!identity.equals(actual)) throw new IllegalStateException("Iceberg JDBC catalog scope changed");
            return identity;
        }

        @Override public <R> R run(ClientPool.Action<R, Connection, SQLException> action, boolean retry)
                throws SQLException, InterruptedException {
            if (!initializing) return super.run(action, retry);
            return super.run(connection -> {
                try {
                    return action.run(scopedConnection(connection));
                } catch (MetadataLookupFailure failure) {
                    // Iceberg's existence predicate treats SQLException as absence. Lift the error
                    // outside that predicate, then restore the SDK's normal pool retry semantics.
                    throw (SQLException) failure.getCause();
                }
            }, retry);
        }

        private Connection scopedConnection(Connection connection) {
            return proxy(Connection.class, (ignored, method, arguments) -> {
                if (method.getName().equals("getMetaData") && method.getParameterCount() == 0) {
                    try {
                        DatabaseMetaData metadata = connection.getMetaData();
                        return scopedMetadata(metadata, requireIdentity(connection, metadata));
                    } catch (SQLException failure) {
                        throw new MetadataLookupFailure(failure);
                    }
                }
                return invoke(connection, method, arguments);
            });
        }

        private void requireCatalogTables() {
            try {
                run(connection -> {
                    var metadata = connection.getMetaData();
                    for (String table : new String[] {CATALOG_TABLE, NAMESPACE_TABLE}) {
                        try (var rows = metadata.getTables(null, null, table, null)) {
                            if (!rows.next()) throw new IllegalStateException("Iceberg JDBC schema lacks " + table);
                        }
                    }
                    return null;
                });
            } catch (SQLException failure) {
                throw new UncheckedSQLException(failure, "Cannot verify the exact Iceberg JDBC catalog tables");
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted checking the Iceberg JDBC catalog scope", failure);
            }
        }

        private void finishInitialization() { initializing = false; }
    }

    private record Identity(String catalog, String schema) {
        static Identity observe(Connection connection, DatabaseMetaData metadata) throws SQLException {
            return new Identity(metadata.supportsCatalogsInTableDefinitions()
                    ? requireName(connection.getCatalog(), "catalog") : null,
                    metadata.supportsSchemasInTableDefinitions()
                            ? requireName(connection.getSchema(), "schema") : null);
        }

        private static String requireName(String value, String kind) {
            if (value == null || value.isBlank()) {
                throw new IllegalStateException("Cannot determine the exact current Iceberg JDBC " + kind);
            }
            return value;
        }
    }

    private static DatabaseMetaData scopedMetadata(DatabaseMetaData metadata, Identity identity) {
        return proxy(DatabaseMetaData.class, (ignored, method, arguments) -> {
            try {
                if (method.getName().equals("getTables") && unqualified(arguments)) {
                    String table = identifier(metadata, (String) arguments[2]);
                    return exactTables(metadata, identity, table, (String[]) arguments[3]);
                }
                if (method.getName().equals("getColumns") && unqualified(arguments)) {
                    String table = identifier(metadata, (String) arguments[2]);
                    String column = identifier(metadata, (String) arguments[3]);
                    // No ALTER of a same-named table discovered through another search-path schema.
                    try (var tables = exactTables(metadata, identity, table, null)) {
                        if (!tables.next()) throw new IllegalStateException("Iceberg JDBC schema lacks " + table);
                    }
                    var rows = metadata.getColumns(identity.catalog(), pattern(metadata, identity.schema()),
                            pattern(metadata, table), pattern(metadata, column));
                    return exactRows(rows, identity, table, column);
                }
            } catch (SQLException failure) {
                throw new MetadataLookupFailure(failure);
            }
            return invoke(metadata, method, arguments);
        });
    }

    private static boolean unqualified(Object[] arguments) {
        return arguments != null && arguments.length == 4 && arguments[0] == null && arguments[1] == null;
    }

    private static ResultSet exactTables(DatabaseMetaData metadata, Identity identity, String table, String[] types)
            throws SQLException {
        var rows = metadata.getTables(identity.catalog(), pattern(metadata, identity.schema()),
                pattern(metadata, table), types);
        return exactRows(rows, identity, table, null);
    }

    private static String identifier(DatabaseMetaData metadata, String name) throws SQLException {
        Objects.requireNonNull(name, "An exact Iceberg JDBC identifier is required");
        if (metadata.storesUpperCaseIdentifiers()) return name.toUpperCase(Locale.ROOT);
        if (metadata.storesLowerCaseIdentifiers()) return name.toLowerCase(Locale.ROOT);
        return name;
    }

    private static String pattern(DatabaseMetaData metadata, String name) throws SQLException {
        if (name == null) return null;
        String escape = metadata.getSearchStringEscape();
        if (escape == null || escape.isEmpty()) return name; // Exact result-row validation remains mandatory.
        var result = new StringBuilder(name.length());
        for (int index = 0; index < name.length();) {
            if (name.startsWith(escape, index)) {
                result.append(escape).append(escape);
                index += escape.length();
            } else {
                char character = name.charAt(index++);
                if (character == '%' || character == '_') result.append(escape);
                result.append(character);
            }
        }
        return result.toString();
    }

    private static ResultSet exactRows(ResultSet rows, Identity identity, String table, String column) {
        try {
            return proxy(ResultSet.class, (ignored, method, arguments) -> {
                try {
                    if (method.getName().equals("next") && method.getParameterCount() == 0) {
                        while (rows.next()) {
                            if (matches(rows, identity, table, column)) return true;
                        }
                        return false;
                    }
                    return invoke(rows, method, arguments);
                } catch (SQLException failure) {
                    throw new MetadataLookupFailure(failure);
                }
            });
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, rows);
            throw failure;
        }
    }

    private static boolean matches(ResultSet rows, Identity identity, String table, String column) throws SQLException {
        return (identity.catalog() == null || identity.catalog().equals(rows.getString("TABLE_CAT")))
                && (identity.schema() == null || identity.schema().equals(rows.getString("TABLE_SCHEM")))
                && table.equals(rows.getString("TABLE_NAME"))
                && (column == null || column.equals(rows.getString("COLUMN_NAME")));
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }

    private static Object invoke(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private static final class MetadataLookupFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private MetadataLookupFailure(SQLException cause) { super(cause); }
    }
}
