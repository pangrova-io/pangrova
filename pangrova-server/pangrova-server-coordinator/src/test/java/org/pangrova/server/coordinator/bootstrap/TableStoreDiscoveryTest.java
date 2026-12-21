package org.pangrova.server.coordinator.bootstrap;

import java.io.IOException;
import java.io.PrintWriter;
import java.net.URL;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Enumeration;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.pangrova.persistence.table.api.provider.TableStoreFactory;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.persistence.table.postgresql.policy.PostgresTablePolicyRepository;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.persistence.table.postgresql.statistics.JdbcTableControlStatisticsStore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TableStoreDiscoveryTest {
    @Test
    void coordinatorResolvesTheEntirePostgresAuthority() {
        var stores = CoordinatorBootstrap.loadTableStores(getClass().getClassLoader(), new UnopenedDataSource());
        assertThat(stores.control()).isInstanceOf(JdbcTableControlStore.class);
        assertThat(stores.statistics()).isInstanceOf(JdbcTableControlStatisticsStore.class);
        assertThat(stores.governance()).isInstanceOf(PostgresTablePolicyRepository.class);
        assertThat(stores.maintenance()).isInstanceOf(JdbcTableControlMaintenanceStore.class);
    }

    @Test
    void incompatibleInstalledFactoryRejectsStartupBeforeRepositoryCreation(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var path = directory.resolve("META-INF/services/" + TableStoreFactory.class.getName());
        java.nio.file.Files.createDirectories(path.getParent());
        java.nio.file.Files.writeString(path, FutureStoreFactory.class.getName());
        try (var loader = new java.net.URLClassLoader(new URL[]{directory.toUri().toURL()}, getClass().getClassLoader())) {
            assertThatThrownBy(() -> CoordinatorBootstrap.loadTableStores(loader, new UnopenedDataSource()))
                    .hasMessageContaining("Incompatible table storage provider: future");
        }
    }

    public static final class FutureStoreFactory implements TableStoreFactory {
        public String identifier() { return "future"; }
        public int apiVersion() { return API_VERSION + 1; }
        public org.pangrova.persistence.table.api.provider.TableStores create(java.util.Optional<javax.sql.DataSource> source) {
            throw new AssertionError("Incompatible provider created stores");
        }
    }

    @Test
    void missingDescriptorFailsStartup() {
        String descriptor = "META-INF/services/" + TableStoreFactory.class.getName();
        ClassLoader noTableProviders = new ClassLoader(getClass().getClassLoader()) {
            @Override
            public Enumeration<URL> getResources(String name) throws IOException {
                return descriptor.equals(name) ? Collections.emptyEnumeration() : super.getResources(name);
            }
        };
        assertThatThrownBy(() -> CoordinatorBootstrap.loadTableStores(noTableProviders, new UnopenedDataSource()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Missing PostgreSQL table storage provider");
    }

    /** Proves store discovery never borrows a connection from the deployment DataSource. */
    private static final class UnopenedDataSource implements DataSource {
        @Override public Connection getConnection() throws SQLException {
            throw new SQLException("Table store discovery must not open a connection");
        }
        @Override public Connection getConnection(String user, String password) throws SQLException {
            return getConnection();
        }
        @Override public PrintWriter getLogWriter() { return null; }
        @Override public void setLogWriter(PrintWriter out) { }
        @Override public void setLoginTimeout(int seconds) { }
        @Override public int getLoginTimeout() { return 0; }
        @Override public Logger getParentLogger() { return Logger.getLogger(Logger.GLOBAL_LOGGER_NAME); }
        @Override public <T> T unwrap(Class<T> iface) throws SQLException {
            throw new SQLException("Not a wrapper for " + iface);
        }
        @Override public boolean isWrapperFor(Class<?> iface) { return false; }
    }
}
