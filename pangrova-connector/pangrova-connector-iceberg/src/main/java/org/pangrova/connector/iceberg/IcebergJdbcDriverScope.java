package org.pangrova.connector.iceberg;

import org.apache.iceberg.jdbc.UncheckedSQLException;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.postgresql.Driver;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.function.Supplier;

/** The official JDBC pool finds the driver of its private Iceberg installation for each new connection. */
final class IcebergJdbcDriverScope {
    private IcebergJdbcDriverScope() {}

    static Connection connect(String uri, Supplier<Connection> sdkConnect) {
        ClassLoader owner = IcebergJdbcDriverScope.class.getClassLoader();
        if (!uri.startsWith("jdbc:postgresql:") || owner == ConnectorFactory.class.getClassLoader()) {
            return sdkConnect.get();
        }
        // Never register or deregister a host-owned driver. The installed private driver must belong to this format.
        if (Driver.class.getClassLoader() != owner) return sdkConnect.get();
        return connectPrivatePostgres(sdkConnect);
    }

    /**
     * JDBC registration is necessary only during the original synchronous JdbcClientPool.newClient call.
     * Each installation has its own class and monitor; no globally registered driver outlives the connect.
     * Existing pooled connections use the official SDK normally, including its retry/reconnect behavior.
     */
    private static synchronized Connection connectPrivatePostgres(Supplier<Connection> sdkConnect) {
        Connection connection = null;
        try (var registration = Registration.open()) {
            connection = sdkConnect.get();
            return connection;
        } catch (RuntimeException | Error failure) {
            if (connection != null) ResourceCloser.closeOnFailure(failure, connection);
            throw failure;
        }
    }

    private static final class Registration implements AutoCloseable {
        static Registration open() {
            try {
                // pgjdbc may have registered during its own initialization. It is owned by this private loader.
                if (!Driver.isRegistered()) Driver.register();
                return new Registration();
            } catch (SQLException failure) {
                throw new UncheckedSQLException(failure, "Cannot register the private Iceberg PostgreSQL driver");
            }
        }

        @Override
        public void close() {
            try {
                Driver.deregister();
            } catch (SQLException failure) {
                throw new UncheckedSQLException(failure, "Cannot release the private Iceberg PostgreSQL driver");
            }
        }
    }
}
