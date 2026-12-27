package org.pangrova.persistence.security.postgresql.transaction;

import org.pangrova.security.api.authorization.AuthorizationPublication;
import org.pangrova.security.api.exception.AccessDeniedException;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.OptionalLong;

/** PostgreSQL transaction lock shared by publication and every authority mutation. */
public final class AuthorizationTransactionGate {
    private static final String SHARED_LOCK = "SELECT pg_advisory_xact_lock_shared(207578817, 1)";
    private static final String EXCLUSIVE_LOCK = "SELECT pg_advisory_xact_lock(207578817, 1)";

    private AuthorizationTransactionGate() {}

    /** The process supplies one fixed transaction source to the gate and all participating stores. */
    public static AuthorizationPublication order(DataSource source) {
        return new Order(source);
    }

    private static final class Order implements AuthorizationPublication {
        private final DataSource source;

        private Order(DataSource source) {
            this.source = Objects.requireNonNull(source);
        }

        @Override
        public void requireSameOrder(AuthorizationPublication other) {
            if (!(other instanceof Order order) || source != order.source) {
                throw new AccessDeniedException("External media authorization and publication use separate orders");
            }
        }
    }

    /** Acquires the gate before any job, descriptor or publication row lock. */
    public static void lockPublication(Connection connection) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalStateException("Publication authority requires an explicit transaction");
        }
        execute(connection, SHARED_LOCK);
    }

    /** Current revision advanced by every authority mutation, read under the caller's publication lock. */
    public static OptionalLong revision(Connection connection) throws SQLException {
        try (var query = connection.createStatement();
                var row = query.executeQuery("SELECT revision FROM pangrova_authorization_revision WHERE singleton")) {
            if (!row.next()) return OptionalLong.empty();
            long value = row.getLong(1);
            return value > 0 ? OptionalLong.of(value) : OptionalLong.empty();
        }
    }

    /** Requires a complete revision for the current publication. */
    public static long requireRevision(Connection connection) throws SQLException {
        return revision(connection).orElseThrow(() ->
                new IllegalStateException("Original publication authorization revision is missing"));
    }

    /** Acquires the mutation gate before schema or authority row locks. Ordinary query reads do not use it. */
    public static void lockMutation(Connection connection) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalStateException("Authority mutation requires an explicit transaction");
        }
        execute(connection, EXCLUSIVE_LOCK);
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
