package org.pangrova.testing.testkit.postgres;

import org.postgresql.ds.PGSimpleDataSource;

import java.sql.SQLException;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

/** Test-only database isolation inside a caller-owned PostgreSQL instance. */
public final class PostgresTestDatabases {
    private static final String FIXED_POSTGRES_PROPERTY = "pangrova.test.postgres.fixed16";
    private static final int FIXED_SERVER_VERSION = 160016;

    private PostgresTestDatabases() {}

    static String containerImage() {
        return Boolean.getBoolean(FIXED_POSTGRES_PROPERTY) ? "postgres:16.16-alpine" : "postgres:16-alpine";
    }

    /**
     * Creates a fresh database and the existing per-test default schema contract.
     * Tests applying the canonical migration bundle must not share a database:
     * some production objects are deliberately in fixed, qualified schemas.
     * The caller owns the ephemeral PostgreSQL instance and its final cleanup.
     */
    public static PGSimpleDataSource create(PGSimpleDataSource administrator) throws SQLException {
        return create(administrator, "");
    }

    /**
     * Creates a fresh database that keeps {@code public} as its default schema.
     * Tests exercising the fixed public identities shared by the canonical and shuffle
     * migration chains must use this instead of {@link #create}, whose generated default
     * schema would leave those objects unreachable under their production names.
     */
    public static PGSimpleDataSource createProductionTopology(
            PGSimpleDataSource administrator, String prefix) throws SQLException {
        return create(administrator, prefix, false);
    }

    /** Creates a fresh database with a descriptive, identifier-safe test label. */
    public static PGSimpleDataSource create(PGSimpleDataSource administrator, String prefix) throws SQLException {
        return create(administrator, prefix, true);
    }

    private static PGSimpleDataSource create(PGSimpleDataSource administrator, String prefix, boolean isolatedSchema)
            throws SQLException {
        Objects.requireNonNull(administrator, "test database administrator");
        String normalized = Objects.requireNonNull(prefix, "test database label").toLowerCase(Locale.ROOT);
        // Numeric conversion constructs only identifier-safe ASCII. Limiting the
        // label to 24 characters also keeps the database/schema name at <= 63.
        var identifier = new StringBuilder("test_");
        for (int index = 0; index < Math.min(normalized.length(), 24); index++) {
            char character = normalized.charAt(index);
            if (character >= 'a' && character <= 'z') {
                identifier.append(Integer.toString(character - 'a' + 10, 36));
            } else if (character >= '0' && character <= '9') {
                identifier.append(Integer.toString(character - '0'));
            } else {
                identifier.append("_");
            }
        }
        if (!normalized.isEmpty()) {
            identifier.append("_");
        }
        UUID id = UUID.randomUUID();
        String name = identifier.append(Long.toHexString(id.getMostSignificantBits()))
                .append("_").append(Long.toHexString(id.getLeastSignificantBits())).toString();
        var source = new PGSimpleDataSource();
        source.setURL(administrator.getURL());
        source.setUser(administrator.getUser());
        source.setPassword(administrator.getPassword());
        source.setDatabaseName(name);
        source.setCurrentSchema("public");
        boolean created = false;
        try {
            try (var connection = administrator.getConnection(); var statement = connection.createStatement()) {
                // CREATE/DROP DATABASE cannot run inside a transaction.
                connection.setAutoCommit(true);
                if (Boolean.getBoolean(FIXED_POSTGRES_PROPERTY)) {
                    try (var version = statement.executeQuery("SHOW server_version_num")) {
                        if (!version.next() || version.getInt(1) != FIXED_SERVER_VERSION) {
                            throw new IllegalStateException("Required PostgreSQL server version is 16.16");
                        }
                    }
                }
                statement.execute(new StringBuilder("CREATE DATABASE ").append(name)
                        .append(" TEMPLATE template0").toString());
                created = true;
            }
            if (isolatedSchema) {
                try (var connection = source.getConnection(); var statement = connection.createStatement()) {
                    connection.setAutoCommit(true);
                    statement.execute(new StringBuilder("CREATE SCHEMA ").append(name).toString());
                }
                source.setCurrentSchema(name);
            }
            return source;
        } catch (SQLException | RuntimeException | Error failure) {
            // This database is exclusively ours and has not escaped to a test.
            // Never clean or mutate the original administrator database.
            if (created) {
                try (var connection = administrator.getConnection(); var statement = connection.createStatement()) {
                    connection.setAutoCommit(true);
                    statement.execute(new StringBuilder("DROP DATABASE ").append(name).toString());
                } catch (SQLException | RuntimeException | Error cleanup) {
                    if (cleanup != failure) {
                        failure.addSuppressed(cleanup);
                    }
                }
            }
            throw failure;
        }
    }
}
