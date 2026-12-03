package org.pangrova.testing.testkit.postgres;

import org.flywaydb.core.Flyway;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

/** Applies the canonical resource bundle without linking any Metadata runtime implementation. */
public final class MigratedPostgres {
    private MigratedPostgres() {}

    /** Creates an isolated PostgreSQL database and applies the complete production version sequence. */
    public static DataSource create() throws SQLException {
        DataSource source = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        return source;
    }

    /**
     * Creates a migrated database in a caller-owned ephemeral test container.
     * Unlike the connection-only overload, this explicitly owns a new database
     * and its full fixed-schema migration namespace for the container lifetime.
     * Callers must use the returned endpoint rather than the container base URL.
     */
    public static PGSimpleDataSource createOwnedDatabase(
            PostgreSQLContainer<?> owner, String label) throws SQLException {
        Objects.requireNonNull(owner, "test PostgreSQL container owner");
        var administrator = new PGSimpleDataSource();
        administrator.setURL(owner.getJdbcUrl());
        administrator.setUser(owner.getUsername());
        administrator.setPassword(owner.getPassword());
        return migrateOwnedDatabase(administrator, label);
    }

    static PGSimpleDataSource migrateOwnedDatabase(PGSimpleDataSource administrator, String label) throws SQLException {
        PGSimpleDataSource source = PostgresTestDatabases.create(administrator, label);
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        return source;
    }

    /** Initializes an isolated schema using the caller's existing connection endpoint. */
    public static PGSimpleDataSource create(String jdbcUrl, String user, String password) {
        String schema = "test_" + UUID.randomUUID().toString().replace("-", "");
        PGSimpleDataSource source = new PGSimpleDataSource();
        source.setURL(jdbcUrl);
        source.setUser(user);
        source.setPassword(password);
        source.setCurrentSchema(schema);
        Flyway.configure().dataSource(source).schemas(schema).locations("classpath:db/migration")
                .load().migrate();
        return source;
    }
}
