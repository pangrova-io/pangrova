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
     * Creates an isolated database whose canonical chain keeps production's {@code public} identities.
     * Unlike {@link #create()}, this is the only topology that can also host the independently owned
     * shuffle chain, whose migrations and runtime SQL reference {@code public.execution_anchor} and
     * {@code public.execution_read_window} exactly as a deployed coordinator and shuffle service do.
     */
    public static DataSource createCoLocated(String label) throws SQLException {
        DataSource source = SharedPostgres.productionTopologyDataSource(label);
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        return source;
    }

    /** Creates a co-located database that also carries the shuffle service's own migration chain. */
    public static DataSource createCoLocatedWithShuffle(String label) throws SQLException {
        DataSource source = createCoLocated(label);
        applyShuffleChain(source);
        return source;
    }

    /**
     * Applies the shuffle chain to a database that already holds the canonical chain in {@code public}.
     * The fixed cross-chain identities are verified first so a mismatched fixture fails with its actual
     * cause instead of a mid-migration missing-relation error.
     */
    public static void applyShuffleChain(DataSource source) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement("SELECT to_regclass('public.execution_anchor'), "
                        + "to_regclass('public.execution_read_window')");
                var results = statement.executeQuery()) {
            if (!results.next() || results.getObject(1) == null || results.getObject(2) == null) {
                throw new IllegalStateException(
                        "Shuffle migrations require the canonical chain in the public schema; "
                                + "use createCoLocated instead of a per-test schema");
            }
        }
        Flyway.configure().dataSource(source).schemas("shuffle").defaultSchema("shuffle")
                .locations("classpath:org/pangrova/shuffle/migration").load().migrate();
    }

    /** Creates a migrated database in a caller-owned ephemeral test container.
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
