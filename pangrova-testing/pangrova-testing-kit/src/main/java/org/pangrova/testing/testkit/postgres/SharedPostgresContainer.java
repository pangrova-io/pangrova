package org.pangrova.testing.testkit.postgres;

import org.flywaydb.core.Flyway;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.sql.SQLException;

/**
 * Shared PostgreSQL container for metadata integration tests.
 * Uses singleton pattern — all tests share one container to avoid startup overhead.
 */
public final class SharedPostgresContainer {

    // Multiple isolated metadata databases share PostgreSQL's dynamic shared-memory mount.
    private static final long SHARED_MEMORY_BYTES = 512L * 1024 * 1024;
    private static final PostgreSQLContainer<?> POSTGRES = startPostgres();

    private SharedPostgresContainer() {}

    public static DataSource dataSource() {
        return administrator();
    }

    /** Creates an isolated database with its own default schema. */
    public static DataSource isolatedDataSource(String prefix) throws SQLException {
        return PostgresTestDatabases.create(administrator(), prefix);
    }

    /** Creates an isolated database and applies the complete production migration chain. */
    public static DataSource migratedDataSource(String prefix) throws SQLException {
        DataSource dataSource = isolatedDataSource(prefix);
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration")
                .load()
                .migrate();
        return dataSource;
    }

    public static String jdbcUrl() {
        return POSTGRES.getJdbcUrl();
    }

    private static PostgreSQLContainer<?> startPostgres() {
        PostgreSQLContainer<?> container = new PostgreSQLContainer<>(PostgresTestDatabases.containerImage())
                .withSharedMemorySize(SHARED_MEMORY_BYTES)
                .withDatabaseName("pangrova_metadata_test")
                .withUsername("pangrova")
                .withPassword("pangrova");
        container.start();
        return container;
    }

    private static PGSimpleDataSource administrator() {
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setURL(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return dataSource;
    }
}
