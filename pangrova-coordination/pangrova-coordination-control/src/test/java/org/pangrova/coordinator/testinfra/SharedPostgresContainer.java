package org.pangrova.coordinator.testinfra;

import org.pangrova.persistence.jdbc.migration.SchemaMigrationRunner;
import org.pangrova.testing.testkit.postgres.PostgresTestDatabases;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.sql.SQLException;

/**
 * Shared PostgreSQL container for coordinator integration tests.
 *
 * <p>Uses a singleton container pattern: all tests share a single PostgreSQL
 * instance to avoid the overhead of starting a new container per test class.
 * Migrated fixtures each own a database to isolate fixed production schemas.</p>
 */
public final class SharedPostgresContainer {

    private static final PostgreSQLContainer<?> POSTGRES = startPostgres();

    private SharedPostgresContainer() {}

    public static PostgreSQLContainer<?> instance() {
        return POSTGRES;
    }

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
        SchemaMigrationRunner.migrate(dataSource);
        return dataSource;
    }

    private static PGSimpleDataSource administrator() {
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setURL(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return dataSource;
    }

    private static PostgreSQLContainer<?> startPostgres() {
        PostgreSQLContainer<?> container = new PostgreSQLContainer<>("postgres:16-alpine")
                .withDatabaseName("pangrova_test")
                .withUsername("pangrova")
                .withPassword("pangrova")
                .withCommand("postgres", "-c", "shared_preload_libraries=pg_stat_statements");
        container.start();
        return container;
    }
}
