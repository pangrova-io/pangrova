package org.pangrova.testing.testkit.postgres;

import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.sql.SQLException;

/** One JVM-level PostgreSQL container with an isolated database per test. */
public final class SharedPostgres {
    private static final PostgreSQLContainer<?> POSTGRES = startPostgres();

    private SharedPostgres() {}

    /** Returns a datasource isolated even from fixed-schema objects in another test. */
    public static DataSource isolatedDataSource() throws SQLException {
        PGSimpleDataSource administrator = new PGSimpleDataSource();
        administrator.setURL(POSTGRES.getJdbcUrl());
        administrator.setUser(POSTGRES.getUsername());
        administrator.setPassword(POSTGRES.getPassword());
        return PostgresTestDatabases.create(administrator);
    }

    private static PostgreSQLContainer<?> startPostgres() {
        PostgreSQLContainer<?> container = new PostgreSQLContainer<>("postgres:16-alpine")
                .withDatabaseName("pangrova_metadata_test")
                .withUsername("pangrova")
                .withPassword("pangrova_test");
        container.start();
        return container;
    }
}
