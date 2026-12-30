package org.pangrova.testing.integration.catalog;

import org.pangrova.testing.integration.e2e.SharedTestContainers;
import org.postgresql.ds.PGSimpleDataSource;

import java.sql.SQLException;
import java.util.UUID;

/** Private namespace for the Apache Iceberg JDBC catalog. No Pangrova metadata or migrations. */
final class ExternalIcebergCatalog {
    private ExternalIcebergCatalog() {}

    static PGSimpleDataSource open() throws SQLException {
        var catalog = SharedTestContainers.externalCatalog();
        var source = new PGSimpleDataSource();
        source.setURL(catalog.getJdbcUrl());
        source.setUser(catalog.getUsername());
        source.setPassword(catalog.getPassword());
        String namespace = "iceberg_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = source.getConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA " + namespace);
        }
        source.setCurrentSchema(namespace);
        return source;
    }
}
