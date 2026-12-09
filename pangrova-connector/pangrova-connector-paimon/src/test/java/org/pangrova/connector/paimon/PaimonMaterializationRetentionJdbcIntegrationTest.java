package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.options.Options;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.file.Path;

/** Official Paimon JDBC catalog backed by an independent real PostgreSQL instance. */
@Tag("integration")
class PaimonMaterializationRetentionJdbcIntegrationTest {
    @Test
    void releasedExpiredSnapshotTagIsIdempotentAcrossJdbcCatalogRestart(@TempDir Path warehouse) throws Exception {
        try (var postgres = new PostgreSQLContainer("postgres:16-alpine")) {
            postgres.start();
            verify(warehouse, postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        }
    }

    static void verify(Path warehouse, String url, String user, String password) throws Exception {
        PaimonMaterializationSourceProviderTest.verifyReleaseAfterSnapshotExpiry(() -> {
            var options = new Options();
            options.setString("warehouse", warehouse.toUri().toString());
            options.setString("metastore", "jdbc");
            options.setString("uri", url);
            options.setString("jdbc.user", user);
            options.setString("jdbc.password", password);
            return CatalogFactory.createCatalog(CatalogContext.create(options));
        });
    }
}
