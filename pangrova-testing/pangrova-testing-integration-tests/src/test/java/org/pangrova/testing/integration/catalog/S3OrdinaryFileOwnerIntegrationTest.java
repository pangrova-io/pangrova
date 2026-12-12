package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Path;

/** Actual isolated AWS SDK endpoint and original PG/mTLS ordinary custody (not final Native acceptance). */
@Isolated
class S3OrdinaryFileOwnerIntegrationTest {
    @TempDir Path directory;

    @Test
    void explicitS3OrdinaryUsesOriginalDataAndTransactionVersionsWithoutChangingLegacy() throws Exception {
        LanceOrdinaryFileOwnerIntegrationTest.exerciseS3(MigratedPostgres.create(), directory);
    }
}
