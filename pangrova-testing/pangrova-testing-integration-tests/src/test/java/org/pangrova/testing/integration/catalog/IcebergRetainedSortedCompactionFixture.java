package org.pangrova.testing.integration.catalog;

import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

/** Shares the original retained SDK/PG fixture with the existing Native-required suite. */
public final class IcebergRetainedSortedCompactionFixture {
    private IcebergRetainedSortedCompactionFixture() {}

    public static void verify(Path root, ActualNativeTaskFixture runtime) throws Exception {
        S3SdkWireFixture.exercise(root, "fixture-bucket", wire ->
                IcebergJdbcPublicationIntegrationTest.verifyRetainedBatches(MigratedPostgres.create(),
                        Files.createDirectory(root.resolve("spool")), wire, 2, Optional.of(runtime), true));
    }
}
