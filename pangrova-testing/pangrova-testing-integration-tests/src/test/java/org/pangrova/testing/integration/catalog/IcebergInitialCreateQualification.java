package org.pangrova.testing.integration.catalog;

import org.pangrova.common.enums.StorageType;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;

/** Explicit independent SDK role qualification against the original admitted CREATE and first Worker. */
public final class IcebergInitialCreateQualification {
    private static final Logger LOG = LoggerFactory.getLogger(IcebergInitialCreateQualification.class);

    private IcebergInitialCreateQualification() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3 && (args.length != 4 || !"restart".equals(args[3]))) {
            throw new IllegalArgumentException("Expected plugin root, fresh scratch path, provider [restart]");
        }
        Path plugins = Path.of(args[0]).toRealPath();
        Path scratch = Files.createDirectory(Path.of(args[1]));
        var provider = StorageType.valueOf(args[2]);
        if (provider != StorageType.S3 && provider != StorageType.OSS) {
            throw new IllegalArgumentException("Original initial Iceberg requires an exact S3 or OSS provider");
        }
        String url = System.getenv("PANGROVA_TEST_PG_URL");
        var db = url == null ? MigratedPostgres.create() : MigratedPostgres.create(url,
                System.getenv("PANGROVA_TEST_PG_USER"), System.getenv("PANGROVA_TEST_PG_PASSWORD"));
        if (args.length == 4) IcebergInitialCreateIntegrationTest.exerciseRestart(db, scratch, plugins, provider);
        else IcebergInitialCreateIntegrationTest.exercise(db, scratch, plugins, provider);
        LOG.info("event=isolated_iceberg_initial_create_qualified provider={} sdk=1.12.0", provider);
    }
}
