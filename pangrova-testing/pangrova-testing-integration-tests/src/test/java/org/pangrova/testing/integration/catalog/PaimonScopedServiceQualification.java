package org.pangrova.testing.integration.catalog;

import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;

/** Explicit isolated role qualification; not the shipped authoritative Paimon bootstrap. */
public final class PaimonScopedServiceQualification {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonScopedServiceQualification.class);

    private PaimonScopedServiceQualification() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("Expected installed plugin root and fresh scratch path");
        Path plugins = Path.of(args[0]).toRealPath();
        Path scratch = Files.createDirectory(Path.of(args[1]));
        String url = System.getenv("PANGROVA_TEST_PG_URL");
        var db = url == null ? MigratedPostgres.create() : MigratedPostgres.create(url,
                System.getenv("PANGROVA_TEST_PG_USER"), System.getenv("PANGROVA_TEST_PG_PASSWORD"));
        PaimonAuthoritativeCatalogFactoryIntegrationTest.exerciseScopedPositive(db, scratch, plugins);
        LOG.info("event=isolated_paimon_authority_qualified appends=2 historical_reopen=true sdk=2.1.1");
    }
}
