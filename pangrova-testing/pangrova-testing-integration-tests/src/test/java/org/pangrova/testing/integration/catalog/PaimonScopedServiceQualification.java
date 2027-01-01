package org.pangrova.testing.integration.catalog;

import org.pangrova.testing.integration.e2e.speculation.IndependentManagedPaimonOssE2ETest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;

/** Explicit isolated role qualification; not the shipped authoritative Paimon bootstrap. */
public final class PaimonScopedServiceQualification {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonScopedServiceQualification.class);

    private PaimonScopedServiceQualification() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2 && args.length != 3) {
            throw new IllegalArgumentException("Expected Coordinator plugin root, fresh scratch path and optional Worker plugin root");
        }
        Path plugins = Path.of(args[0]).toRealPath();
        Path scratch = Files.createDirectory(Path.of(args[1]));
        var worker = args.length == 3 ? java.util.Optional.of(Path.of(args[2]).toRealPath())
                : java.util.Optional.<Path>empty();
        IndependentManagedPaimonOssE2ETest.qualifyScoped(plugins, worker, scratch);
        LOG.info("event=isolated_paimon_meta_sql_qualified appends=2 historical_reopen=true sdk=2.1.1");
    }
}
