package org.pangrova.testing.integration.catalog;

import org.pangrova.common.enums.StorageType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;

/** Explicit independent SDK role qualification for a Meta-bound catalog and scoped PageSink. */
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
        IcebergInitialCreateIntegrationTest.exercise(scratch, plugins, provider, args.length == 4);
        LOG.info("event=isolated_iceberg_meta_catalog_sdk_verified provider={} sdk=1.12.0", provider);
    }
}
