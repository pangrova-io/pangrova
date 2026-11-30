package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileIOLoader;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.oss.OSSLoader;
import org.apache.paimon.s3.S3Loader;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;

/**
 * Exact scoped SDK metadata provider candidate. Its provider choice does not imply
 * Native scan, write, receipt or lifecycle qualification.
 */
final class PaimonObjectStoreCatalog {
    private static final String S3 = "s3";
    private static final String OSS = "oss";

    private PaimonObjectStoreCatalog() {}

    static FileSystemCatalog create(Map<String, String> config) {
        var warehouse = new Path(require(config, "warehouse"));
        var io = fileIO(config);
        try {
            var catalogOptions = new Options();
            config.forEach((key, value) -> {
                if (!key.startsWith("native.storage.")) {
                    catalogOptions.setString(key, value);
                }
            });
            catalogOptions.setString("metastore", "filesystem");
            return new FileSystemCatalog(io, warehouse, CatalogContext.create(catalogOptions));
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, io);
            throw failure;
        }
    }

    static FileIO fileIO(Map<String, String> config) {
        String root = require(config, "warehouse");
        URI uri = PaimonScopedFileIO.canonical(root);
        Map<String, String> mapped = mappedOptions(config);
        FileIOLoader loader = switch (uri.getScheme()) {
            case S3 -> new S3Loader();
            case OSS -> new OSSLoader();
            default -> throw new IllegalArgumentException("Unsupported Paimon object route");
        };
        if (!loader.getScheme().equals(uri.getScheme())) {
            throw new IllegalStateException("Paimon SDK loader does not match the immutable object route");
        }
        // Deliberately do not invoke FileIO.get: SDK fallback may select Hadoop
        // or a different provider after the preferred loader raises an error.
        FileIO delegate = loader.load(new Path(root));
        try {
            Options settings = new Options();
            mapped.forEach(settings::setString);
            delegate.configure(CatalogContext.create(settings));
            if (!delegate.isObjectStore()) {
                throw new IllegalStateException("Paimon SDK provider is not an object store");
            }
            return new PaimonScopedFileIO(root, delegate);
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, delegate);
            throw failure;
        }
    }

    static Map<String, String> mappedOptions(Map<String, String> config) {
        URI root = PaimonScopedFileIO.canonical(require(config, "warehouse"));
        if (!"filesystem".equals(config.getOrDefault("metastore", "filesystem"))
                || config.keySet().stream().anyMatch(PaimonObjectStoreCatalog::alternateStorage)) {
            throw new IllegalArgumentException(
                    "Scoped object metadata requires the filesystem catalog and native storage authority");
        }
        String prefix = "native.storage." + root.getScheme() + ".";
        if (config.keySet().stream().anyMatch(key -> key.startsWith("native.storage.") && !key.startsWith(prefix))) {
            throw new IllegalArgumentException("Paimon object metadata cannot mix storage authorities");
        }
        var result = new HashMap<String, String>();
        String access = require(config, prefix + "access-key");
        String secret = require(config, prefix + "secret-key");
        String token = config.getOrDefault(prefix + "security-token", "");
        if (S3.equals(root.getScheme())) {
            CatalogStorageRoutingContract.requireS3Routing(config);
            // Exact 1.4.1 loader maps these names into Hadoop S3A.
            result.put("fs.s3a.endpoint", require(config, prefix + "endpoint"));
            result.put("fs.s3a.endpoint.region", require(config, prefix + "region"));
            result.put("fs.s3a.path.style.access", require(config, prefix + "path-style-access"));
            result.put("fs.s3a.connection.ssl.enabled", require(config, prefix + "tls-enabled"));
            result.put("fs.s3a.access.key", access);
            result.put("fs.s3a.secret.key", secret);
            result.put("fs.s3a.session.token", token);
            result.put("fs.s3a.aws.credentials.provider", token.isEmpty()
                    ? "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
                    : "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider");
            // Bucket-specific Hadoop options override globals. Fix the complete
            // scoped route and credential cohort explicitly for this bucket.
            var bucket = new HashMap<String, String>();
            result.forEach((key, value) -> bucket.put("fs.s3a.bucket." + root.getAuthority() + "."
                    + key.substring("fs.s3a.".length()), value));
            result.putAll(bucket);
        } else {
            CatalogStorageRoutingContract.requireOssRouting(config);
            if (CatalogStorageRoutingContract.ossAddressing(config) != StorageAddressingMode.VIRTUAL_HOSTED) {
                throw new IllegalArgumentException("Paimon OSS metadata requires qualified virtual-hosted addressing");
            }
            result.put("fs.oss.endpoint", require(config, prefix + "endpoint"));
            result.put("fs.oss.connection.secure.enabled", require(config, prefix + "tls-enabled"));
            result.put("fs.oss.accessKeyId", access);
            result.put("fs.oss.accessKeySecret", secret);
            result.put("fs.oss.securityToken", token);
            // Empty means the pinned SDK fixed configuration-backed provider; it has
            // no public reflective no-argument constructor.
            result.put("fs.oss.credentials.provider", "");
            // The pinned plugin has a configurable instance-client lifetime.
            result.put("file-io.allow-cache", "false");
        }
        return Map.copyOf(result);
    }

    private static boolean alternateStorage(String key) {
        return key.startsWith("s3.") || key.startsWith("s3a.") || key.startsWith("oss.")
                || key.startsWith("fs.") || key.startsWith("hadoop.") || key.startsWith("hadoop-conf")
                || key.startsWith("file-io.") || key.startsWith("resolving-file-io.");
    }

    private static String require(Map<String, String> config, String key) {
        String value = config.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing scoped Paimon storage setting: " + key);
        }
        return value;
    }
}
