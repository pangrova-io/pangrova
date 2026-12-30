package org.pangrova.connector.paimon;

import org.pangrova.connector.api.metadata.ManagedPaimonCatalogProperties;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

/**
 * Private read-only SDK metadata discovery through the shared filesystem SPI.
 * Selecting current metadata is not proof of accepted snapshot membership or Native qualification.
 */
final class PaimonObjectStoreCatalog {
    private PaimonObjectStoreCatalog() {}

    static FileSystemCatalog create(Map<String, String> config) {
        return create(config, ObjectStoreProviders::openExplicit);
    }

    static FileSystemCatalog create(Map<String, String> config,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers) {
        var warehouse = new Path(require(config, "warehouse"));
        var io = fileIO(config, providers);
        try {
            var catalogOptions = new Options();
            boolean managed = ManagedPaimonCatalogProperties.usesMeta(config);
            config.forEach((key, value) -> {
                if (!key.startsWith("native.storage.") && !(managed && "type".equals(key))) {
                    catalogOptions.setString(key, value);
                }
            });
            catalogOptions.setString("metastore", "filesystem");
            return new FileSystemCatalog(io, warehouse, CatalogContext.create(catalogOptions));
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, io);
            throw failure;
        }
    }

    static FileIO fileIO(Map<String, String> config) {
        return fileIO(config, ObjectStoreProviders::openExplicit);
    }

    /** A transferred, dedicated provider remains the only transport and signing authority. */
    static FileIO fileIO(Map<String, String> config, Function<StorageProfile, ObjectStoreAccessorProvider> providers) {
        var location = route(config);
        var owner = providers.apply(location.profile());
        try {
            return PaimonSharedObjectFileIO.discovery(config.get("warehouse"), location, owner);
        } catch (RuntimeException | Error failure) {
            if (owner != null) ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    static ObjectLocation route(Map<String, String> config) {
        String warehouse = require(config, "warehouse");
        URI root = StorageObjectScope.canonical(URI.create(warehouse).getScheme(), warehouse);
        if ((!ManagedPaimonCatalogProperties.usesMeta(config)
                && !"filesystem".equals(config.getOrDefault("metastore", "filesystem")))
                || config.keySet().stream().anyMatch(PaimonObjectStoreCatalog::alternateStorage)) {
            throw new IllegalArgumentException(
                    "Scoped object metadata requires the filesystem catalog and native storage authority");
        }
        StorageType type = switch (root.getScheme()) {
            case "s3" -> {
                CatalogStorageRoutingContract.requireS3Routing(config);
                yield StorageType.S3;
            }
            case "oss" -> {
                CatalogStorageRoutingContract.requireOssRouting(config);
                yield StorageType.OSS;
            }
            default -> throw new IllegalArgumentException("Unsupported Paimon object route");
        };
        String prefix = "native.storage." + root.getScheme() + ".";
        if (config.keySet().stream().anyMatch(key -> key.startsWith("native.storage.") && !key.startsWith(prefix))) {
            throw new IllegalArgumentException("Paimon object metadata cannot mix storage authorities");
        }
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", require(config, prefix + "access-key"));
        credentials.put("secret-access-key", require(config, prefix + "secret-key"));
        String token = config.getOrDefault(prefix + "security-token", "");
        if (!token.isBlank()) credentials.put("session-token", token);
        var options = new HashMap<String, String>();
        options.put("path-style-access", require(config, prefix + "path-style-access"));
        if (config.containsKey(prefix + StorageAddressingMode.OPTION)) {
            options.put(StorageAddressingMode.OPTION, config.get(prefix + StorageAddressingMode.OPTION));
        }
        return ObjectLocation.forRoot("paimon-warehouse", type, warehouse,
                require(config, prefix + "endpoint").replaceAll("/+$", ""), require(config, prefix + "region"),
                credentials, options);
    }

    static ObjectLocation retainedRoute(Map<String, String> config, String tableRoot) {
        var warehouse = route(config);
        String root = require(config, "warehouse").replaceAll("/+$", "");
        StorageObjectScope.object(URI.create(root).getScheme(), root, tableRoot);
        var profile = warehouse.profile();
        return ObjectLocation.forRoot(org.pangrova.protocol.source.ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                profile.type(), tableRoot, profile.endpoint(), profile.region(), profile.credentials(),
                profile.options());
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
