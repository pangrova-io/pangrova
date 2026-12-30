package org.pangrova.connector.iceberg;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/** Projects the already validated catalog route into the shared filesystem profile exactly once. */
final class IcebergStorageProfile {
    private IcebergStorageProfile() {}

    static StorageProfile from(String warehouse, StorageType type, Map<String, String> config) {
        String prefix = "native.storage." + type.name().toLowerCase(Locale.ROOT) + ".";
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", config.get(prefix + "access-key"));
        credentials.put("secret-access-key", config.get(prefix + "secret-key"));
        String token = config.get(prefix + "security-token");
        if (token != null && !token.isBlank()) credentials.put("session-token", token);
        return profile(warehouse, type, config, credentials);
    }

    /** Uses exactly the shared non-secret route and fixed profile name at the admitted table root. */
    static ObjectLocation exactTableLocation(String tableRoot, StorageType type, Map<String, String> config) {
        var profile = profile(tableRoot, type, config, Map.of());
        return new ObjectLocation(profile, profile.prefix());
    }

    private static StorageProfile profile(String warehouse, StorageType type, Map<String, String> config,
            Map<String, String> credentials) {
        String scheme = type.name().toLowerCase(Locale.ROOT);
        String directory = StorageObjectScope.directory(scheme, warehouse, warehouse);
        var uri = StorageObjectScope.canonical(scheme, directory);
        String root = uri.getPath().substring(1).replaceAll("/+$", "");
        String prefix = "native.storage." + scheme + ".";
        var options = new HashMap<String, String>();
        options.put("path-style-access", config.get(prefix + "path-style-access"));
        if (config.containsKey(prefix + StorageAddressingMode.OPTION)) {
            options.put(StorageAddressingMode.OPTION, config.get(prefix + StorageAddressingMode.OPTION));
        }
        // The encryption policy participates in exact revision identity. Project it identically
        // for the credential-free authority route and the resolved SDK writer/reader.
        if (type == StorageType.OSS && (config.containsKey(prefix + StorageProfile.SSE_TYPE)
                || config.containsKey(prefix + StorageProfile.SSE_KEY))) {
            options.putAll(CatalogStorageRoutingContract.originalOssEncryptionOptions(config));
        }
        return new StorageProfile("iceberg-warehouse", type, uri.getAuthority(), root,
                config.get(prefix + "endpoint").replaceAll("/+$", ""), config.get(prefix + "region"),
                credentials, options);
    }
}
