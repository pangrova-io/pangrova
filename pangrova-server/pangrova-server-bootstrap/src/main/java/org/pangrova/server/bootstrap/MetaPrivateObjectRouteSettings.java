package org.pangrova.server.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.config.ConfigOptions;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.filesystem.api.object.ObjectLocation;

import java.net.URI;
import java.util.HashMap;
import java.util.Objects;

/** Internal server bootstrap parser for explicit private Meta object routes. Parsing grants no permissions. */
public final class MetaPrivateObjectRouteSettings {
    /** Distinct original private credentials and namespace; no cross-role fallback. */
    public enum Purpose {
        BACKUP_PROVIDER("meta.backup-provider.storage."),
        CATALOG_CONFIG_PROVIDER("meta.catalog-config-provider.storage."),
        SOURCE_FRAME_PROVIDER("meta.source-frame-provider.storage."),
        QUERY_JOURNAL_PROVIDER("meta.query-journal-provider.storage."),
        NATIVE_PROOF_READER("meta.native-proof-reader.storage."),
        NATIVE_PROOF_WRITER("meta.native-proof-writer.storage.");

        private final String prefix;

        Purpose(String prefix) {
            this.prefix = prefix;
        }
    }

    private MetaPrivateObjectRouteSettings() {}

    /** Parse only the explicitly selected role namespace into the original canonical ObjectLocation. */
    public static ObjectLocation read(PangrovaConfiguration config, Purpose purpose) {
        Objects.requireNonNull(purpose);
        return read(config, purpose.prefix, purpose == Purpose.NATIVE_PROOF_READER || purpose == Purpose.NATIVE_PROOF_WRITER);
    }

    /** Only a declared bounded captured alias selects this explicit private route, never request URI data. */
    public static ObjectLocation readCapturedBackup(PangrovaConfiguration config, String alias) {
        if (alias == null || !alias.matches("[a-z0-9][a-z0-9-]{0,62}")) {
            throw new IllegalArgumentException("Invalid captured backup route alias");
        }
        return read(config, "meta.backup-provider.captured." + alias + ".storage.", false);
    }

    /** One explicitly provisioned S3 data root for the independent fresh-origin observer.
     * Never use a writer, backup or query-journal credential as fallback. */
    public static ObjectLocation readNativeFreshObserverData(PangrovaConfiguration config, String alias) {
        if (alias == null || !alias.matches("[a-z0-9][a-z0-9-]{0,31}")) {
            throw new IllegalArgumentException("Invalid independent native observer alias");
        }
        return read(config, "meta.native-fresh-observer.data." + alias + ".storage.", true);
    }

    private static ObjectLocation read(PangrovaConfiguration config, String prefix, boolean nativeRoute) {
        StorageType type = StorageType.valueOf(required(config, prefix + "provider"));
        if (type != StorageType.S3 && type != StorageType.OSS) {
            throw new IllegalArgumentException("Private Meta object route requires exact versioned S3 or OSS");
        }
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", required(config, prefix + "access-key-id"));
        credentials.put("secret-access-key", required(config, prefix + "secret-access-key"));
        var token = optional(config, prefix + "session-token");
        if (token != null) {
            credentials.put("session-token", token);
        }
        var options = new HashMap<String, String>();
        String route = required(config, prefix + "path-style-access");
        if (!route.equals("true") && !route.equals("false")) {
            throw new IllegalArgumentException("Invalid storage route");
        }
        options.put("path-style-access", route);
        options.put("sse-type", required(config, prefix + "sse-type"));
        var kms = optional(config, prefix + "sse-kms-key-id");
        if (kms != null) {
            options.put("sse-kms-key-id", kms);
        }
        if (type == StorageType.S3) {
            options.put("expected-bucket-owner", required(config, prefix + "expected-owner"));
        }
        String mode = optional(config, prefix + "route-mode");
        String endpoint;
        if (mode == null) {
            endpoint = required(config, prefix + "endpoint");
            if (!"https".equals(URI.create(endpoint).getScheme())) {
                throw new IllegalArgumentException("Private Meta object route endpoint requires HTTPS");
            }
        } else {
            if (!nativeRoute || type != StorageType.S3 || !mode.equals("aws-regional")
                    || optional(config, prefix + "endpoint") != null
                    || !options.get("expected-bucket-owner").matches("[0-9]{12}")) {
                throw new IllegalArgumentException("Native AWS regional route requires S3, exact owner, and no endpoint override");
            }
            // S3ClientRoutes checks the effective SDK URL/region and rejects implicit overrides.
            endpoint = "";
        }
        return ObjectLocation.forRoot(required(config, prefix + "scope-name"), type,
                required(config, prefix + "root-uri"), endpoint, required(config, prefix + "region"),
                credentials, options);
    }

    private static String required(PangrovaConfiguration config, String key) {
        String value = optional(config, key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing explicit " + key);
        }
        return value;
    }

    private static String optional(PangrovaConfiguration config, String key) {
        return config.getString(ConfigOptions.key(key).stringType()
                .withDescription("Explicit local private Meta object route").build());
    }
}
