package org.pangrova.worker.catalog;

import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;

import java.net.URI;
import java.util.HashMap;

/** Role-neutral read-only storage projection. No role grants or independent provider authorization occur here. */
final class VersionedArtifactReadStorage {
    private VersionedArtifactReadStorage() {}

    /** Projects only an independently supplied read profile into the existing Worker-local protocol. */
    static ObjectStoreExecutionBinding readOnlyBinding(String tenant, CatalogExecutionBinding catalog,
            String warehouse, StorageProfile profile) {
        var provider = profile.type();
        if (provider != StorageType.S3 && provider != StorageType.OSS) {
            throw new IllegalArgumentException("Versioned artifact reads require an exact remote provider");
        }
        var endpoint = URI.create(profile.endpoint());
        if (!"https".equals(endpoint.getScheme())) {
            throw new IllegalArgumentException("Versioned artifact read deployment requires HTTPS storage");
        }
        var mode = profile.addressingMode();
        String prefix = provider == StorageType.S3 ? "native.storage.s3." : "native.storage.oss.";
        var values = new HashMap<String, String>();
        values.put("warehouse", warehouse);
        values.put(prefix + "endpoint", profile.endpoint());
        values.put(prefix + "region", profile.region());
        values.put(prefix + "path-style-access", Boolean.toString(mode.pathStyle()));
        values.put(prefix + "tls-enabled", "true");
        if (profile.accessKeyId() == null || profile.secretAccessKey() == null
                || !java.util.Set.of("access-key-id", "secret-access-key", "session-token")
                        .containsAll(profile.credentials().keySet())) {
            throw new IllegalArgumentException(
                    "Versioned artifact read deployment requires explicit provider credentials");
        }
        values.put(prefix + "access-key", profile.accessKeyId());
        values.put(prefix + "secret-key", profile.secretAccessKey());
        values.put(prefix + "security-token", profile.credentials().getOrDefault("session-token", ""));
        if (mode == StorageAddressingMode.CNAME) {
            values.put(prefix + StorageAddressingMode.OPTION, mode.literal());
        }
        return provider == StorageType.S3 ? NativeStorageScopeResolver.create(catalog, tenant, values)
                : NativeStorageScopeResolver.createOssCandidate(catalog, tenant, values);
    }

}
