package org.pangrova.file.api.access;

import java.net.URI;
import java.util.Map;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;

/**
 * Signed descriptor route for addressing that cannot be losslessly encoded by the historical path-style flag.
 * A nonlegacy route must not be accompanied by a usable legacy endpoint. Legacy OSS consumers then fail closed
 * at their mandatory HTTPS-origin validation.
 */
@Internal
public record FileStorageRoute(String endpoint, String addressingMode) {
    public FileStorageRoute {
        if (endpoint == null || addressingMode == null
                || StorageAddressingMode.resolve(StorageType.OSS, false, addressingMode)
                        != StorageAddressingMode.CNAME) {
            throw new IllegalArgumentException("Invalid explicit file storage route");
        }
        StorageAddressingMode.CNAME.requireOrigin(URI.create(endpoint));
    }

    /** Path-style and virtual-hosted addressing keep their byte-compatible legacy wire representation. */
    public static FileStorageRoute fromProfile(StorageProfile profile) {
        return profile.addressingMode() == StorageAddressingMode.CNAME
                ? new FileStorageRoute(profile.endpoint(), StorageAddressingMode.CNAME.literal()) : null;
    }

    /** A signed explicit route has exactly one authoritative endpoint and addressing interpretation. */
    public void requireCompatible(StorageType provider, String legacyEndpoint, boolean legacyPathStyle) {
        if (provider != StorageType.OSS || !legacyEndpoint.isEmpty() || legacyPathStyle) {
            throw new IllegalArgumentException("Conflicting explicit file storage route");
        }
    }

    /** Actual shared filesystem SPI configuration, not a second addressing or signing implementation. */
    public Map<String, String> options() {
        return Map.of("path-style-access", "false", StorageAddressingMode.OPTION, addressingMode);
    }
}
