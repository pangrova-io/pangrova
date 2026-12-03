package org.pangrova.connector.paimon;

import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;

import java.net.URI;

/** The same narrowly credentialed storage root for Paimon immutable reads and reserved writes. */
final class PaimonObjectRoute {
    private PaimonObjectRoute() {}

    static void require(ObjectLocation location, StorageType accessor, URI warehouse) {
        var profile = location.profile();
        String root = warehouse.getPath().substring(1).replaceAll("/+$", "");
        if (!profile.matchesScheme(warehouse.getScheme()) || root.isEmpty()
                || !warehouse.getAuthority().equals(profile.bucket()) || !root.equals(location.baseKey())
                || !root.equals(profile.prefix().replaceAll("/+$", "")) || accessor != profile.type()
                || blank(profile.endpoint()) || blank(profile.region())
                || blank(profile.accessKeyId()) || blank(profile.secretAccessKey())) {
            throw new IllegalArgumentException("Paimon metadata requires one exact explicitly credentialed warehouse");
        }
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }
}
