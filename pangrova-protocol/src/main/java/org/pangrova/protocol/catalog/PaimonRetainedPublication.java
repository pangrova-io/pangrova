package org.pangrova.protocol.catalog;

import java.util.Objects;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;

/** An exact accepted publication, never a path selector, latest pointer or physical deletion permit. */
@Internal
public record PaimonRetainedPublication(Root root, UUID revision, long snapshot,
        String fingerprint, String requestSha256, String membershipSha256, long memberCount) {
    private static final long MAX_MEMBERS = 1_048_576;
    public static final int MAX_SDK_INVENTORY_OBJECTS = 32768;
    public static final long MAX_SDK_IDENTITY_BYTES = 16L * 1024 * 1024;

    /** Exact retained receipt identity budget shared by JDBC and the versioned SDK input. */
    public static long sdkIdentityBytes(CatalogObjectMembership.Receipt object) {
        return (long) utf8(object.uri()) + utf8(URI.create(object.uri()).getPath().substring(1))
                + utf8(object.version()) + utf8(object.namespaceId()) + object.sha256().length() + 64;
    }

    private static int utf8(String value) { return value.getBytes(StandardCharsets.UTF_8).length; }

    public PaimonRetainedPublication {
        Objects.requireNonNull(root);
        Objects.requireNonNull(revision);
        if (snapshot <= 0 || memberCount <= 0 || memberCount > MAX_MEMBERS
                || !Sha256Digests.isSha256Hex(fingerprint) || !Sha256Digests.isSha256Hex(requestSha256)
                || !Sha256Digests.isSha256Hex(membershipSha256)) {
            throw new IllegalArgumentException("Invalid accepted Paimon publication evidence");
        }
    }

    /** Stable physical root identity; logical names are checked but never sufficient. */
    public record Root(SourceCatalogDeployment deployment, String tenant, UUID tableUuid, String branch,
            String schema, String table, CatalogObjectMembership.Scope scope,
            long schemaId, String schemaFingerprint) {
        public Root {
            Objects.requireNonNull(deployment);
            Objects.requireNonNull(tableUuid);
            Objects.requireNonNull(scope);
            if (!"main".equals(branch) || tenant == null || tenant.isBlank()
                    || schema == null || schema.isBlank() || table == null || table.isBlank()
                    || schemaId < 0 || schemaFingerprint == null || schemaFingerprint.isBlank()) {
                throw new IllegalArgumentException("Incomplete Paimon retained root");
            }
        }
    }
}
