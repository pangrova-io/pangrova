package org.pangrova.server.coordinator.bootstrap.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/** Exact private namespace shared by deployment verification and the catalog reader. */
@Internal
public record CatalogConfigProviderPolicy(StorageType provider, String scopeSha256, String keyPrefix) {
    private static final int MAX_CONFIG_PREFIX_LENGTH = 800;

    public CatalogConfigProviderPolicy {
        if ((provider != StorageType.S3 && provider != StorageType.OSS)
                || !Sha256Digests.isSha256Hex(scopeSha256) || scopeSha256.matches("0{64}")
                || keyPrefix == null || keyPrefix.isEmpty() || keyPrefix.length() > MAX_CONFIG_PREFIX_LENGTH
                || !keyPrefix.matches("[A-Za-z0-9/_.=-]+")
                || java.util.Arrays.stream(keyPrefix.split("/", -1))
                    .anyMatch(p -> p.isEmpty() || p.equals(".") || p.equals(".."))) {
            throw new IllegalArgumentException(
                    "Catalog config policy must bind an exact private provider namespace");
        }
    }

    public static CatalogConfigProviderPolicy fromConfiguredLocation(ObjectLocation location) {
        return new CatalogConfigProviderPolicy(location.profile().type(), location.revisionScopeSha256(),
                location.baseKey());
    }

    static CatalogConfigProviderPolicy fromObservation(CoordinatorCatalogConfigPolicy observation) {
        StorageType provider = switch (observation.getProvider()) {
            case S3 -> StorageType.S3;
            case OSS -> StorageType.OSS;
            default -> throw new IllegalArgumentException("Unknown catalog config provider");
        };
        var policy = new CatalogConfigProviderPolicy(provider,
                HexFormat.of().formatHex(observation.getScopeSha256().toByteArray()), observation.getKeyPrefix());
        if (!Sha256Digests.equalSha256(policy.commitment(),
                HexFormat.of().formatHex(observation.getProviderPolicySha256().toByteArray()))) {
            throw new IllegalArgumentException("Catalog config provider policy commitment mismatch");
        }
        return policy;
    }

    /** Same private object key for the original reservation and the selected immutable readback. */
    static String relativePath(String name, String incarnation, long revision, String contentSha256) {
        return Sha256Digests.sha256Hex(name) + "/" + Sha256Digests.sha256Hex(incarnation)
                + "/" + revision + "/" + contentSha256 + ".json";
    }

    /** Hashes the provider, exact storage scope and key prefix using the MetaServer wire format. */
    public String commitment() {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            out.write("PANGROVA-META-ORIGINAL-CATALOG-CONFIG-PROVIDER-POLICY-V17\0"
                    .getBytes(StandardCharsets.US_ASCII));
            out.writeByte(provider == StorageType.S3 ? 1 : 2);
            out.write(HexFormat.of().parseHex(scopeSha256));
            out.writeUTF(keyPrefix);
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode exact catalog config provider policy", impossible);
        }
    }
}
