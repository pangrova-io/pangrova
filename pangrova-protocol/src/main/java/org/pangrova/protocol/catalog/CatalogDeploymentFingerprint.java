package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.v2.Checksum;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Comparator;

/** Canonical SHA-256 fingerprint for an unresolved catalog deployment. */
public final class CatalogDeploymentFingerprint {

    private CatalogDeploymentFingerprint() {}

    /** Computes the canonical deployment fingerprint before local secret resolution. */
    public static Checksum checksum(CatalogDeploymentResponse descriptor) {
        return checksum(descriptor.catalogName(), descriptor.connectorProvider(), descriptor.catalogIncarnationId(),
                descriptor.catalogRevision(), descriptor.properties(), descriptor.allowedTenants(),
                descriptor.storageContract());
    }

    /** The same versioned wire commitment for a catalog authority, without constructing a REST DTO. */
    public static Checksum checksum(SourceCatalogDeclaration declaration) {
        var d = declaration.deployment();
        return checksum(d.catalog(), declaration.provider(), d.incarnation(), d.revision(), declaration.properties(),
                declaration.allowedTenants(), declaration.storageContract());
    }

    private static Checksum checksum(String name, String provider, String incarnation, long revision,
            java.util.Map<String, String> properties, java.util.Set<String> tenants,
            ConnectorStorageContract storage) {
        StringBuilder canonical = new StringBuilder()
                .append(name).append('\n')
                .append(provider).append('\n')
                .append(incarnation).append('\n')
                .append(revision).append('\n');
        properties.entrySet().stream()
                .sorted(java.util.Map.Entry.comparingByKey())
                .forEach(entry -> appendPart(canonical, entry.getKey(), entry.getValue()));
        tenants.stream().sorted(Comparator.naturalOrder())
                .forEach(tenant -> appendPart(canonical, "tenant", tenant));
        Checksum legacy = ProtocolChecksums.sha256(canonical.toString().getBytes(StandardCharsets.UTF_8));
        if (storage == null) return legacy;
        // Existing historical fingerprints remain bit-for-bit stable. New sealed
        // revisions commit both the old declaration and the complete typed routing policy.
        StringBuilder sealed = new StringBuilder("pangrova.catalog-deployment/storage-v2\n")
                .append(java.util.HexFormat.of().formatHex(legacy.getDigest().toByteArray())).append('\n');
        appendPart(sealed, "provider", storage.provider());
        appendPart(sealed, "revision", Integer.toString(storage.revision()));
        storage.routes().entrySet().stream()
                .sorted(Comparator.comparing(route -> route.getKey().name()))
                .forEach(route -> appendPart(sealed, route.getKey().name(), route.getValue().name()));
        return ProtocolChecksums.sha256(sealed.toString().getBytes(StandardCharsets.UTF_8));
    }

    /** Verifies an expected SHA-256 fingerprint against the catalog deployment. */
    public static boolean matches(Checksum expected, CatalogDeploymentResponse descriptor) {
        return matchesChecksum(expected, checksum(descriptor));
    }

    /** Checks a sealed Worker descriptor against the catalog domain declaration read in the publication transaction. */
    public static boolean matches(Checksum expected, SourceCatalogDeclaration declaration) {
        return matchesChecksum(expected, checksum(declaration));
    }

    private static boolean matchesChecksum(Checksum expected, Checksum actual) {
        return expected.getAlgorithm() == Checksum.Algorithm.ALGORITHM_SHA256
                && expected.getDigest().size() == 32
                && MessageDigest.isEqual(
                        expected.getDigest().toByteArray(), actual.getDigest().toByteArray());
    }

    private static void appendPart(StringBuilder target, String key, String value) {
        target.append(key.length()).append(':').append(key)
                .append(value.length()).append(':').append(value).append('\n');
    }
}
