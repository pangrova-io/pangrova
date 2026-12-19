package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.enums.ConnectorFormat;
import java.util.HexFormat;
import java.util.Set;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;

/** Signed deployment scope. Every individual write still requires its durable task admission. */
@Internal
public record OriginalSdkWriteQualification(ConnectorFormat format, Set<String> cohorts,
        String nativeInventorySha256) {
    private static String prefix(ConnectorFormat format) {
        return switch (format) {
            case PAIMON -> "PAIMON211:ISSUED_WRITE_V1:";
            case ICEBERG -> "ICEBERG112:ISSUED_WRITE_V1:";
            default -> throw new IllegalArgumentException("Unsupported original SDK writer " + format);
        };
    }

    public OriginalSdkWriteQualification {
        cohorts = Set.copyOf(cohorts);
        if (cohorts.isEmpty() || cohorts.size() > 32 || cohorts.stream().anyMatch(token -> !valid(format, token))
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw new IllegalArgumentException("Invalid Original SDK issued write qualification");
        }
    }

    public static boolean valid(ConnectorFormat format, String token) {
        var prefix = prefix(format);
        return token != null && token.startsWith(prefix)
                && Sha256Digests.isSha256Hex(token.substring(prefix.length()));
    }

    /** Reject other providers before comparing the exact tenant and catalog revision. */
    public boolean supports(CatalogExecutionBinding catalog, String tenant) {
        if (!format.connectorId().equals(catalog.getConnectorProvider())) {
            throw new IllegalArgumentException("Wrong provider for signed SDK writer");
        }
        return cohorts.contains(cohort(catalog, tenant));
    }

    /** Verify the advertised Native inventory before the Worker registers. */
    public void requireInventory(String advertised) {
        var inventory = CapabilityInventoryCodec.decode(advertised);
        if (!CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256,
                        Sha256Digests.sha256Hex(inventory.toByteArray()))) {
            throw new IllegalStateException("Original SDK issued writes require their accepted Native inventory");
        }
    }

    /** Frame the original catalog identity and authenticated tenant for offline qualification. */
    public static String cohort(CatalogExecutionBinding catalog, String tenant) {
        var checksum = catalog.getConfigurationFingerprint();
        var format = ConnectorFormat.fromConnectorId(catalog.getConnectorProvider());
        if (catalog.getCatalogName().isBlank()
                || catalog.getCatalogIncarnationId().isBlank() || catalog.getCatalogRevision() <= 0
                || !catalog.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32 || !checksum.getUnknownFields().asMap().isEmpty()
                || tenant == null || tenant.isBlank()) {
            throw new IllegalArgumentException("Invalid Original SDK issued write scope");
        }
        var digest = Sha256Digests.sha256();
        for (String frame : new String[] {"pangrova-" + format.connectorId() + "-issued-write-v1",
                catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), Long.toString(catalog.getCatalogRevision()),
                HexFormat.of().formatHex(checksum.getDigest().toByteArray()), tenant}) {
            Sha256Digests.updateUtf8Frame(digest, frame);
        }
        return prefix(format) + HexFormat.of().formatHex(digest.digest());
    }
}
