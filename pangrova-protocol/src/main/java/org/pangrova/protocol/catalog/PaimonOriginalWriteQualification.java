package org.pangrova.protocol.catalog;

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
public record PaimonOriginalWriteQualification(Set<String> cohorts, String nativeInventorySha256) {
    private static final String PREFIX = "PAIMON211:ISSUED_WRITE_V1:";

    public PaimonOriginalWriteQualification {
        cohorts = Set.copyOf(cohorts);
        if (cohorts.isEmpty() || cohorts.size() > 32 || cohorts.stream().anyMatch(token -> !valid(token))
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw new IllegalArgumentException("Invalid Paimon issued write qualification");
        }
    }

    public static boolean valid(String token) {
        return token != null && token.startsWith(PREFIX)
                && Sha256Digests.isSha256Hex(token.substring(PREFIX.length()));
    }

    public boolean supports(CatalogExecutionBinding catalog, String tenant) {
        return cohorts.contains(cohort(catalog, tenant));
    }

    /** Verify the advertised Native inventory before the Worker registers. */
    public void requireInventory(String advertised) {
        var inventory = CapabilityInventoryCodec.decode(advertised);
        if (!CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256,
                        Sha256Digests.sha256Hex(inventory.toByteArray()))) {
            throw new IllegalStateException("Paimon issued writes require their accepted Native inventory");
        }
    }

    /** Frame the original catalog identity and authenticated tenant for offline qualification. */
    public static String cohort(CatalogExecutionBinding catalog, String tenant) {
        var checksum = catalog.getConfigurationFingerprint();
        if (!"paimon".equals(catalog.getConnectorProvider()) || catalog.getCatalogName().isBlank()
                || catalog.getCatalogIncarnationId().isBlank() || catalog.getCatalogRevision() <= 0
                || !catalog.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32 || !checksum.getUnknownFields().asMap().isEmpty()
                || tenant == null || tenant.isBlank()) {
            throw new IllegalArgumentException("Invalid Paimon issued write scope");
        }
        var digest = Sha256Digests.sha256();
        for (String frame : new String[] {"pangrova-paimon-issued-write-v1", catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), Long.toString(catalog.getCatalogRevision()),
                HexFormat.of().formatHex(checksum.getDigest().toByteArray()), tenant}) {
            Sha256Digests.updateUtf8Frame(digest, frame);
        }
        return PREFIX + HexFormat.of().formatHex(digest.digest());
    }
}
