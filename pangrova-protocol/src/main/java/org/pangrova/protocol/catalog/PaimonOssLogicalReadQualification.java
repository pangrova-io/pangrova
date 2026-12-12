package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.PaimonOssLogicalReadContract;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.util.HexFormat;
import java.util.Set;

/** Independent release cohort for the existing ordinary exact fixed-PK logical read, not storage authority. */
@Internal
public record PaimonOssLogicalReadQualification(Set<String> cohorts, String acceptanceSha256,
        String nativeInventorySha256) {
    public static final int MAX_COHORTS = 32;
    private static final String PREFIX = "PAIMON211:OSS:FIXED_PK_LOGICAL_V1:";

    public PaimonOssLogicalReadQualification {
        cohorts = Set.copyOf(cohorts);
        if (cohorts.isEmpty() || cohorts.size() > MAX_COHORTS
                || cohorts.stream().anyMatch(key -> !key.startsWith(PREFIX)
                        || !Sha256Digests.isSha256Hex(key.substring(PREFIX.length())))
                || !Sha256Digests.isSha256Hex(acceptanceSha256)
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw new IllegalArgumentException("Expected exact independent Paimon OSS logical release");
        }
    }

    public boolean supports(PaimonOssLogicalReadContract.Source source, WorkerExecutionIdentity worker) {
        return worker != null && cohorts.contains(cohort(source, worker));
    }

    /** The accepted inventory is compared to the actual installed Native/registered Worker inventory. */
    public void requireInventory(CapabilityInventory inventory) {
        CapabilityInventoryCodec.validate(inventory);
        if (!inventoryMatches(inventory)) {
            throw new IllegalStateException("Paimon OSS logical acceptance belongs to another Native release");
        }
    }

    /** Matches an already registered immutable inventory; a nonmatching Worker is not selected. */
    public boolean inventoryMatches(CapabilityInventory inventory) {
        return inventory != null && CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                && Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(inventory.toByteArray()));
    }

    /** Canonical token signed by the independent release acceptance authority, never by a query or Worker. */
    public static String cohort(PaimonOssLogicalReadContract.Source source, WorkerExecutionIdentity worker) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova-paimon-oss-logical-read-cohort-v1");
        Sha256Digests.updateUtf8Frame(digest, source.catalog().getCatalogName());
        Sha256Digests.updateUtf8Frame(digest, source.catalog().getCatalogIncarnationId());
        Sha256Digests.updateUtf8Frame(digest, Long.toString(source.catalog().getCatalogRevision()));
        Sha256Digests.updateUtf8Frame(digest, HexFormat.of().formatHex(
                source.catalog().getConfigurationFingerprint().getDigest().toByteArray()));
        Sha256Digests.updateUtf8Frame(digest, source.tenant());
        Sha256Digests.updateUtf8Frame(digest, source.tableRoot());
        Sha256Digests.updateUtf8Frame(digest, source.scopeSha256());
        Sha256Digests.updateUtf8Frame(digest, worker.admissionDomainId());
        Sha256Digests.updateUtf8Frame(digest, worker.incarnationId());
        return PREFIX + HexFormat.of().formatHex(digest.digest());
    }
}
