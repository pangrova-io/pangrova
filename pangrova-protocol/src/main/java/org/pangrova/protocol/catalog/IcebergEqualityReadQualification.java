package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.DataSplit;

import java.util.HexFormat;
import java.util.Set;

/** Acceptance of one read cohort; never grants storage access or weakens the original task fence. */
@Internal
public record IcebergEqualityReadQualification(Set<String> cohorts, String acceptanceSha256,
        String nativeInventorySha256, long maximumDecodedKeys, long maximumEncodedKeyBytes) {
    public static final long V1_KEYS = 16_384;
    public static final long V1_KEY_BYTES = 2L * 1024 * 1024;
    private static final String PREFIX = "ICEBERG112:EQUALITY_READ_V1:";
    private static final int MAX_COHORTS = 32;

    public IcebergEqualityReadQualification {
        cohorts = Set.copyOf(cohorts);
        if (cohorts.isEmpty() || cohorts.size() > MAX_COHORTS
                || cohorts.stream().anyMatch(key -> !key.startsWith(PREFIX)
                        || !Sha256Digests.isSha256Hex(key.substring(PREFIX.length())))
                || !Sha256Digests.isSha256Hex(acceptanceSha256)
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)
                || maximumDecodedKeys <= 0 || maximumEncodedKeyBytes <= 0) {
            throw new IllegalArgumentException("Expected independently accepted Iceberg equality read");
        }
    }

    /** Uses the fixed V1 key and byte budgets, never a memory-derived or caller-supplied limit. */
    public static IcebergEqualityReadQualification v1(Set<String> cohorts, String acceptanceSha256,
            String nativeInventorySha256) {
        return new IcebergEqualityReadQualification(cohorts, acceptanceSha256, nativeInventorySha256,
                V1_KEYS, V1_KEY_BYTES);
    }

    public boolean supports(DataSplit split, String tenant, WorkerExecutionIdentity worker) {
        var revision = org.pangrova.protocol.source.ExactSourceReadContract.inspectIcebergEqualityCandidate(split);
        return supports(split.getCatalog(), tenant, split.getIcebergExactTableRoot(), revision, worker);
    }

    /** Evaluates only the accepted root at planning time; matching physical splits are checked again at placement. */
    public boolean supports(RetainedIcebergSnapshot retained, WorkerExecutionIdentity worker) {
        var catalog = retained.catalog();
        var deployment = catalog.deployment();
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider(catalog.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(catalog)).build();
        return supports(binding, retained.key().tenant(), retained.tableRoot(),
                retained.members().get(retained.metadataUri()).revision(), worker);
    }

    private boolean supports(CatalogExecutionBinding catalog, String tenant, String root,
            ExactObjectRevision revision, WorkerExecutionIdentity worker) {
        return worker != null && cohorts.contains(cohort(catalog, tenant, root, revision, worker,
                maximumDecodedKeys, maximumEncodedKeyBytes));
    }

    /** Reject a deployment whose actual inventory is not the one named by acceptance. */
    public void requireInventory(CapabilityInventory inventory) {
        CapabilityInventoryCodec.validate(inventory);
        if (!inventoryMatches(inventory)) {
            throw new IllegalStateException("Iceberg equality read acceptance belongs to another Native release");
        }
    }

    public boolean inventoryMatches(CapabilityInventory inventory) {
        return inventory != null && CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                && Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(inventory.toByteArray()));
    }

    /** Signs the provider, tenant, original catalog and selected Worker along with explicit decoder budgets. */
    public static String cohort(DataSplit split, String tenant, WorkerExecutionIdentity worker,
            long maximumDecodedKeys, long maximumEncodedKeyBytes) {
        var revision = org.pangrova.protocol.source.ExactSourceReadContract.inspectIcebergEqualityCandidate(split);
        return cohort(split.getCatalog(), tenant, split.getIcebergExactTableRoot(), revision, worker,
                maximumDecodedKeys, maximumEncodedKeyBytes);
    }

    private static String cohort(CatalogExecutionBinding catalog, String tenant, String root,
            ExactObjectRevision revision, WorkerExecutionIdentity worker,
            long maximumDecodedKeys, long maximumEncodedKeyBytes) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova-iceberg-equality-read-cohort-v1");
        updateOriginalScope(digest, catalog, tenant, root, revision, worker);
        Sha256Digests.updateUtf8Frame(digest, Long.toString(maximumDecodedKeys));
        Sha256Digests.updateUtf8Frame(digest, Long.toString(maximumEncodedKeyBytes));
        return PREFIX + HexFormat.of().formatHex(digest.digest());
    }

    static void updateOriginalScope(java.security.MessageDigest digest, CatalogExecutionBinding catalog,
            String tenant, String root, ExactObjectRevision revision, WorkerExecutionIdentity worker) {
        Sha256Digests.updateUtf8Frame(digest, HexFormat.of().formatHex(catalog.toByteArray()));
        Sha256Digests.updateUtf8Frame(digest, tenant);
        Sha256Digests.updateUtf8Frame(digest, root);
        Sha256Digests.updateUtf8Frame(digest, revision.provider().name());
        Sha256Digests.updateUtf8Frame(digest, revision.scopeSha256());
        Sha256Digests.updateUtf8Frame(digest, worker.admissionDomainId());
        Sha256Digests.updateUtf8Frame(digest, worker.incarnationId());
    }
}
