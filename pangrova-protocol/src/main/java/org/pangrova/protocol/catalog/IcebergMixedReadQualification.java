package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.IcebergMixedReadContract;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HexFormat;
import java.util.Set;

/** Independent, same-version evidence for a v2 Parquet mixed delete reader. Never grants storage access. */
@Internal
public record IcebergMixedReadQualification(Set<String> cohorts, String acceptanceSha256,
        String nativeInventorySha256) {
    public static final long MAXIMUM_POSITION_ROWS = 16_384;
    public static final long MAXIMUM_EQUALITY_KEYS = IcebergEqualityReadQualification.V1_KEYS;
    public static final long MAXIMUM_EQUALITY_KEY_BYTES = IcebergEqualityReadQualification.V1_KEY_BYTES;
    private static final int EQUALITY_KEY_OVERHEAD_BYTES = 64;
    private static final String PREFIX = "ICEBERG112:MIXED_READ_V2:";

    public IcebergMixedReadQualification {
        cohorts = Set.copyOf(cohorts);
        if (cohorts.isEmpty() || cohorts.size() > 32
                || cohorts.stream().anyMatch(key -> !key.startsWith(PREFIX)
                        || !Sha256Digests.isSha256Hex(key.substring(PREFIX.length())))
                || !Sha256Digests.isSha256Hex(acceptanceSha256)
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw new IllegalArgumentException("Expected independent retained Iceberg mixed READ acceptance");
        }
    }

    /** Checks the cohort and both fixed decoder reservations before any Worker-local storage is lent. */
    public DataSplit requireOriginalTask(TaskRequest task, WorkerExecutionIdentity worker) {
        var split = requireAdmissionShape(task);
        if (worker == null || !worker.toProto().equals(task.getAttempt().getWorkerExecutionIdentity())
                || !supports(split, task.getSecurity().getTenantId(), worker)) {
            throw new IllegalArgumentException("Retained Iceberg mixed READ is outside its accepted Worker cohort");
        }
        return split;
    }

    /** Recognizes the bounded wire shape only; neither placement nor storage is granted here. */
    public static DataSplit requireAdmissionShape(TaskRequest task) {
        long reservedEquality = MAXIMUM_EQUALITY_KEY_BYTES + MAXIMUM_EQUALITY_KEYS * EQUALITY_KEY_OVERHEAD_BYTES;
        return IcebergMixedReadContract.requireTask(task, MAXIMUM_POSITION_ROWS, reservedEquality);
    }

    /** Requires the exact Native inventory named by verified mixed-read acceptance. */
    public void requireInventory(CapabilityInventory inventory) {
        CapabilityInventoryCodec.validate(inventory);
        if (!inventoryMatches(inventory)) {
            throw new IllegalStateException("Iceberg mixed READ acceptance belongs to another Native release");
        }
    }

    public boolean supports(DataSplit split, String tenant, WorkerExecutionIdentity worker) {
        return worker != null && cohorts.contains(cohort(split, tenant, worker));
    }

    /** Verifies the independently installed original scope before the SDK opens a split. */
    public boolean supports(RetainedIcebergSnapshot selected, WorkerExecutionIdentity worker) {
        if (worker == null) return false;
        var catalog = selected.catalog();
        var deployment = catalog.deployment();
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider(catalog.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(catalog)).build();
        return cohorts.contains(cohort(binding, selected.key().tenant(), selected.tableRoot(),
                selected.members().get(selected.metadataUri()).revision(), worker));
    }

    public boolean inventoryMatches(CapabilityInventory inventory) {
        return inventory != null && CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                && Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(inventory.toByteArray()));
    }

    /** The v2 signing domain cannot be exchanged for an old equality-only qualification. */
    public static String cohort(DataSplit split, String tenant, WorkerExecutionIdentity worker) {
        return cohort(split.getCatalog(), tenant, split.getIcebergExactTableRoot(),
                ExactSourceReadContract.inspectIcebergMixedCandidate(split), worker);
    }

    private static String cohort(CatalogExecutionBinding binding, String tenant, String root,
            ExactObjectRevision revision, WorkerExecutionIdentity worker) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova-iceberg-mixed-read-cohort-v2");
        IcebergEqualityReadQualification.updateOriginalScope(digest, binding, tenant, root, revision, worker);
        Sha256Digests.updateUtf8Frame(digest, Long.toString(MAXIMUM_EQUALITY_KEYS));
        Sha256Digests.updateUtf8Frame(digest, Long.toString(MAXIMUM_EQUALITY_KEY_BYTES));
        Sha256Digests.updateUtf8Frame(digest, Long.toString(MAXIMUM_POSITION_ROWS));
        return PREFIX + HexFormat.of().formatHex(digest.digest());
    }
}
