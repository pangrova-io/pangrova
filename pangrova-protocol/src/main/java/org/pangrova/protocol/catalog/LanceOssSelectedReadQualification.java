package org.pangrova.protocol.catalog;

import java.util.HexFormat;
import java.util.List;
import java.util.Set;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

/** Same-release qualification for an exact read-only Lance OSS route on one original Worker incarnation. */
@Internal
public record LanceOssSelectedReadQualification(Set<String> cohorts, String acceptanceSha256,
        String nativeInventorySha256) {
    public static final int MAX_COHORTS = 32;
    private static final String PREFIX = "LANCE:OSS:SELECTED_PARTITION_V1:";

    public LanceOssSelectedReadQualification {
        cohorts = requireCohorts(cohorts);
        Sha256Digests.requireSha256(acceptanceSha256, "Lance OSS selected acceptance");
        Sha256Digests.requireSha256(nativeInventorySha256, "Lance OSS installed inventory");
    }

    /** Validates the bounded set of admitted OSS selected-partition cohort identities. */
    public static Set<String> requireCohorts(Set<String> entries) {
        var validated = Set.copyOf(entries);
        if (validated.isEmpty() || validated.size() > MAX_COHORTS || validated.stream().anyMatch(
                value -> !value.startsWith(PREFIX) || !Sha256Digests.isSha256Hex(value.substring(PREFIX.length())))) {
            throw new IllegalArgumentException("Expected independent Lance OSS selected read cohorts");
        }
        return validated;
    }

    /** Validate the immutable transport identity before local release and owner checks. */
    static void requireOriginalOwner(org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner owner) {
        var execution = owner.getExecutionOwner();
        if (!owner.getUnknownFields().asMap().isEmpty() || owner.getExecutionId().isBlank()
                || owner.getControlEpoch() <= 0 || owner.getWorkerId().isBlank() || !owner.hasWorker()
                || !owner.hasExecutionOwner() || !execution.getUnknownFields().asMap().isEmpty()
                || execution.getOwnerId().isBlank() || execution.getOwnerIncarnation().isBlank()
                || execution.getFencingToken() <= 0) {
            throw new IllegalArgumentException("Original OSS partition metadata requires its bounded read owner");
        }
        WorkerExecutionIdentity.from(owner.getWorker());
    }

    /** Worker placement must match the observed Native inventory, not just advertise the same format. */
    public boolean supports(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            WorkerExecutionIdentity worker, CapabilityInventory actual) {
        return worker != null && actual != null && inventoryMatches(actual)
                && cohorts.contains(cohort(source, catalog, worker));
    }

    /** Checks that the current Native inventory is the one observed in signed release evidence. */
    public void requireInventory(CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!inventoryMatches(actual)) {
            throw new IllegalStateException("Lance OSS selected read belongs to another Native release");
        }
    }

    private boolean inventoryMatches(CapabilityInventory actual) {
        return CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                && Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()));
    }

    /**
     * The signed qualification is stable across snapshots of this admitted table generation.
     * The exact version, manifest and source hold are still sealed by every original task.
     */
    public static String cohort(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            WorkerExecutionIdentity worker) {
        SourceSnapshotCodec.encode(source, catalog);
        var root = StorageObjectScope.canonical("oss", source.datasetUri());
        if (root.getRawPath().length() <= 1 || source.datasetUri().endsWith("/")
                || !Sha256Digests.isSha256Hex(source.exactRevisionScopeSha256())
                || source.acceptedOriginRevision() != catalog.getCatalogRevision()
                || !"V2".equals(source.namingScheme())) {
            throw new IllegalArgumentException("Lance OSS selected evidence requires its original managed cohort");
        }
        var digest = Sha256Digests.sha256();
        for (String value : List.of("pangrova-lance-oss-selected-partition-cohort-v1",
                Sha256Digests.sha256Hex(catalog.toByteArray()), source.tenant(), source.tableId(),
                Long.toString(source.generation()), source.datasetUri(), source.exactRevisionScopeSha256(),
                worker.admissionDomainId(), worker.incarnationId())) {
            Sha256Digests.updateUtf8Frame(digest, value);
        }
        return PREFIX + HexFormat.of().formatHex(digest.digest());
    }
}
