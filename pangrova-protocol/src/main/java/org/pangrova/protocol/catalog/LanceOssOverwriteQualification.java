package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/** Independently accepted ordinary OSS replacement; selected reads and APPEND cannot qualify it. */
@Internal
public record LanceOssOverwriteQualification(Set<String> cohorts, String nativeInventorySha256) {
    private static final String PREFIX = "LANCE:OSS:ORDINARY_OVERWRITE_V1:";

    public LanceOssOverwriteQualification {
        cohorts = Set.copyOf(cohorts);
        if (cohorts.isEmpty() || cohorts.size() > 32 || cohorts.stream().anyMatch(
                value -> !value.startsWith(PREFIX) || !Sha256Digests.isSha256Hex(value.substring(PREFIX.length())))) {
            throw new IllegalArgumentException("Expected independent original OSS replacement cohorts");
        }
        Sha256Digests.requireSha256(nativeInventorySha256, "OSS overwrite Native inventory");
    }

    /** Whether the live Worker matches the exact signed source and inventory. */
    public boolean supports(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            String workerId, WorkerExecutionIdentity worker, CapabilityInventory inventory) {
        if (worker == null || inventory == null
                || !CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256,
                        Sha256Digests.sha256Hex(inventory.toByteArray()))) {
            return false;
        }
        try {
            return cohorts.contains(cohort(source, catalog, workerId, worker));
        } catch (IllegalArgumentException notOriginal) {
            return false;
        }
    }

    /** Version itself is sealed per task by the original manifest receipt and publication CAS. */
    public static String cohort(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog, String workerId,
            WorkerExecutionIdentity worker) {
        SourceSnapshotCodec.encode(source, catalog);
        var root = StorageObjectScope.canonical("oss", source.datasetUri());
        if (workerId.isBlank() || root.getRawPath().length() <= 1 || source.datasetUri().endsWith("/")
                || !Sha256Digests.isSha256Hex(source.exactRevisionScopeSha256())
                || source.acceptedOriginRevision() != catalog.getCatalogRevision()
                || !"V2".equals(source.namingScheme())) {
            throw new IllegalArgumentException("Expected the original managed OSS replacement table");
        }
        var digest = Sha256Digests.sha256();
        for (var value : List.of("pangrova-lance-oss-ordinary-overwrite-v1",
                Sha256Digests.sha256Hex(catalog.toByteArray()), source.tenant(), source.tableId(),
                Long.toString(source.generation()), source.datasetUri(), source.exactRevisionScopeSha256(), workerId,
                worker.admissionDomainId(), worker.incarnationId())) {
            Sha256Digests.updateUtf8Frame(digest, value);
        }
        return PREFIX + HexFormat.of().formatHex(digest.digest());
    }
}
