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
import org.pangrova.protocol.v2.LanceWriteOperation;

import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/** Operation-specific stable ID writes on a signed OSS table, schema and Worker incarnation. */
@Internal
public record LanceOssStableMutationQualification(Set<String> cohorts, String nativeInventorySha256) {
    private static final String PREFIX = "LANCE:OSS:STABLE_ROW_MUTATION_V1:";

    public LanceOssStableMutationQualification {
        cohorts = Set.copyOf(cohorts);
        if (cohorts.isEmpty() || cohorts.size() > 32 || cohorts.stream().anyMatch(
                value -> !value.startsWith(PREFIX) || !Sha256Digests.isSha256Hex(value.substring(PREFIX.length())))) {
            throw new IllegalArgumentException("Expected independent original OSS stable mutation cohorts");
        }
        Sha256Digests.requireSha256(nativeInventorySha256, "OSS stable mutation Native inventory");
    }

    /** Target reads may only serve one of the separately signed mutation operations. */
    public boolean supportsTarget(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            String workerId, WorkerExecutionIdentity worker, CapabilityInventory inventory) {
        return supports(source, catalog, LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE, workerId, worker, inventory)
                || supports(source, catalog, LanceWriteOperation.LANCE_WRITE_OPERATION_MERGE,
                        workerId, worker, inventory);
    }

    /** Whether the live Worker matches the exact signed source and inventory. */
    public boolean supports(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            LanceWriteOperation operation, String workerId, WorkerExecutionIdentity worker,
            CapabilityInventory inventory) {
        if (!LanceOrdinaryPublication.updatesStableRows(operation)) return false;
        return supports(source, catalog, operation.name(), workerId, worker, inventory);
    }

    /** Stable DELETE needs its own release. UPDATE and MERGE never imply it. */
    public boolean supportsDeletion(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            String workerId, WorkerExecutionIdentity worker, CapabilityInventory inventory) {
        return supports(source, catalog, "DELETE_ROWS", workerId, worker, inventory);
    }

    private boolean supports(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog, String operation,
            String workerId, WorkerExecutionIdentity worker, CapabilityInventory inventory) {
        if (worker == null || inventory == null
                || !CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256,
                        Sha256Digests.sha256Hex(inventory.toByteArray()))) {
            return false;
        }
        try {
            return cohorts.contains(cohort(source, catalog, operation, workerId, worker));
        } catch (IllegalArgumentException notOriginal) {
            return false;
        }
    }

    /** Version itself is sealed per task by the original manifest receipt and publication CAS. */
    public static String cohort(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            LanceWriteOperation operation, String workerId, WorkerExecutionIdentity worker) {
        if (!LanceOrdinaryPublication.updatesStableRows(operation)) {
            throw new IllegalArgumentException("Expected UPDATE or MERGE");
        }
        return cohort(source, catalog, operation.name(), workerId, worker);
    }

    /** Bind the qualified deletion producer or its independent observer to one live Worker. */
    public static String deleteCohort(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            String workerId, WorkerExecutionIdentity worker) {
        return cohort(source, catalog, "DELETE_ROWS", workerId, worker);
    }

    private static String cohort(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog, String operation,
            String workerId, WorkerExecutionIdentity worker) {
        SourceSnapshotCodec.encode(source, catalog);
        var root = StorageObjectScope.canonical("oss", source.datasetUri());
        if (source.version() <= 0
                || workerId.isBlank() || root.getRawPath().length() <= 1 || source.datasetUri().endsWith("/")
                || !Sha256Digests.isSha256Hex(source.exactRevisionScopeSha256())
                || source.acceptedOriginRevision() != catalog.getCatalogRevision()
                || !"V2".equals(source.namingScheme())) {
            throw new IllegalArgumentException("Expected the original managed OSS stable mutation table");
        }
        var digest = Sha256Digests.sha256();
        for (var value : List.of("pangrova-lance-oss-stable-row-mutation-v1",
                Sha256Digests.sha256Hex(catalog.toByteArray()), source.tenant(), source.tableId(),
                Long.toString(source.generation()), source.datasetUri(), source.exactRevisionScopeSha256(),
                operation, HexFormat.of().formatHex(source.schemaSha256()), workerId,
                worker.admissionDomainId(), worker.incarnationId())) {
            Sha256Digests.updateUtf8Frame(digest, value);
        }
        return PREFIX + HexFormat.of().formatHex(digest.digest());
    }
}
