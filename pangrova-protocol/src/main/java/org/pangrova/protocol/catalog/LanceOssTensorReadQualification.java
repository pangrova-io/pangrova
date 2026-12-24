package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.util.Set;

/** Independent public tensor proof over the existing selected partition cohort; not a query or storage grant. */
@Internal
public record LanceOssTensorReadQualification(Set<String> cohorts, String acceptanceSha256,
        String nativeInventorySha256, LanceOssSelectedReadQualification selected) {
    private static final String PREFIX = "LANCE:OSS:TENSOR_SNAPSHOT_V1:";
    private static final String SELECTED_PREFIX = "LANCE:OSS:SELECTED_PARTITION_V1:";

    public LanceOssTensorReadQualification {
        cohorts = Set.copyOf(cohorts);
        Sha256Digests.requireSha256(acceptanceSha256, "Lance OSS public tensor acceptance");
        Sha256Digests.requireSha256(nativeInventorySha256, "Lance OSS public tensor inventory");
        java.util.Objects.requireNonNull(selected);
        if (cohorts.isEmpty() || cohorts.size() > LanceOssSelectedReadQualification.MAX_COHORTS
                || cohorts.stream().anyMatch(value -> !value.startsWith(PREFIX)
                        || !Sha256Digests.isSha256Hex(value.substring(PREFIX.length())))
                || !Sha256Digests.equalSha256(selected.nativeInventorySha256(), nativeInventorySha256)
                || Sha256Digests.equalSha256(selected.acceptanceSha256(), acceptanceSha256)
                || !cohorts.stream().map(value -> SELECTED_PREFIX + value.substring(PREFIX.length()))
                        .allMatch(selected.cohorts()::contains)) {
            throw new IllegalArgumentException("Public tensor requires independent original selected OSS evidence");
        }
    }

    /** Compute the same source/incarnation digest as the existing original selected authority, with a distinct role. */
    public static String cohort(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            WorkerExecutionIdentity worker) {
        var original = LanceOssSelectedReadQualification.cohort(source, catalog, worker);
        return PREFIX + original.substring(SELECTED_PREFIX.length());
    }

    /** Require the live immutable connector observation, not a logical Worker ID alone. */
    public void requireDeclaredWorker(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog,
            RetainedReadWorker worker) {
        java.util.Objects.requireNonNull(worker);
        var identity = new WorkerExecutionIdentity(worker.admissionDomainId(), worker.incarnationId());
        if (!Sha256Digests.equalSha256(nativeInventorySha256, worker.inventorySha256())
                || !selected.cohorts().contains(LanceOssSelectedReadQualification.cohort(source, catalog, identity))
                || !cohorts.contains(cohort(source, catalog, identity))) {
            throw new SecurityException("Lance OSS tensor does not own this original source and Worker");
        }
    }
}
