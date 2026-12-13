package org.pangrova.worker.bootstrap.ownership;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.worker.catalog.CatalogLanceRecordedPlanningOwner;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.http.endpoint.LanceRecordedPlanningResource;

import java.util.Objects;
import java.util.function.BiFunction;

/** Explicit release projection for the existing read-only Native Worker planning route. */
@Internal
public record WorkerLanceRecordedPlanningDeployment(LanceRecordedPlanningQualification qualification,
        BiFunction<SourceCatalogDeclaration, String, ManagedSourceCatalog> authority,
        CatalogLanceRecordedPlanningOwner.OriginalResolver original, int maxConcurrent) {
    public WorkerLanceRecordedPlanningDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(authority);
        Objects.requireNonNull(original);
        if (maxConcurrent <= 0) throw new IllegalArgumentException("Expected bounded planning concurrency");
    }

    /** Builds the private endpoint against the current Worker and its independently verified inventory. */
    public LanceRecordedPlanningResource endpoint(WorkerComponentRefs refs) {
        if (!refs.nativeAvailable() || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime catalogs)) {
            throw new IllegalStateException("Lance recorded planning requires the actual Native catalog runtime");
        }
        qualification.requireInventory(CapabilityInventoryCodec.decode(refs.nativeCapabilityInventory()));
        var owner = catalogs.lanceRecordedPlanningOwner(authority, refs.nodeMemoryPool(), refs.memoryArbitrator(),
                refs.taskManager().currentAdmissionOwner(), original);
        return new LanceRecordedPlanningResource(owner, maxConcurrent);
    }
}
