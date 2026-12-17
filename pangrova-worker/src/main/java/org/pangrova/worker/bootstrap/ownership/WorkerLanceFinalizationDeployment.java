package org.pangrova.worker.bootstrap.ownership;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.worker.catalog.CatalogLanceFinalizationOwner;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.http.endpoint.LanceFinalizationResource;

import java.util.Objects;

/** Explicit original release and resolver for one private Worker role; no implicit startup qualification. */
@Internal
public record WorkerLanceFinalizationDeployment(LanceFinalizationQualification qualification,
        CatalogLanceFinalizationOwner.OriginalResolver original, int maxConcurrent) {
    public WorkerLanceFinalizationDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(original);
        if (maxConcurrent <= 0) throw new IllegalArgumentException("Expected bounded Lance finalization concurrency");
    }

    /** Assemble after Native inventory and the original local admission owner have been established. */
    public LanceFinalizationResource endpoint(WorkerComponentRefs refs, String workerId) {
        if (!refs.nativeAvailable() || !(refs.catalogResourceResolver() instanceof WorkerCatalogRuntime catalogs)) {
            throw new IllegalStateException("Lance finalization requires the actual Native catalog runtime");
        }
        if (qualification.indexed()) {
            throw new IllegalStateException("The independently qualified Native BTree finalizer is not installed");
        }
        qualification.requireInventory(CapabilityInventoryCodec.decode(refs.nativeCapabilityInventory()));
        var owner = catalogs.lanceFinalizationOwner(refs.nodeMemoryPool(), refs.memoryArbitrator(), workerId,
                refs.taskManager(), (certificate, command) -> {
                    qualification.requireRole(command.role());
                    var issued = original.requireIssued(certificate, command);
                    qualification.requireStorage(issued.context().source().datasetUri());
                    qualification.requireOperation(issued.context().role().assignment());
                    return issued;
                });
        return new LanceFinalizationResource(owner, maxConcurrent);
    }
}
