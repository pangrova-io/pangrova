package org.pangrova.connector.iceberg;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat;

import java.util.Map;
import java.util.Objects;

/** Artifact-owned official SDK metadata planner; never a publication or physical Worker grant. */
@Internal
public final class IcebergSdkCompactionPlanningFormat implements IcebergCompactionPlanningFormat {
    @Override
    public Lease open(CompactionPlanningRequest request, IcebergCompactionAdmission.PlanningSource source,
            Map<String, String> resolvedCatalog, Runnable requireOwned) {
        Objects.requireNonNull(requireOwned).run();
        Objects.requireNonNull(source);
        if (!source.request().equals(request) || !request.matchesDeployment(source.declaration())) {
            throw new IllegalArgumentException("Iceberg planning service requires the original admitted catalog");
        }
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(source.declaration(),
                source.original().admission().parent().plan().scope(), resolvedCatalog);
        var original = new IcebergCompactionAdmission.PlanningSource(source.original(), source.declaration(),
                request, () -> {
                    requireOwned.run();
                    source.requireActive().run();
                }, uri -> {
                    requireOwned.run();
                    return source.members().require(uri);
                });
        return IcebergRetainedCompactionPlanning.openConfigured(original,
                () -> ObjectStoreProviders.openExplicit(profile));
    }
}
