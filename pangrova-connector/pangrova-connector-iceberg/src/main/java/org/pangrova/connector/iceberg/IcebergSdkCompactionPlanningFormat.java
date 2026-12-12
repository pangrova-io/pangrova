package org.pangrova.connector.iceberg;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.iceberg.write.IcebergCompactionGroupCodec;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat;
import org.pangrova.protocol.catalog.enums.IcebergCompactionGroupKind;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Artifact-owned official SDK metadata planner; never a publication or physical Worker grant. */
@Internal
public final class IcebergSdkCompactionPlanningFormat implements IcebergCompactionPlanningFormat {
    @Override
    public Lease open(CompactionPlanningRequest request, PlanningInput input,
            Map<String, String> resolvedCatalog, Runnable requireOwned) {
        Objects.requireNonNull(requireOwned).run();
        var source = Objects.requireNonNull(input).source();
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
        return IcebergRetainedCompactionPlanning.openConfigured(original, input.windowBytes(), input.readStreams(),
                () -> ObjectStoreProviders.openExplicit(profile), input.deleteAware());
    }

    @Override
    public IcebergCompactionGroupKind groupKind(CompactionPlan.Group group) {
        if (IcebergCompactionGroupCodec.isOrdinaryReference(group)) return IcebergCompactionGroupKind.ORDINARY;
        if (IcebergCompactionGroupCodec.isSortedReference(group)) return IcebergCompactionGroupKind.NATIVE_SORT;
        if (IcebergCompactionAdmission.isDeleteAwareReference(group)) return IcebergCompactionGroupKind.DELETE_AWARE;
        return IcebergCompactionGroupKind.UNRECOGNIZED;
    }

    @Override
    public List<CatalogObjectMembership.Required> originalStageInputs(StageHeader original,
            Map<String, String> resolved, int windowBytes, int readStreams, boolean deleteAware,
            Runnable requireOwned) {
        var scope = original.original().admission().parent().plan().scope();
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(original.declaration(), scope, resolved);
        boolean groupDeleteAware = IcebergCompactionAdmission.isDeleteAwareReference(
                original.request().attempt().group());
        if (groupDeleteAware && !deleteAware) {
            throw new IllegalArgumentException("Original delete-aware metadata role is not qualified");
        }
        return IcebergRetainedCompactionStage.readGroup(original, () -> ObjectStoreProviders.openExplicit(profile),
                windowBytes, readStreams, original.request().nativeSort(), groupDeleteAware, requireOwned).members();
    }
}
