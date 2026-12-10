package org.pangrova.connector.iceberg;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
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
        if (!source.request().equals(request) || !request.matchesDeployment(source.declaration())
                || !Objects.equals(source.declaration().properties().get("warehouse"),
                        resolvedCatalog.get("warehouse"))) {
            throw new IllegalArgumentException("Iceberg planning service requires the original admitted catalog");
        }
        var parent = source.original().admission().parent().plan();
        String root = parent.scope().tableRoot();
        var location = IcebergReservedWritePlan.location(source.declaration(), root);
        var profile = IcebergStorageProfile.from(root, location.profile().type(), resolvedCatalog);
        var resolved = new ObjectLocation(profile, profile.prefix());
        if (!Sha256Digests.equalSha256(location.revisionScopeSha256(), resolved.revisionScopeSha256())
                || !Sha256Digests.equalSha256(parent.scope().namespaceId(), resolved.revisionScopeSha256())) {
            throw new IllegalArgumentException("Iceberg planning storage route differs from the original source");
        }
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
