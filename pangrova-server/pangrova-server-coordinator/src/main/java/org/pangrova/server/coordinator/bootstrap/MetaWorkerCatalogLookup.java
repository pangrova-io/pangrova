package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metadata.api.catalog.CatalogDeploymentLookup;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.CoordinatorMembershipSession;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.secret.resolution.SecretTemplates;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.Optional;

/** The dedicated QUERY host publishes only an exact admitted deployment, never resolved credentials. */
record MetaWorkerCatalogLookup(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection projection)
        implements CatalogDeploymentLookup {
    @Override
    public Optional<CatalogDescriptor> findCatalogDescriptorRevision(String name, String incarnation, long revision) {
        var budget = CoordinatorMembershipSession.hardOperationBudget();
        var workflow = MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(budget), budget);
        runtime.requireConfirmedReady(workflow);
        var result = projection.findCatalogDescriptorRevision(name, incarnation, revision)
                .filter(MetaCatalogDeploymentProjection::managedIceberg)
                .filter(MetaWorkerCatalogLookup::referencesOnly);
        runtime.requireConfirmedReady(workflow);
        return result;
    }

    static boolean referencesOnly(CatalogDescriptor descriptor) {
        var properties = descriptor.properties();
        if (!properties.getOrDefault("warehouse", "").startsWith("s3://")) return false;
        CatalogStorageRoutingContract.requireS3Routing(properties);
        String prefix = "native.storage.s3.";
        var token = properties.getOrDefault(prefix + "security-token", "");
        return SecretTemplates.isReference(properties.get(prefix + "access-key"))
                && SecretTemplates.isReference(properties.get(prefix + "secret-key"))
                && (token.isEmpty() || SecretTemplates.isReference(token));
    }
}
