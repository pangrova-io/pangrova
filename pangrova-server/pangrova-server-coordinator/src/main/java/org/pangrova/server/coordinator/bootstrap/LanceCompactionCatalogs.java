package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.security.api.secret.SecretResolver;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** Resolves the operator's exact catalog scope via the initialized Coordinator owners. */
final class LanceCompactionCatalogs {
    private LanceCompactionCatalogs() {}

    record Scope(CatalogExecutionBinding binding, String tenant, LanceOrdinaryRewriteGroup.Profile profile) {
        Scope {
            Objects.requireNonNull(binding);
            Objects.requireNonNull(profile);
            if (tenant == null || tenant.isBlank()
                    || !ConnectorFormat.LANCE.connectorId().equals(binding.getConnectorProvider())) {
                throw new IllegalArgumentException("Lance compaction requires an exact Lance catalog and tenant");
            }
        }
    }

    static LanceRecordedCompactionDeployment.Catalog resolve(Scope scope,
            Function<String, Optional<CatalogDescriptor>> current, PluginConnectorHandleFactory plugins,
            SecretResolver secrets, Function<CatalogDescriptor, Optional<ManagedSourceCatalog>> owner) {
        var descriptor = current.apply(scope.binding().getCatalogName())
                .filter(value -> value.state() == CatalogState.ACTIVE
                        && value.deploymentUse() == CatalogDeploymentUse.SERVING
                        && CatalogExecutionBindingFactory.from(value).equals(scope.binding())
                        && (value.allowedTenants().isEmpty() || value.allowedTenants().contains(scope.tenant())))
                .orElseThrow(() -> new IllegalStateException("The exact qualified Lance catalog is not serving"));
        var resolved = CompactionCatalogStorage.resolved(descriptor, scope.tenant(), plugins, secrets);
        var authority = owner.apply(descriptor)
                .orElseThrow(() -> new IllegalStateException("Original Lance compaction catalog owner is unavailable"));
        return new LanceRecordedCompactionDeployment.Catalog(scope.binding(), scope.tenant(),
                descriptor.sourceDeclaration(), authority, resolved, scope.profile());
    }
}
