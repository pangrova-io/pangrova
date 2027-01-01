package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** A retained deployment or a tenant string alone cannot select serving Lance names. */
record MetaLanceServingNames(CatalogDescriptor descriptor, MetaCatalogDeploymentProjection projection,
        Optional<CoordinatorMetaCatalogAuthority> authority, Function<String, QueryStateMachine> states) {
    record Cut(Access access, CatalogSnapshot catalog, QueryStateMachine state) {
        String tenant() { return access.tenant(); }
        String principal() { return access.principal(); }
        MetaServingNames visible() { return new MetaServingNames(access, catalog); }
    }

    <T> T authorized(ConnectorSession session, Function<Cut, T> action) {
        if (session == null || !session.getCatalog().equals(Optional.of(descriptor.name()))) throw denied();
        var tenant = session.getProperties().get("tenant_id");
        var principal = session.getUser();
        var query = session.getQueryAuthority().orElseThrow(MetaLanceServingNames::denied);
        if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()
                || query.isClosed() || query.queryId() == null || query.queryId().isBlank()
                || !query.queryId().equals(session.getProperties().get("queryId"))) throw denied();
        try (var operation = query.enterOperation()) {
            var state = MetaServingNames.requireOwner(states, query, tenant, principal);
            var access = authority.orElseThrow(MetaLanceServingNames::denied).read(tenant, principal);
            if (!tenant.equals(access.tenant()) || !principal.equals(access.principal())) throw denied();
            var catalog = access.catalog(descriptor.name()).filter(value -> value.matches(descriptor))
                    .orElseThrow(MetaLanceServingNames::denied);
            requireCurrent(access, catalog);
            var result = action.apply(new Cut(access, catalog, state));
            requireCurrent(access, catalog);
            if (MetaServingNames.requireOwner(states, query, tenant, principal) != state) throw denied();
            return result;
        }
    }

    private void requireCurrent(Access access, CatalogSnapshot catalog) {
        var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(), descriptor.revision());
        if (!descriptor.equals(projection.requireLancePublication(deployment, access.tenant()))) throw denied();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        access.requireLive();
    }

    private static SecurityException denied() {
        return new SecurityException("Lance metadata requires the admitted query and current catalog");
    }
}
