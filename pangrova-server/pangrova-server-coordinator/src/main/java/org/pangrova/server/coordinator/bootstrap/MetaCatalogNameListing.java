package org.pangrova.server.coordinator.bootstrap;

import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.types.value.TypedRow;

/** Ordinary selected Meta schema and table names, independent of result serialization. */
record MetaCatalogNameListing(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection) {

    List<String> schemas(UserIdentity user, String tenant, String catalog) {
        return names(user, tenant, catalog, Optional.empty(), ShowDescribeExecutor::schemaNames);
    }

    List<String> tables(UserIdentity user, String tenant, String catalog, String schema) {
        return names(user, tenant, catalog, Optional.of(schema), ShowDescribeExecutor::tableNames);
    }

    List<TypedRow> schemaRows(UserIdentity user, String tenant, String catalog) {
        return names(user, tenant, catalog, Optional.empty(), ShowDescribeExecutor::schemaRows);
    }

    List<TypedRow> tableRows(UserIdentity user, String tenant, String catalog, String schema) {
        return names(user, tenant, catalog, Optional.of(schema), ShowDescribeExecutor::tableRows);
    }

    /** Materialize the local result with the original visibility predicate before the original terminal checks. */
    private <T> List<T> names(UserIdentity user, String tenant, String name, Optional<String> schema,
            BiFunction<List<String>, Predicate<String>, List<T>> resultProjection) {
        var access = catalogs.listingAccess(user, tenant, name, schema);
        var catalog = access.catalog(name).orElseThrow(() -> new CatalogBackendException("Catalog unavailable"));
        projection.requireCurrent(tenant, List.of(catalog));
        projection.getCatalogDescriptor(name).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::supportsNameListing)
                .orElseThrow(() -> new CatalogBackendException("Expected a managed Meta catalog"));
        var names = access.visibleNames(catalog, schema);
        Predicate<String> visible = schema.isPresent()
                ? table -> access.canSelectTable(name, schema.get(), table)
                : value -> access.canAccessSchema(name, value);
        var result = resultProjection.apply(names, visible);
        projection.requireCurrent(tenant, List.of(catalog));
        access.requireLive();
        return result;
    }
}
