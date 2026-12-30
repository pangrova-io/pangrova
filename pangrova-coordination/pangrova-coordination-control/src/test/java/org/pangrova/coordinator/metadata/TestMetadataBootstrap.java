package org.pangrova.coordinator.metadata;

import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.FederationHandleFactory;
import org.pangrova.metadata.api.resolution.MetadataService;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.testinfra.TestCatalogRegistry;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.persistence.table.api.provider.TableStores;

/** Local connector tests use the registry lifecycle and event stream owned by the bootstrap. */
public final class TestMetadataBootstrap {
    private TestMetadataBootstrap() {}

    public static MetadataBootstrap connector(TableStores stores, CatalogDeploymentRepository deployments,
            ConnectorHandleFactory connectors) {
        return connector(stores, deployments, connectors, null);
    }

    public static MetadataBootstrap connector(TableStores stores, CatalogDeploymentRepository deployments,
            ConnectorHandleFactory connectors, FederationHandleFactory federations) {
        var cache = new TieredMetadataCache();
        return MetadataBootstrap.open(deployments, cache, true, events ->
                new TestCatalogRegistry(stores, deployments, connectors, federations, events));
    }

    public static MetadataService metadataService(MetadataBootstrap bootstrap) {
        return bootstrap.catalogMetadata();
    }
}
