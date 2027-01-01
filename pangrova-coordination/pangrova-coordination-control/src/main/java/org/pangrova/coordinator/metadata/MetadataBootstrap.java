package org.pangrova.coordinator.metadata;

import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.schema.SchemaEvolutionValidator;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.event.MetadataEventDispatcher;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Owns the verified deployment registry, its metadata cache and invalidation stream. */
public final class MetadataBootstrap {
    private static final Logger LOG = LoggerFactory.getLogger(MetadataBootstrap.class);
    private final CatalogRegistry catalogRegistry;
    private final CatalogMetadata catalogMetadata;
    private final TieredMetadataCache metadataCache;
    private final MetadataEventDispatcher eventDispatcher;

    private MetadataBootstrap(CatalogRegistry catalogRegistry, TieredMetadataCache cache,
            MetadataEventDispatcher events) {
        this.catalogRegistry = catalogRegistry;
        metadataCache = cache;
        eventDispatcher = events;
        catalogMetadata = new CatalogMetadata(catalogRegistry, cache, events, new SchemaEvolutionValidator());
    }

    /** The verified Meta roster supplies the only catalog declarations and invalidates this cache. */
    public static MetadataBootstrap verified(CatalogDeploymentRepository projection, ConnectorHandleFactory connectors,
            org.pangrova.table.api.maintenance.TableControlMaintenanceStore maintenance,
            java.util.Optional<CatalogRegistry> selected, TieredMetadataCache cache) {
        return open(projection, cache, selected.isEmpty(),
                events -> selected.orElseGet(() -> new CatalogRegistry(projection, connectors, events, maintenance)));
    }

    static MetadataBootstrap open(CatalogDeploymentRepository projection, TieredMetadataCache cache,
            boolean initialize, java.util.function.Function<MetadataEventDispatcher, CatalogRegistry> create) {
        var events = new MetadataEventDispatcher();
        try {
            events.addListener(cache);
            var registry = create.apply(events);
            registry.requireDeploymentOwner(projection);
            try {
                if (initialize) registry.initialize();
                return new MetadataBootstrap(registry, cache, events);
            } catch (RuntimeException | Error failure) {
                try {
                    registry.shutdown();
                } catch (RuntimeException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        } catch (RuntimeException | Error failure) {
            try (cache; events) {
                throw failure;
            }
        }
    }

    /** Subscribes to metadata lifecycle events such as observed external commits. */
    public void addMetadataListener(org.pangrova.metadata.api.event.MetadataEventListener listener) {
        eventDispatcher.addListener(listener);
    }

    /** Connector operations share the verified registry, cache and event dispatcher. */
    public CatalogMetadata catalogMetadata() {
        return catalogMetadata;
    }

    public CatalogRegistry catalogRegistry() {
        return catalogRegistry;
    }

    public TieredMetadataCache metadataCache() {
        return metadataCache;
    }

    /**
     * Shuts down the metadata subsystem: registry health monitor and event dispatcher.
     */
    public void shutdown() {
        try (var cache = metadataCache; var dispatcher = eventDispatcher) {
            catalogRegistry.shutdown();
        }
        LOG.info("event=metadata_subsystem_shutdown");
    }
}
