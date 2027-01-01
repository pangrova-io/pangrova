package org.pangrova.metadata.outbox;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.metadata.testinfra.CatalogRevisions;
import org.pangrova.metadata.api.catalog.FederatedCatalog;
import org.pangrova.metadata.api.catalog.MetadataChangeBatch;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.cache.memory.MemoryCacheStoreFactory;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.catalog.registry.CatalogHealthMonitor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.federation.FederationCatalogHandle;
import org.pangrova.metadata.event.MetadataEventDispatcher;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.object.TableMetadata;
import org.pangrova.metadata.schema.SchemaEvolutionValidator;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** The installed registry, cache and event dispatcher must share the original collaborators. */
class MetadataBorrowedOwnershipIntegrationTest {
    private final CatalogRevisions deployments = new CatalogRevisions();
    private final SchemaInventory source = new SchemaInventory();
    private TieredMetadataCache cache;
    private MetadataEventDispatcher dispatcher;
    private CatalogRegistry registry;
    private CatalogMetadata service;

    private static final class SchemaInventory implements FederatedCatalog {
        private volatile boolean closed;

        @Override public List<String> listSchemas() {
            if (closed) throw new IllegalStateException("Retired catalog");
            return List.of("sch");
        }
        @Override public List<String> listTables(String schema) { return List.of(); }
        @Override public TableMetadata getTable(String schema, String table) { throw new AssertionError(); }
        @Override public TableStatistics getTableStatistics(String schema, String table) { throw new AssertionError(); }
        @Override public MetadataChangeBatch readChangesSince(Instant since) { throw new AssertionError(); }
        @Override public void close() { closed = true; }
    }

    @BeforeEach
    void setUp() {
        deployments.saveCatalogDescriptor(descriptor("cat", CatalogType.FEDERATION));
        cache = new TieredMetadataCache();
        dispatcher = new MetadataEventDispatcher();
        dispatcher.addListener(cache);
        registry = new CatalogRegistry(memoryTableStores(), deployments, null,
                descriptor -> new FederationCatalogHandle(descriptor, source), dispatcher);
        registry.initialize();
        service = new CatalogMetadata(registry, cache, dispatcher, new SchemaEvolutionValidator());
    }

    @AfterEach
    void tearDown() {
        registry.shutdown();
        dispatcher.shutdown();
        cache.close();
    }

    @Test
    void registryShutdownReleasesHandlesButLeavesTheDeploymentOwnerAvailable() {
        registry.shutdown();
        assertThat(source.closed).isTrue();
        var other = descriptor("second", CatalogType.INTERNAL);
        deployments.saveCatalogDescriptor(other);
        assertThat(deployments.getCatalogDescriptor("second")).contains(other);
    }

    @Test
    void registryAndDefaultServiceReadTheSameDirectoryAndCache() {
        var session = session();
        assertThat(service.listSchemas(session, "cat")).containsExactly("sch");
        var peer = descriptor("peer", CatalogType.INTERNAL);
        deployments.saveCatalogDescriptor(peer);
        assertThat(service.getCatalogDescriptor("peer")).contains(peer);
        assertThat(service.getCatalogDescriptor("missing")).isEmpty();
        registry.reconcileFromStore();

        assertThat(service.listCatalogs(session)).contains("cat", "peer");
        assertThat(service.getCatalogDescriptor("peer")).contains(peer);
        var metadata = table("cat", "cached", "original");
        cache.putTable("cat", "sch", "cached", metadata);
        service.invalidateTableCaches(new QualifiedTableRef("cat", "sch", "cached"));
        assertThat(cache.getTable("cat", "sch", "cached")).isEmpty();
        service.createCatalog(session, descriptor("created", CatalogType.INTERNAL));
        assertThat(deployments.getCatalogDescriptor("created")).isPresent();
    }

    @Test
    void registryDispatchesToTheOriginalLiveCacheNotADetachedBus() {
        var peer = descriptor("peer", CatalogType.INTERNAL);
        registry.register(peer);
        var metadata = table("peer", "cached", "original");
        cache.putTable("peer", "sch", "cached", metadata);

        registry.unregister("peer");

        assertThat(deployments.getCatalogDescriptor("peer")).isEmpty();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(cache.getTable("peer", "sch", "cached")).isEmpty());
    }

    @Test
    void tieredCacheUsesTheSameActualL2Adapter() {
        var l2 = new MemoryCacheStoreFactory().open(java.util.Map.of());
        var writer = new TieredMetadataCache(100, 60, 10, l2);
        var reader = new TieredMetadataCache(100, 60, 10, l2);
        var metadata = table("cat", "shared", "actual");

        writer.putTable("cat", "sch", "shared", metadata);

        assertThat(reader.getTable("cat", "sch", "shared")).contains(metadata);
        writer.invalidateTable("cat", "sch", "shared");
        var freshReader = new TieredMetadataCache(100, 60, 10, l2);
        assertThat(freshReader.getTable("cat", "sch", "shared")).isEmpty();
    }

    @Test
    void healthMonitorBorrowsTheLiveMapRatherThanACatalogSnapshot() {
        var live = new ConcurrentHashMap<String, CatalogHandle>();
        var monitor = new CatalogHealthMonitor(live);
        var handle = new FederationCatalogHandle(descriptor("cat", CatalogType.FEDERATION), source);
        handle.setState(CatalogState.DEGRADED);
        // Added after monitor construction: a defensive map copy would never see this real handle.
        live.put("cat", handle);
        try {
            monitor.start();
            await().atMost(Duration.ofSeconds(45)).untilAsserted(() ->
                    assertThat(handle.getState()).isEqualTo(CatalogState.ACTIVE));
        } finally {
            monitor.stop();
        }
        // This proves borrowed map identity only, not healthy production connectors or stop/join semantics.
    }

    private static MetadataSessionContext session() {
        return new MetadataSessionContext("reader", "cat", "sch", "UTC", "en", Map.of(),
                "tenant", "", "component-query");
    }

    private static CatalogDescriptor descriptor(String name, CatalogType type) {
        return new CatalogDescriptor(name, type, type == CatalogType.INTERNAL ? "internal" : "sourceDeployments",
                CatalogState.ACTIVE, Map.of(), "", Set.of());
    }

    private static TableMetadata table(String catalog, String name, String marker) {
        return new TableMetadata(catalog, "sch", name, List.of(), Map.of(), List.of(), Map.of("marker", marker),
                Instant.EPOCH, Instant.EPOCH);
    }
}
