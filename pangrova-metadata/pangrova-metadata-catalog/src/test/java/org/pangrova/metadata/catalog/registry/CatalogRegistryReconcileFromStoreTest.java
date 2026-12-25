package org.pangrova.metadata.catalog.registry;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.object.TableMetadata;
import org.pangrova.metadata.cache.TieredMetadataCache;
import java.time.Instant;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;

/**
 * Tests for G-META-02 / Task 38: peer divergence detection and repair during
 * leader election via {@link CatalogRegistry#reconcileFromStore()}.
 */
class CatalogRegistryReconcileFromStoreTest {

    private CatalogRegistry registry;

    @AfterEach
    void tearDown() {
        if (registry != null) {
            registry.shutdown();
        }
    }

    @Test
    void reconcileLoadsMissingCatalogsFromStore() {
        InMemoryStore store = new InMemoryStore();
        store.saveCatalogDescriptor(internalCatalog("existing"));

        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();
        assertThat(registry.listCatalogNames()).containsExactly("existing");

        // Simulate a peer adding a catalog while this node was standby
        store.saveCatalogDescriptor(internalCatalog("peer_added"));

        CatalogRegistry.DivergenceReport report = registry.reconcileFromStore();

        assertThat(report.loaded()).containsExactly("peer_added");
        assertThat(report.removed()).isEmpty();
        assertThat(report.loadFailed()).isEmpty();
        assertThat(report.isEmpty()).isFalse();
        assertThat(registry.listCatalogNames())
                .containsExactlyInAnyOrder("existing", "peer_added");
    }

    @Test
    void reconcileRemovesOrphanedCatalogsNotInStore() {
        InMemoryStore store = new InMemoryStore();
        store.saveCatalogDescriptor(internalCatalog("keep"));
        store.saveCatalogDescriptor(internalCatalog("will_drop"));

        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();
        assertThat(registry.listCatalogNames())
                .containsExactlyInAnyOrder("keep", "will_drop");

        // Simulate a peer dropping "will_drop" from the shared store
        store.deleteCatalogDescriptor(store.getCatalogDescriptor("will_drop").orElseThrow().identity());

        CatalogRegistry.DivergenceReport report = registry.reconcileFromStore();

        assertThat(report.loaded()).isEmpty();
        assertThat(report.removed()).containsExactly("will_drop");
        assertThat(report.loadFailed()).isEmpty();
        assertThat(registry.listCatalogNames()).containsExactly("keep");
    }

    @Test
    void reconcileHandlesBothMissingAndOrphanedSimultaneously() {
        InMemoryStore store = new InMemoryStore();
        store.saveCatalogDescriptor(internalCatalog("shared"));
        store.saveCatalogDescriptor(internalCatalog("local_only"));

        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();

        // Peer dropped "local_only" and added "remote_new"
        store.deleteCatalogDescriptor(store.getCatalogDescriptor("local_only").orElseThrow().identity());
        store.saveCatalogDescriptor(internalCatalog("remote_new"));

        CatalogRegistry.DivergenceReport report = registry.reconcileFromStore();

        assertThat(report.loaded()).containsExactly("remote_new");
        assertThat(report.removed()).containsExactly("local_only");
        assertThat(registry.listCatalogNames())
                .containsExactlyInAnyOrder("shared", "remote_new");
    }

    @Test
    void reconcileReportsNoDivergenceWhenAligned() {
        InMemoryStore store = new InMemoryStore();
        store.saveCatalogDescriptor(internalCatalog("alpha"));
        store.saveCatalogDescriptor(internalCatalog("beta"));

        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();

        CatalogRegistry.DivergenceReport report = registry.reconcileFromStore();

        assertThat(report.isEmpty()).isTrue();
        assertThat(report.loaded()).isEmpty();
        assertThat(report.removed()).isEmpty();
        assertThat(report.loadFailed()).isEmpty();
    }

    @Test
    void reconcileIsolatesLoadFailuresWithoutAffectingOtherCatalogs() {
        InMemoryStore store = new InMemoryStore();
        store.saveCatalogDescriptor(internalCatalog("existing"));

        registry = new CatalogRegistry(memoryTableStores(), store, null, null, null);
        registry.initialize();

        // Add a CONNECTOR catalog (no factory, will fail) and an INTERNAL one
        store.saveCatalogDescriptor(connectorCatalog("will_fail"));
        store.saveCatalogDescriptor(internalCatalog("will_succeed"));

        CatalogRegistry.DivergenceReport report = registry.reconcileFromStore();

        assertThat(report.loaded()).contains("will_succeed");
        assertThat(report.loadFailed()).contains("will_fail");
        assertThat(registry.listCatalogNames())
                .containsExactlyInAnyOrder("existing", "will_succeed");
    }

    @Test
    void reconcileOnEmptyRegistryLoadsAllFromStore() {
        InMemoryStore store = new InMemoryStore();

        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();
        assertThat(registry.listCatalogNames()).isEmpty();

        store.saveCatalogDescriptor(internalCatalog("first"));
        store.saveCatalogDescriptor(internalCatalog("second"));

        CatalogRegistry.DivergenceReport report = registry.reconcileFromStore();

        assertThat(report.loaded()).containsExactlyInAnyOrder("first", "second");
        assertThat(report.removed()).isEmpty();
        assertThat(registry.listCatalogNames())
                .containsExactlyInAnyOrder("first", "second");
    }

    @Test
    void fixedVerifiedRosterDoesNotRequeryLiveAuthorityAndInvalidatesOldAndNewCache() {
        var store = new InMemoryStore();
        var keep = internalCatalog("keep");
        var removed = internalCatalog("removed");
        var added = internalCatalog("added");
        store.saveCatalogDescriptor(keep);
        store.saveCatalogDescriptor(removed);
        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();
        // Actual current live store is independently changed after the
        // selected fixed cut; no convenience read may substitute it.
        store.saveCatalogDescriptor(internalCatalog("notInSelectedCut"));
        store.prohibitReads = true;
        try (var cache = new TieredMetadataCache()) {
            for (String name : List.of("keep", "removed", "added")) {
                cache.putTable(name, "s", "t", table(name));
                assertThat(cache.getTable(name, "s", "t")).isPresent();
            }
            var report = registry.reconcileVerifiedRoster(List.of(keep, added), 2, cache);
            assertThat(report.loaded()).containsExactly("added");
            assertThat(report.removed()).containsExactly("removed");
            assertThat(report.loadFailed()).isEmpty();
            assertThat(registry.listCatalogNames()).containsExactlyInAnyOrder("keep", "added");
            for (String name : List.of("keep", "removed", "added")) {
                assertThat(cache.getTable(name, "s", "t")).isEmpty();
            }
        }
    }

    @Test
    void fixedRosterDuplicateOrConflictingImmutableDescriptorFailsBeforeCacheChange() {
        var store = new InMemoryStore();
        var keep = internalCatalog("keep");
        store.saveCatalogDescriptor(keep);
        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();
        store.prohibitReads = true;
        try (var cache = new TieredMetadataCache()) {
            cache.putTable("keep", "s", "t", table("keep"));
            assertThatThrownBy(() -> registry.reconcileVerifiedRoster(List.of(keep, keep), 2, cache))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> registry.reconcileVerifiedRoster(List.of(keep), 0, cache))
                    .isInstanceOf(IllegalArgumentException.class);
            var conflicting = new CatalogDescriptor(keep.name(), keep.type(), keep.provider(), keep.state(),
                    keep.properties(), "changed same immutable revision", keep.allowedTenants(),
                    keep.incarnationId(), keep.revision(), keep.deploymentUse(), keep.storageContract());
            assertThatThrownBy(() -> registry.reconcileVerifiedRoster(List.of(conflicting), 1, cache))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("immutable catalog");
            assertThat(cache.getTable("keep", "s", "t")).isPresent();
            assertThat(registry.listCatalogNames()).containsExactly("keep");
        }
    }

    @Test
    void fixedRosterCannotSucceedWhenAnOriginalProviderHandleCannotLoad() {
        var store = new InMemoryStore();
        var keep = internalCatalog("keep");
        store.saveCatalogDescriptor(keep);
        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();
        store.prohibitReads = true;
        try (var cache = new TieredMetadataCache()) {
            assertThatThrownBy(() -> registry.reconcileVerifiedRoster(
                    List.of(keep, connectorCatalog("missingProvider")), 2, cache))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("every exact catalog");
            assertThat(registry.listCatalogNames()).containsExactly("keep");
        }
    }

    @Test
    void fixedAffectedCurrentCellsDoNotRequeryOrRemoveUnlistedCatalogs() {
        var store = new InMemoryStore();
        var keep = internalCatalog("keep");
        var previous = internalCatalog("changed");
        var added = internalCatalog("added");
        store.saveCatalogDescriptor(keep);
        store.saveCatalogDescriptor(previous);
        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();
        var changed = new CatalogDescriptor(previous.name(), previous.type(), previous.provider(),
                previous.state(), previous.properties(), "new revision", previous.allowedTenants(),
                previous.incarnationId(), previous.revision() + 1, previous.deploymentUse(), previous.storageContract());
        store.saveCatalogDescriptor(internalCatalog("unselected"));
        store.prohibitReads = true;
        try (var cache = new TieredMetadataCache()) {
            for (String name : List.of("keep", "changed", "added")) {
                cache.putTable(name, "s", "t", table(name));
            }
            // One unchanged serving name plus the replacement and the addition.
            var report = registry.reconcileVerifiedChanges(List.of(changed, added), 3, cache);
            assertThat(report.loaded()).containsExactlyInAnyOrder("changed", "added");
            assertThat(report.removed()).isEmpty();
            assertThat(report.loadFailed()).isEmpty();
            assertThat(registry.listCatalogNames()).containsExactlyInAnyOrder("keep", "changed", "added");
            assertThat(cache.getTable("keep", "s", "t")).isPresent();
            assertThat(cache.getTable("changed", "s", "t")).isEmpty();
            assertThat(cache.getTable("added", "s", "t")).isEmpty();
            assertThat(registry.reconcileVerifiedChanges(List.of(), 3, cache).isEmpty()).isTrue();
            assertThat(registry.listCatalogNames()).containsExactlyInAnyOrder("keep", "changed", "added");
        }
    }

    private static TableMetadata table(String name) {
        return new TableMetadata(name, "s", "t", List.of(), Map.of(), List.of(), Map.of(),
                Instant.EPOCH, Instant.EPOCH);
    }

    // ── Helpers ──

    private static CatalogDescriptor internalCatalog(String name) {
        return new CatalogDescriptor(
                name, CatalogType.INTERNAL, "internal",
                CatalogState.ACTIVE, Map.of(), "", Set.of());
    }

    private static CatalogDescriptor connectorCatalog(String name) {
        return new CatalogDescriptor(
                name, CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of());
    }

    // ── In-memory store ──

    static final class InMemoryStore implements CatalogDeploymentRepository {
        @Override
        public java.util.Optional<org.pangrova.metadata.api.catalog.CatalogDescriptor>
                findCatalogDescriptorRevision(String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        private final CopyOnWriteArrayList<CatalogDescriptor> catalogs = new CopyOnWriteArrayList<>();
        private boolean prohibitReads;

        private void requireReadAllowed() {
            if (prohibitReads) throw new AssertionError("Fixed selected roster must not requery live catalog store");
        }

        @Override public void saveCatalogDescriptor(CatalogDescriptor d) {
            catalogs.removeIf(x -> x.name().equals(d.name()));
            catalogs.add(d);
        }
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String n) {
            requireReadAllowed();
            return catalogs.stream().filter(d -> d.name().equals(n)).findFirst();
        }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) { return catalogs.removeIf(d -> d.identity().equals(expected)); }
        @Override public List<CatalogDescriptor> listAllCatalogDescriptors() {
            requireReadAllowed();
            return List.copyOf(catalogs);
        }

    }
}
