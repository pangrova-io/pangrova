package org.pangrova.metadata.catalog.registry;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/**
 * Tests for converging a single catalog on a cross-coordinator invalidation entry via
 * {@link CatalogRegistry#reconcileCatalog(String)}, which peer coordinators rely on
 * because the periodic full reconcile only runs on the elected leader.
 */
class CatalogRegistryReconcileCatalogTest {

    private CatalogRegistry registry;

    @AfterEach
    void tearDown() {
        if (registry != null) {
            registry.shutdown();
        }
    }

    @Test
    void peerAlterationIsConvergedWithoutLeadership() {
        InMemoryStore store = new InMemoryStore();
        CatalogDescriptor original = internalCatalog("altered");
        store.saveCatalogDescriptor(original);

        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();
        assertThat(registry.getCatalogDescriptor("altered").orElseThrow().identity())
                .isEqualTo(original.identity());

        CatalogDescriptor peerRevision = new CatalogDescriptor(
                original.name(), original.type(), original.provider(), original.state(),
                Map.of("warehouse", "s3://peer"), original.comment(), original.allowedTenants(),
                original.incarnationId(), original.revision() + 1);
        store.saveCatalogDescriptor(peerRevision);

        CatalogRegistry.DivergenceReport report = registry.reconcileCatalog("altered");

        assertThat(report.loaded()).containsExactly("altered");
        assertThat(report.removed()).isEmpty();
        assertThat(report.loadFailed()).isEmpty();
        assertThat(registry.getCatalogDescriptor("altered").orElseThrow().identity())
                .isEqualTo(peerRevision.identity());
    }

    @Test
    void peerDropIsConvergedWithoutLeadership() {
        InMemoryStore store = new InMemoryStore();
        CatalogDescriptor kept = internalCatalog("kept");
        CatalogDescriptor dropped = internalCatalog("dropped");
        store.saveCatalogDescriptor(kept);
        store.saveCatalogDescriptor(dropped);

        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();

        store.deleteCatalogDescriptor(dropped.identity());

        CatalogRegistry.DivergenceReport report = registry.reconcileCatalog("dropped");

        assertThat(report.removed()).containsExactly("dropped");
        assertThat(report.loaded()).isEmpty();
        assertThat(registry.listCatalogNames()).containsExactly("kept");
        assertThat(registry.getCatalogDescriptor("kept").orElseThrow().identity()).isEqualTo(kept.identity());
    }

    @Test
    void peerAdditionOfAnotherCatalogIsNotPulledInByAScopedReconcile() {
        InMemoryStore store = new InMemoryStore();
        store.saveCatalogDescriptor(internalCatalog("watched"));

        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();

        store.saveCatalogDescriptor(internalCatalog("peer_added"));

        CatalogRegistry.DivergenceReport report = registry.reconcileCatalog("watched");

        assertThat(report.isEmpty()).isTrue();
        assertThat(registry.listCatalogNames()).containsExactly("watched");
    }

    @Test
    void scopedReconcileReportsLoadFailureWithoutDroppingTheName() {
        InMemoryStore store = new InMemoryStore();
        store.saveCatalogDescriptor(internalCatalog("existing"));

        registry = new CatalogRegistry(memoryTableStores(), store, null, null, null);
        registry.initialize();

        store.saveCatalogDescriptor(connectorCatalog("will_fail"));

        CatalogRegistry.DivergenceReport report = registry.reconcileCatalog("will_fail");

        assertThat(report.loadFailed()).containsExactly("will_fail");
        assertThat(report.loaded()).isEmpty();
        assertThat(report.removed()).isEmpty();
        assertThat(registry.listCatalogNames()).containsExactly("existing");
    }

    @Test
    void blankNameIsRejected() {
        InMemoryStore store = new InMemoryStore();
        registry = new CatalogRegistry(memoryTableStores(), store);
        registry.initialize();

        assertThatThrownBy(() -> registry.reconcileCatalog(" "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Catalog name must not be blank");
        assertThatThrownBy(() -> registry.reconcileCatalog(null))
                .isInstanceOf(IllegalArgumentException.class);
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

        private final CopyOnWriteArrayList<CatalogDescriptor> catalogs = new CopyOnWriteArrayList<>();

        @Override public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
            catalogs.removeIf(existing -> existing.name().equals(descriptor.name()));
            catalogs.add(descriptor);
        }

        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            return catalogs.stream().filter(descriptor -> descriptor.name().equals(name)).findFirst();
        }

        @Override public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
                String name, String incarnationId, long revision) {
            return catalogs.stream()
                    .filter(descriptor -> descriptor.name().equals(name)
                            && descriptor.incarnationId().equals(incarnationId)
                            && descriptor.revision() == revision)
                    .findFirst();
        }

        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
            return catalogs.removeIf(descriptor -> descriptor.identity().equals(expected));
        }

        @Override public List<CatalogDescriptor> listAllCatalogDescriptors() {
            return List.copyOf(catalogs);
        }
    }
}
