package org.pangrova.metadata.catalog.registry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;

class CatalogRegistryRetirementTest {

    @Test
    void acknowledgedAlterDoesNotFailWhenOldProviderRequiresShutdownRetry() {
        var store = new CatalogRegistryEventDispatchTest.InMemoryStore();
        var created = new ArrayList<RecordingConnector>();
        var registry = registry(store, created);
        var original = descriptor("alter_retry");
        try {
            registry.register(original);
            created.get(0).failNextClose = true;

            registry.alterProperties(original.name(), "owner", Map.of("region", "new"));

            var committed = store.getCatalogDescriptor(original.name()).orElseThrow();
            assertThat(committed.revision()).isEqualTo(2);
            assertThat(registry.getCatalog(original.name()).getDescriptor()).isEqualTo(committed);
            assertThat(created.get(0).closeAttempts).isEqualTo(1);
            assertThat(created.get(1).closeAttempts).isZero();

            assertThat(registry.reconcileFromStore().isEmpty()).isTrue();
            assertThat(registry.reconcileFromStore().isEmpty()).isTrue();
            assertThat(created.get(0).closeAttempts).isEqualTo(2);
            assertThat(created.get(1).closeAttempts).isZero();
        } finally {
            registry.shutdown();
        }
    }

    @Test
    void acknowledgedDropRetiresOnlyOldIncarnationEvenAfterNameReuse() {
        var store = new CatalogRegistryEventDispatchTest.InMemoryStore();
        var created = new ArrayList<RecordingConnector>();
        var registry = registry(store, created);
        var original = descriptor("recreated");
        try {
            registry.register(original);
            created.get(0).failNextClose = true;

            registry.unregister(original.name(), "owner");

            assertThat(store.getCatalogDescriptor(original.name())).isEmpty();
            assertThat(registry.listCatalogNames()).isEmpty();
            assertThat(created.get(0).closeAttempts).isEqualTo(1);
            var recreated = descriptor(original.name());
            assertThat(recreated.incarnationId()).isNotEqualTo(original.incarnationId());
            registry.register(recreated);
            assertThat(registry.reconcileFromStore().isEmpty()).isTrue();
            assertThat(created.get(0).closeAttempts).isEqualTo(2);
            assertThat(created.get(1).closeAttempts).isZero();
            assertThat(registry.getCatalog(recreated.name()).getDescriptor()).isEqualTo(recreated);
        } finally {
            registry.shutdown();
        }
    }

    @Test
    void lastBorrowerTransfersOwnershipBeforeProviderCloseCanFail() {
        var store = new CatalogRegistryEventDispatchTest.InMemoryStore();
        var created = new ArrayList<RecordingConnector>();
        var registry = registry(store, created);
        var original = descriptor("borrowed");
        try {
            registry.register(original);
            var first = registry.retainForQuery(original.name());
            var second = registry.retainForQuery(original.name());
            assertThat(first).isSameAs(second);
            created.get(0).failNextClose = true;
            registry.alterProperties(original.name(), "owner", Map.of("region", "new"));
            registry.releaseFromQuery(first);
            assertThat(created.get(0).closeAttempts).isZero();

            registry.releaseFromQuery(second);

            assertThat(created.get(0).closeAttempts).isEqualTo(1);
            assertThat(catchThrowable(() -> registry.releaseFromQuery(second)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("no query lease");
            assertThat(registry.reconcileFromStore().isEmpty()).isTrue();
            assertThat(created.get(0).closeAttempts).isEqualTo(2);
            assertThat(created.get(1).closeAttempts).isZero();
        } finally {
            registry.shutdown();
        }
    }

    @Test
    void peerReconciliationLoadsCurrentRevisionDespiteOldProviderCloseFailure() {
        var store = new CatalogRegistryEventDispatchTest.InMemoryStore();
        var created = new ArrayList<RecordingConnector>();
        var registry = registry(store, created);
        var original = descriptor("peer_changed");
        try {
            registry.register(original);
            created.get(0).failNextClose = true;
            var peer = new CatalogDescriptor(original.name(), original.type(), original.provider(),
                    original.state(), Map.of("region", "new"), original.comment(), original.allowedTenants(),
                    original.incarnationId(), 2);
            store.saveCatalogDescriptor(peer);

            var report = registry.reconcileFromStore();

            assertThat(report.loaded()).containsExactly(original.name());
            assertThat(report.loadFailed()).isEmpty();
            assertThat(registry.getCatalog(original.name()).getDescriptor()).isEqualTo(peer);
            assertThat(created.get(0).closeAttempts).isEqualTo(1);
            assertThat(registry.reconcileFromStore().isEmpty()).isTrue();
            assertThat(created.get(0).closeAttempts).isEqualTo(2);
            assertThat(created.get(1).closeAttempts).isZero();
        } finally {
            registry.shutdown();
        }
    }

    @Test
    void unknownAlterKeepsFailureAndRetriesAbandonedCandidateSeparatelyFromReconciledHandle() {
        var store = new CatalogRegistryEventDispatchTest.InMemoryStore() {
            @Override
            public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
                super.saveCatalogDescriptor(descriptor);
                if (descriptor.revision() == 2) throw new IllegalStateException("commit outcome unconfirmed");
            }
        };
        var created = new ArrayList<RecordingConnector>();
        var registry = new CatalogRegistry(memoryTableStores(), store, descriptor -> {
            var connector = new RecordingConnector();
            connector.failNextClose = created.size() == 1;
            created.add(connector);
            return new ConnectorCatalogHandle(descriptor, connector);
        }, null, null);
        var original = descriptor("unknown_alter");
        try {
            registry.register(original);

            Throwable failure = catchThrowable(() -> registry.alterProperties(
                    original.name(), "owner", Map.of("region", "new")));

            assertThat(failure).hasMessage("commit outcome unconfirmed");
            assertThat(failure.getSuppressed()).singleElement().satisfies(
                    cleanup -> assertThat(cleanup).hasMessage("provider close incomplete"));
            assertThat(registry.getCatalog(original.name()).getDescriptor()).isEqualTo(original);
            assertThat(created.get(1).closeAttempts).isEqualTo(1);

            assertThat(registry.reconcileFromStore().loaded()).containsExactly(original.name());
            assertThat(created).hasSize(3);
            assertThat(created.get(0).closeAttempts).isEqualTo(1);
            assertThat(created.get(1).closeAttempts).isEqualTo(2);
            assertThat(created.get(2).closeAttempts).isZero();
            assertThat(registry.getCatalog(original.name()).getDescriptor().revision()).isEqualTo(2);
        } finally {
            registry.shutdown();
        }
    }

    @Test
    void shutdownRetainsBorrowedHandleUntilItsLastLeaseHasExited() {
        var store = new CatalogRegistryEventDispatchTest.InMemoryStore();
        var created = new ArrayList<RecordingConnector>();
        var registry = registry(store, created);
        var original = descriptor("shutdown_borrowed");
        registry.register(original);
        var handle = registry.retainForQuery(original.name());
        try {
            assertThat(catchThrowable(registry::shutdown))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("borrowed or closing");
            assertThat(created.get(0).closeAttempts).isZero();
            registry.releaseFromQuery(handle);
            assertThat(created.get(0).closeAttempts).isEqualTo(1);
        } finally {
            registry.shutdown();
        }
    }

    @Test
    void inFlightRetirementCannotBeClaimedByAnotherPass() throws Exception {
        var queue = new CatalogRetirementQueue();
        var attempts = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var proceed = new CountDownLatch(1);
        var connector = new CatalogRegistryConstructorInjectionTest.NoOpConnector() {
            @Override
            public void shutdown() {
                attempts.incrementAndGet();
                entered.countDown();
                try {
                    if (!proceed.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("close wait timed out");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("close wait interrupted", failure);
                }
            }
        };
        var handle = new ConnectorCatalogHandle(descriptor("closing"), connector);
        queue.enqueue(handle);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var close = executor.submit(() -> queue.tryClose(handle));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            queue.retryPending();
            assertThat(queue.tryClose(handle)).isNull();
            assertThat(attempts.get()).isEqualTo(1);
            assertThat(queue.size()).isEqualTo(1);
            proceed.countDown();
            assertThat(close.get(5, TimeUnit.SECONDS)).isNull();
            assertThat(queue.size()).isZero();
            assertThat(attempts.get()).isEqualTo(1);
        } finally {
            proceed.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void retirementPassIsBoundedAndDoesNotStarveLaterHandles() {
        var queue = new CatalogRetirementQueue();
        List<RecordingConnector> connectors = new ArrayList<>();
        for (int index = 0; index < 40; index++) {
            var connector = new RecordingConnector();
            connector.failNextClose = true;
            connectors.add(connector);
            queue.enqueue(new ConnectorCatalogHandle(descriptor("queued_" + index), connector));
        }

        queue.retryPending();

        assertThat(connectors).filteredOn(connector -> connector.closeAttempts == 1).hasSize(32);
        assertThat(connectors.subList(32, 40)).allMatch(connector -> connector.closeAttempts == 0);
        queue.retryPending();
        assertThat(connectors).allMatch(connector -> connector.closeAttempts >= 1);
        queue.closePending();
        assertThat(queue.size()).isZero();
        assertThat(connectors).allMatch(connector -> connector.closeAttempts == 2);
    }

    private static CatalogRegistry registry(CatalogRegistryEventDispatchTest.InMemoryStore store,
            List<RecordingConnector> created) {
        return new CatalogRegistry(memoryTableStores(), store, descriptor -> {
            var connector = new RecordingConnector();
            created.add(connector);
            return new ConnectorCatalogHandle(descriptor, connector);
        }, null, null);
    }

    private static CatalogDescriptor descriptor(String name) {
        return new CatalogDescriptor(name, CatalogType.CONNECTOR, "test", CatalogState.ACTIVE,
                Map.of(), "", Set.of("owner"));
    }

    private static final class RecordingConnector extends CatalogRegistryConstructorInjectionTest.NoOpConnector {
        private int closeAttempts;
        private boolean failNextClose;

        @Override
        public void shutdown() {
            closeAttempts++;
            if (failNextClose) {
                failNextClose = false;
                throw new IllegalStateException("provider close incomplete");
            }
        }
    }
}
