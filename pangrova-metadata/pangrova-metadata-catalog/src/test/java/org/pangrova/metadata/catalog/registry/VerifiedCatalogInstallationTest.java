package org.pangrova.metadata.catalog.registry;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VerifiedCatalogInstallationTest {
    @Test
    void delayedObservationCannotOverwriteCurrentRevisionOrInvalidateOtherCatalogs() {
        var current = new CatalogDescriptor("one", CatalogType.INTERNAL, "internal", CatalogState.ACTIVE,
                Map.of(), "", Set.of(), "original", 2);
        var stale = new CatalogDescriptor("one", CatalogType.INTERNAL, "internal", CatalogState.ACTIVE,
                Map.of(), "", Set.of(), "original", 1);
        var peer = catalog("two");
        try (var cache = new TieredMetadataCache();
                var installation = VerifiedCatalogInstallation.open(descriptor -> {
                    throw new AssertionError("Unexpected provider");
                }, null)) {
            installation.reconcileVerifiedRoster(List.of(current, peer), 2, cache);
            var now = java.time.Instant.EPOCH;
            for (var name : List.of("one", "two")) {
                cache.putTable(name, "db", "t", new org.pangrova.metadata.api.object.TableMetadata(
                        name, "db", "t", List.of(), Map.of(), List.of(), Map.of(), now, now));
            }
            assertThatThrownBy(() -> installation.reconcileVerifiedChanges(List.of(peer, stale), 2, cache))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("Stale revision");
            assertThatThrownBy(() -> installation.reconcileVerifiedRoster(List.of(stale), 2, cache))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("Stale revision");
            assertThat(cache.getTable("one", "db", "t")).isPresent();
            assertThat(cache.getTable("two", "db", "t")).isPresent();
            var recreated = new CatalogDescriptor("one", CatalogType.INTERNAL, "internal", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(), "replacement", 1);
            installation.reconcileVerifiedChanges(List.of(recreated), 2, cache);
            assertThat(cache.getTable("one", "db", "t")).isEmpty();
            assertThat(cache.getTable("two", "db", "t")).isPresent();
            assertThat(installation.reconcileVerifiedRoster(List.of(recreated), 2, cache).removed())
                    .containsExactly("two");
            assertThat(cache.getTable("two", "db", "t")).isEmpty();
        }
    }

    @Test
    void selectedBaselineDeltaAndRemovalUseOriginalHandlesWithoutARepository() {
        var first = catalog("one");
        var second = catalog("two");
        try (var cache = new TieredMetadataCache();
                var installation = VerifiedCatalogInstallation.open(descriptor -> {
                    throw new AssertionError("An internal catalog must not start a connector");
                }, null)) {
            assertThat(installation.reconcileVerifiedRoster(List.of(first), 2, cache).loaded())
                    .containsExactly("one");
            assertThat(installation.reconcileVerifiedChanges(List.of(second), 2, cache).loaded())
                    .containsExactly("two");
            assertThat(installation.reconcileVerifiedChanges(List.of(first, second), 2, cache).isEmpty()).isTrue();
            assertThat(installation.reconcileVerifiedRoster(List.of(second), 2, cache).removed())
                    .containsExactly("one");
        }
    }

    @Test
    void failureAndCloseCannotReopenAConditionalInstallation() {
        try (var cache = new TieredMetadataCache()) {
            var installation = VerifiedCatalogInstallation.open(descriptor -> {
                throw new IllegalStateException("local connector unavailable");
            }, null);
            try {
                var failed = new CatalogDescriptor("lost", CatalogType.CONNECTOR, "missing",
                        CatalogState.ACTIVE, Map.of(), "", Set.of());
                assertThatThrownBy(() -> installation.reconcileVerifiedRoster(List.of(failed), 1, cache))
                        .isInstanceOf(IllegalStateException.class);
            } finally {
                installation.close();
            }
            assertThatThrownBy(() -> installation.reconcileVerifiedChanges(List.of(), 1, cache))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("closed");
        }
    }

    @Test
    void replacementDrainsTheExactConnectorAlreadyBegunByTheQueryStateOwner() {
        var stopped = new AtomicInteger();
        var issuerClosed = new AtomicBoolean();
        var issued = new ConnectorQueryAuthority() {
            public String queryId() { return "selected-catalog-test"; }
            public boolean isClosed() { return issuerClosed.get(); }
            public void requireDrained() {
                if (!issuerClosed.get()) throw new IllegalStateException("owner not drained");
            }
            public ConnectorQueryOperation enterOperation() {
                if (isClosed()) throw new IllegalStateException("owner closed");
                return () -> { };
            }
        };
        var owner = new QueryStateMachine(false).bindConnectorAuthority(issued);
        var current = new CatalogDescriptor("images", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of("org"));
        var replacement = new CatalogDescriptor("images", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of("org"));
        var installation = VerifiedCatalogInstallation.open(descriptor -> new ConnectorCatalogHandle(descriptor,
                new CatalogRegistryConstructorInjectionTest.NoOpConnector() {
                    @Override public void shutdown() { stopped.incrementAndGet(); }
                }), null);
        var session = new ConnectorSession() {
            public String getUser() { return "analyst"; }
            public Optional<String> getCatalog() { return Optional.of("images"); }
            public Optional<String> getSchema() { return Optional.of("db"); }
            public Map<String, String> getProperties() { return Map.of("tenant_id", "org"); }
            public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(owner); }
        };
        try (var cache = new TieredMetadataCache()) {
            try {
                installation.reconcileVerifiedRoster(List.of(current), 1, cache);
                var selected = installation.borrowVerifiedMetadata(current, session);
                assertThat(installation.borrowVerifiedMetadata(current, session)).isSameAs(selected);
                installation.reconcileVerifiedChanges(List.of(replacement), 1, cache);
                assertThat(stopped.get()).isZero();
                assertThatThrownBy(() -> installation.borrowVerifiedMetadata(current, session))
                        .isInstanceOf(SecurityException.class);
                assertThatThrownBy(() -> installation.borrowVerifiedMetadata(replacement, session))
                        .isInstanceOf(SecurityException.class);
                assertThatThrownBy(installation::close).isInstanceOf(IllegalStateException.class);
                assertThat(stopped.get()).isOne();
            } finally {
                issuerClosed.set(true);
                owner.cleanupMetadata().requireSuccess();
                installation.close();
            }
            assertThat(stopped.get()).isEqualTo(2);
        }
    }

    @Test
    void cumulativeDeltaCountsPrivateAndNonServingBeforeAnyInvalidationOrProviderOpen() {
        var invalidated = new AtomicInteger();
        var privateChecks = new AtomicInteger();
        var factories = new org.pangrova.metadata.api.catalog.ConnectorHandleFactory() {
            public org.pangrova.metadata.api.catalog.CatalogHandle create(CatalogDescriptor descriptor) {
                throw new AssertionError("An over-budget publication must not open a connector");
            }
            public void verifyPrivateMetadata(CatalogDescriptor descriptor) { privateChecks.incrementAndGet(); }
        };
        var counted = new org.pangrova.metadata.api.cache.MetadataCache() {
            public void invalidateCatalog(String name) { invalidated.incrementAndGet(); }
            public void invalidateTable(String c, String s, String t) { throw new AssertionError(); }
            public void putTable(String c, String s, String t, org.pangrova.metadata.api.object.TableMetadata m) {
                throw new AssertionError();
            }
            public Optional<org.pangrova.metadata.api.object.TableMetadata> getTable(String c, String s, String t) {
                throw new AssertionError();
            }
            public org.pangrova.metadata.api.cache.CacheStats getStats() { throw new AssertionError(); }
        };
        var paused = new CatalogDescriptor("paused", CatalogType.INTERNAL, "internal", CatalogState.SUSPENDED,
                Map.of(), "", Set.of());
        var hidden = new CatalogDescriptor("retained", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of(), "", Set.of(), "private-one", 1,
                org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA);
        var additional = new CatalogDescriptor("new", CatalogType.CONNECTOR, "any", CatalogState.ACTIVE,
                Map.of(), "", Set.of());
        try (var install = VerifiedCatalogInstallation.open(factories, null)) {
            install.reconcileVerifiedRoster(List.of(paused), 2, counted);
            install.reconcileVerifiedChanges(List.of(hidden), 2, counted);
            int before = invalidated.get();
            assertThatThrownBy(() -> install.reconcileVerifiedChanges(List.of(additional), 2, counted))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Cumulative");
            assertThat(invalidated.get()).isEqualTo(before);
            assertThat(privateChecks.get()).isOne();
            var replacement = new CatalogDescriptor("retained", CatalogType.CONNECTOR, "paimon",
                    CatalogState.ACTIVE, Map.of(), "", Set.of(), "private-two", 1,
                    org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA);
            install.reconcileVerifiedChanges(List.of(replacement), 2, counted);
            assertThat(privateChecks.get()).isEqualTo(2);
            assertThat(install.reconcileVerifiedRoster(List.of(catalog("only")), 1, counted).removed())
                    .containsExactlyInAnyOrder("paused", "retained");
        }
    }

    private static CatalogDescriptor catalog(String name) {
        return new CatalogDescriptor(name, CatalogType.INTERNAL, "internal",
                CatalogState.ACTIVE, Map.of(), "", Set.of());
    }
}
