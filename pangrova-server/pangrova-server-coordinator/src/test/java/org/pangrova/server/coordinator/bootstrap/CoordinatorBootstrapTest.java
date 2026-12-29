package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;

import static org.pangrova.server.coordinator.testinfra.SecuredCoordinatorFixtures.withAuthority;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for CoordinatorBootstrap lifecycle.
 * Uses real components — no mocks.
 */
class CoordinatorBootstrapTest {

    @Test
    void productionBootstrapWiresMigratedDynamicTablePublicationAuthority() {
        CoordinatorBootstrap bootstrap = new CoordinatorBootstrap(withAuthority(
                CoordinatorBootstrapConfig.withDefaults("coord-dynamic-publication", 0)));
        var previousThreads = Thread.getAllStackTraces().keySet();
        var renewalThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
        try {
            bootstrap.start();
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(3)).untilAsserted(() -> {
                var owned = Thread.getAllStackTraces().keySet().stream()
                        .filter(thread -> !previousThreads.contains(thread)
                                && thread.getName().startsWith("query-reader-pin-renewal"))
                        .toList();
                assertThat(owned).hasSize(1);
                renewalThread.set(owned.get(0));
            });
            var repository = bootstrap.getMetadataBootstrap().materializationRepository();
            var catalog = bootstrap.getMetadataBootstrap().materializationCatalog();
            assertThat(repository).isNotNull().isSameAs(bootstrap.getMetadataBootstrap().materializationRepository());
            assertThat(catalog).isNotNull().isSameAs(bootstrap.getMetadataBootstrap().materializationCatalog());
            assertThat(catalog.listPublished(
                    new org.pangrova.materialization.api.domain.TenantId("bootstrap-tenant"))).isEmpty();
        } finally {
            bootstrap.shutdown();
        }
        assertThat(renewalThread.get()).isNotNull();
        assertThat(renewalThread.get().isAlive()).as("owned renewal executor joined before storage close").isFalse();
    }

    @Test
    void configValidationRejectsBlankId() {
        assertThatThrownBy(() -> CoordinatorBootstrapConfig.withDefaults("", 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void configValidationRejectsNegativePort() {
        assertThatThrownBy(() -> CoordinatorBootstrapConfig.withDefaults("coord-5", -1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
