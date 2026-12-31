package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonRecoveryDeploymentTest {
    private static final String INCARNATION = "8507f831-7b28-4451-8437-44054cac7063";
    private static final SourceCatalogDeployment ORIGINAL = new SourceCatalogDeployment("lake", INCARNATION, 4);

    @Test
    void metaDeploymentPreservesOriginalServingDiscoveryWithoutOpeningAHandle() {
        var iceberg = descriptor("lake", "iceberg", CatalogState.ACTIVE, INCARNATION, 4);
        ExternalIcebergReadDiscovery discovery = (session, table, check) -> Optional.empty();
        var serving = new PluginConnectorHandleFactory(getClass().getClassLoader(), ignored -> {
            throw new AssertionError("Discovery must not resolve a credential");
        }, ignored -> {
            throw new AssertionError("Discovery must precede ordinary serving lookup");
        }, ignored -> {
            throw new AssertionError("Discovery must not open the managed catalog");
        }, Optional.empty(), ignored -> Optional.empty(), descriptor -> {
            assertThat(descriptor).isSameAs(iceberg);
            return Optional.of(discovery);
        });
        try {
            assertThat(serving.externalIcebergReadDiscovery(iceberg)).containsSame(discovery);
        } finally {
            serving.shutdown();
        }
    }

    @Test
    void returnsOnlyTheExactActivePaimonDeployment() {
        var original = descriptor("lake", "paimon", CatalogState.ACTIVE, INCARNATION, 4);
        assertThat(exact(original)).contains(original);
        assertThat(exact(descriptor("lake", "paimon", CatalogState.ACTIVE, INCARNATION, 5))).isEmpty();
        assertThat(exact(descriptor("lake", "paimon", CatalogState.ACTIVE,
                "289fe39e-5e2a-4485-9a13-344ccc75c8e2", 4))).isEmpty();
        assertThat(exact(descriptor("lake", "paimon", CatalogState.SUSPENDED, INCARNATION, 4))).isEmpty();
        assertThat(exact(descriptor("lake", "iceberg", CatalogState.ACTIVE, INCARNATION, 4))).isEmpty();
        assertThat(exact(descriptor("other", "paimon", CatalogState.ACTIVE, INCARNATION, 4))).isEmpty();
        assertThat(MetaPaimonCompactions.exactDeployment(Optional.empty(), ORIGINAL)).isEmpty();
    }

    private static Optional<CatalogDescriptor> exact(CatalogDescriptor descriptor) {
        return MetaPaimonCompactions.exactDeployment(Optional.of(descriptor), ORIGINAL);
    }

    private static CatalogDescriptor descriptor(String name, String provider, CatalogState state,
            String incarnation, long revision) {
        return new CatalogDescriptor(name, CatalogType.CONNECTOR, provider, state, Map.of("type", "meta"), "",
                Set.of(), incarnation, revision);
    }
}
