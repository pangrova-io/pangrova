package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class MetaCatalogDeploymentProjectionTest {
    @Test
    void installsCompleteVerifiedRosterAndKeepsReadOnlyHistory() {
        var projection = new MetaCatalogDeploymentProjection();
        var first = descriptor("alpha", "inc-a", 1, "alpha-v1");
        var beta = descriptor("beta", "inc-b", 2, "beta-v2");

        assertThat(projection.install(List.of(first, beta), 4)).containsExactly(first, beta);
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(first, beta);
        assertThat(projection.getCatalogDescriptor("alpha")).contains(first);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(first);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();

        var alphaNext = new CatalogDescriptor("alpha", CatalogType.INTERNAL, "internal",
                CatalogState.ACTIVE, Map.of("revision", "alpha-v2"), "", Set.of(),
                "inc-a", 2, CatalogDeploymentUse.SERVING);
        assertThat(projection.install(List.of(alphaNext), 4)).containsExactly(alphaNext);
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(alphaNext);
        assertThat(projection.getCatalogDescriptor("beta")).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(first);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).contains(alphaNext);
        assertThat(projection.install(List.of(alphaNext), 4)).isEmpty();
    }

    @Test
    void rejectsChangedImmutableRevisionDuplicateNamesAndUnboundedRoster() {
        var projection = new MetaCatalogDeploymentProjection();
        var first = descriptor("alpha", "inc-a", 1, "alpha-v1");
        projection.install(List.of(first), 2);

        var changed = descriptor("alpha", "inc-a", 1, "changed");
        assertThatThrownBy(() -> projection.install(List.of(changed), 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("immutable descriptor");
        assertThatThrownBy(() -> projection.install(List.of(first, first), 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate");
        assertThatThrownBy(() -> projection.install(List.of(first), 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> projection.install(List.of(first, descriptor("beta", "inc-b", 1, "b")), 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(projection.getCatalogDescriptor("alpha")).contains(first);
    }

    @Test
    void verifiedProjectionRefusesIndependentCatalogMutations() {
        CatalogDeploymentRepository projection = new MetaCatalogDeploymentProjection();
        var descriptor = descriptor("alpha", "inc-a", 1, "alpha-v1");
        assertThatThrownBy(() -> projection.saveCatalogDescriptor(descriptor))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("read-only");
        assertThatThrownBy(() -> projection.deleteCatalogDescriptor(descriptor.identity()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("read-only");
    }

    private static CatalogDescriptor descriptor(String name, String incarnation, long revision, String marker) {
        return new CatalogDescriptor(name, CatalogType.INTERNAL, "internal", CatalogState.ACTIVE,
                Map.of("marker", marker), "", Set.of(), incarnation, revision, CatalogDeploymentUse.SERVING);
    }
}
