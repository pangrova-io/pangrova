package org.pangrova.server.coordinator.bootstrap.catalog;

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

        var initial = projection.prepare(List.of(first, beta), 4);
        assertThat(projection.listAllCatalogDescriptors()).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).isEmpty();
        assertThat(initial.publish()).isTrue();
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(first, beta);
        assertThat(projection.getCatalogDescriptor("alpha")).contains(first);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(first);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();

        var alphaNext = new CatalogDescriptor("alpha", CatalogType.INTERNAL, "internal",
                CatalogState.ACTIVE, Map.of("revision", "alpha-v2"), "", Set.of(),
                "inc-a", 2, CatalogDeploymentUse.SERVING);
        var replacement = projection.prepare(List.of(alphaNext), 4);
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(first, beta);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();
        assertThat(replacement.publish()).isTrue();
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(alphaNext);
        assertThat(projection.getCatalogDescriptor("beta")).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(first);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).contains(alphaNext);
        assertThat(projection.findCatalogDescriptorRevision("beta", "inc-b", 2)).contains(beta);
        assertThat(projection.prepare(List.of(alphaNext), 4).publish()).isTrue();
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(alphaNext);
    }

    @Test
    void intervalKeepsUnlistedNamesAndCannotExceedOrRewriteTheInstalledRoster() {
        var projection = new MetaCatalogDeploymentProjection();
        var alpha = descriptor("alpha", "inc-a", 1, "alpha-v1");
        var beta = descriptor("beta", "inc-b", 2, "beta-v2");
        var next = descriptor("alpha", "inc-a", 2, "alpha-v2");
        assertThat(projection.prepare(List.of(alpha, beta), 2).publish()).isTrue();
        var interval = projection.prepareChanges(List.of(next), 2);
        assertThat(projection.getCatalogDescriptor("alpha")).contains(alpha);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();
        assertThat(interval.publish()).isTrue();
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(next, beta);
        assertThat(projection.prepareChanges(List.of(), 2).publish()).isTrue();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(alpha);
        assertThatThrownBy(() -> projection.prepareChanges(List.of(descriptor("other", "x", 1, "v1")), 2))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("complete roster bound");
        assertThatThrownBy(() -> projection.prepareChanges(List.of(descriptor("alpha", "inc-a", 2, "bad")), 2))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("immutable descriptor");
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(next, beta);
    }

    @Test
    void abandonedAndStaleCandidatesNeverEnterHistoryAcrossNameReuse() {
        var projection = new MetaCatalogDeploymentProjection();
        var original = descriptor("alpha", "inc-a", 1, "a1");
        var abandoned = descriptor("alpha", "inc-a", 2, "a2");
        var replacement = descriptor("alpha", "inc-b", 1, "b1");
        assertThat(projection.prepare(List.of(original), 1).publish()).isTrue();
        var stale = projection.prepareChanges(List.of(abandoned), 1);
        assertThat(projection.prepare(List.of(replacement), 1).publish()).isTrue();
        assertThat(stale.publish()).isFalse();
        assertThat(projection.getCatalogDescriptor("alpha")).contains(replacement);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(original);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-b", 1)).contains(replacement);
        assertThat(projection.prepare(List.of(), 1).publish()).isTrue();
        assertThat(projection.listAllCatalogDescriptors()).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(original);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-b", 1)).contains(replacement);
        assertThatThrownBy(() -> projection.prepare(List.of(descriptor("alpha", "inc-a", 1, "changed")), 1))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("immutable descriptor");
    }

    @Test
    void rejectsChangedImmutableRevisionDuplicateNamesAndUnboundedRoster() {
        var projection = new MetaCatalogDeploymentProjection();
        var first = descriptor("alpha", "inc-a", 1, "alpha-v1");
        assertThat(projection.prepare(List.of(first), 2).publish()).isTrue();

        var changed = descriptor("alpha", "inc-a", 1, "changed");
        assertThatThrownBy(() -> projection.prepare(List.of(changed), 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("immutable descriptor");
        assertThatThrownBy(() -> projection.prepare(List.of(first, first), 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate");
        assertThatThrownBy(() -> projection.prepare(List.of(first), 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> projection.prepare(List.of(first, descriptor("beta", "inc-b", 1, "b")), 1))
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
