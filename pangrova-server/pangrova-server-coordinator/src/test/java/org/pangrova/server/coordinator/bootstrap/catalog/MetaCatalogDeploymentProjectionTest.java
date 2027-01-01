package org.pangrova.server.coordinator.bootstrap.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.CatalogCellVerifier.NativeFormatOwner;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures.entries;

final class MetaCatalogDeploymentProjectionTest {
    @Test
    void publicationRequiresCurrentLanceDeploymentAndOriginalTenant() {
        var projection = new MetaCatalogDeploymentProjection();
        var descriptor = CatalogInstallationFixtures.descriptor();
        var selected = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        assertThatThrownBy(() -> projection.requireLancePublication(selected, "tenant-a"))
                .isInstanceOf(CatalogBackendException.class);
        assertThat(projection.prepare(entries(List.of(descriptor)), 1).publish()).isTrue();
        assertThat(projection.requireLancePublication(selected, "tenant-a")).isEqualTo(descriptor);
        for (var tenant : List.of("tenant-b", " ")) {
            assertThatThrownBy(() -> projection.requireLancePublication(selected, tenant))
                    .isInstanceOf(CatalogBackendException.class);
        }
        for (var different : List.of(new SourceCatalogDeployment(descriptor.name(), "other", descriptor.revision()),
                new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(), descriptor.revision() + 1))) {
            assertThatThrownBy(() -> projection.requireLancePublication(different, "tenant-a"))
                    .isInstanceOf(CatalogBackendException.class);
        }
        assertThat(projection.prepare(List.of(), 1).publish()).isTrue();
        assertThat(projection.findCatalogDescriptorRevision(selected.catalog(), selected.incarnation(),
                selected.revision())).contains(descriptor);
        assertThatThrownBy(() -> projection.requireLancePublication(selected, "tenant-a"))
                .isInstanceOf(CatalogBackendException.class);
    }

    @Test
    void installationCanBuildASameNameReplacementWithoutGrantingItRuntimeAccess() {
        var projection = new MetaCatalogDeploymentProjection();
        var original = CatalogInstallationFixtures.descriptor();
        var replacement = new CatalogDescriptor(original.name(), CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                original.properties(), "", original.allowedTenants(), "new-incarnation", original.revision(),
                CatalogDeploymentUse.SERVING, original.storageContract());
        var prior = new SourceCatalogDeployment(original.name(), original.incarnationId(), original.revision());
        var next = new SourceCatalogDeployment(replacement.name(), replacement.incarnationId(), replacement.revision());
        var initial = projection.prepare(entries(List.of(original)), 1, verified -> {
            assertThat(projection.permitsLocalHandle(original)).isTrue();
            assertThatThrownBy(() -> projection.requireManagedDeployment(prior))
                    .isInstanceOf(CatalogBackendException.class);
        });
        assertThat(projection.permitsLocalHandle(original)).isFalse();
        assertThat(initial.publish()).isTrue();
        var change = projection.prepareChanges(entries(List.of(replacement)), 1, verified -> {
            assertThat(verified).containsExactly(replacement);
            assertThat(projection.permitsLocalHandle(original)).isFalse();
            assertThat(projection.permitsLocalHandle(replacement)).isTrue();
            assertThat(CompletableFuture.supplyAsync(() -> projection.permitsLocalHandle(replacement)).join())
                    .isFalse();
            assertThat(projection.requireManagedDeployment(prior)).isEqualTo(original);
            assertThatThrownBy(() -> projection.requireManagedDeployment(next))
                    .isInstanceOf(CatalogBackendException.class);
        });
        assertThat(projection.permitsLocalHandle(replacement)).isFalse();
        assertThat(projection.permitsLocalHandle(original)).isTrue();
        assertThat(change.publish()).isTrue();
        assertThat(projection.permitsLocalHandle(original)).isFalse();
        assertThatThrownBy(() -> projection.requireLancePublication(prior, "tenant-a"))
                .isInstanceOf(CatalogBackendException.class);
        assertThat(projection.requireLancePublication(next, "tenant-a")).isEqualTo(replacement);
    }

    @Test
    void failedInstallationCannotGrantAHandleOrLeaveAStaleCandidate() {
        var projection = new MetaCatalogDeploymentProjection();
        var candidate = CatalogInstallationFixtures.descriptor();
        assertThatThrownBy(() -> projection.prepare(entries(List.of(candidate)), 1, verified -> {
            assertThat(projection.permitsLocalHandle(candidate)).isTrue();
            throw new IllegalStateException("connector failed");
        })).isInstanceOf(IllegalStateException.class).hasMessage("connector failed");
        assertThat(projection.permitsLocalHandle(candidate)).isFalse();
        assertThat(projection.getCatalogDescriptor(candidate.name())).isEmpty();
        assertThat(projection.prepare(entries(List.of(candidate)), 1).publish()).isTrue();
        assertThat(projection.permitsLocalHandle(candidate)).isTrue();
    }

    @Test
    void readinessFollowsPublishedServingCatalogsAndExcludesSupersededRevisions() {
        var projection = new MetaCatalogDeploymentProjection();
        var active = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("type", "meta"), "", Set.of(), "inc", 1, CatalogDeploymentUse.SERVING);
        var suspended = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.SUSPENDED,
                Map.of("type", "meta"), "", Set.of(), "inc", 2, CatalogDeploymentUse.SERVING);
        var first = projection.prepare(List.of(new MetaCatalogDeploymentProjection.Entry(active, "ab".repeat(32))), 1);
        assertThat(projection.servingCount()).isZero();
        assertThat(first.publish()).isTrue();
        var replacement = projection.prepare(List.of(
                new MetaCatalogDeploymentProjection.Entry(suspended, "cd".repeat(32))), 1);
        assertThat(projection.servingCount()).isOne();
        assertThat(replacement.publish()).isTrue();
        assertThat(projection.servingCount()).isZero();
        assertThat(projection.findCatalogDescriptorRevision("lake", "inc", 1)).contains(active);
    }

    @Test
    void managedPaimonNamespaceBelongsToTheCurrentAcknowledgedDeployment() {
        var projection = new MetaCatalogDeploymentProjection();
        var managed = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("type", "meta"), "", Set.of(), "inc-a", 1, CatalogDeploymentUse.SERVING);
        var namespace = ByteString.copyFromUtf8("native-a");
        var entry = new MetaCatalogDeploymentProjection.Entry(managed, "ab".repeat(32),
                Optional.of(new NativeFormatOwner(true, namespace)));
        var publication = projection.prepare(List.of(entry), 1);
        assertThatThrownBy(() -> projection.requirePaimonNamespace(managed))
                .isInstanceOf(CatalogBackendException.class);
        assertThat(publication.publish()).isTrue();
        assertThat(MetaCatalogDeploymentProjection.supportsNameListing(managed)).isTrue();
        assertThat(projection.requirePaimonNamespace(managed)).isEqualTo(namespace);
        var replacement = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("type", "meta"), "", Set.of(), "inc-b", 1, CatalogDeploymentUse.SERVING);
        var next = new MetaCatalogDeploymentProjection.Entry(replacement, "ba".repeat(32),
                Optional.of(new NativeFormatOwner(true, ByteString.copyFromUtf8("native-b"))));
        assertThat(projection.prepareChanges(List.of(next), 1).publish()).isTrue();
        assertThat(projection.requirePaimonNamespace(replacement)).isEqualTo(ByteString.copyFromUtf8("native-b"));
        assertThatThrownBy(() -> projection.requirePaimonNamespace(managed))
                .isInstanceOf(CatalogBackendException.class);
    }

    @Test
    void onlyAnActiveServingMetaCatalogSelectsTheManagedTableAuthority() {
        for (var provider : List.of("iceberg", "paimon")) {
            var current = new CatalogDescriptor("lake", CatalogType.CONNECTOR, provider, CatalogState.ACTIVE,
                    Map.of("type", "meta"), "", Set.of(), "inc", 1, CatalogDeploymentUse.SERVING);
            assertThat(MetaCatalogDeploymentProjection.managedIceberg(current)).isEqualTo(provider.equals("iceberg"));
            assertThat(MetaCatalogDeploymentProjection.managedPaimon(current)).isEqualTo(provider.equals("paimon"));
            for (var blocked : List.of(
                    new CatalogDescriptor("lake", CatalogType.CONNECTOR, provider, CatalogState.SUSPENDED,
                            Map.of("type", "meta"), "", Set.of(), "inc", 1, CatalogDeploymentUse.SERVING),
                    new CatalogDescriptor("lake", CatalogType.CONNECTOR, provider, CatalogState.ACTIVE,
                            Map.of(), "", Set.of(), "inc", 1, CatalogDeploymentUse.SERVING))) {
                assertThat(MetaCatalogDeploymentProjection.managedIceberg(blocked)).isFalse();
                assertThat(MetaCatalogDeploymentProjection.managedPaimon(blocked)).isFalse();
            }
        }
    }

    @Test
    void icebergCannotBeAdmittedAsAPrivateRetainedDeployment() {
        assertThatThrownBy(() -> new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("type", "meta"), "", Set.of(), "inc", 1, CatalogDeploymentUse.PRIVATE_RETAINED_METADATA))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void paimonRequiresVerifiedInternalOwnershipAndServingState() {
        var managed = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("type", "meta"), "", Set.of(), "inc", 1, CatalogDeploymentUse.SERVING);
        for (var entry : List.of(new MetaCatalogDeploymentProjection.Entry(managed, "ab".repeat(32)),
                new MetaCatalogDeploymentProjection.Entry(managed, "ab".repeat(32),
                        Optional.of(new NativeFormatOwner(false, ByteString.EMPTY))))) {
            var projection = new MetaCatalogDeploymentProjection();
            assertThat(projection.prepare(List.of(entry), 1).publish()).isTrue();
            assertThatThrownBy(() -> projection.requirePaimonNamespace(managed))
                    .isInstanceOf(CatalogBackendException.class);
        }
        var external = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("type", "filesystem"), "", Set.of(), "inc", 1, CatalogDeploymentUse.SERVING);
        var retained = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("type", "meta"), "", Set.of(), "inc", 1, CatalogDeploymentUse.PRIVATE_RETAINED_METADATA);
        assertThat(MetaCatalogDeploymentProjection.supportsNameListing(external)).isFalse();
        assertThat(MetaCatalogDeploymentProjection.supportsNameListing(retained)).isFalse();
    }

    @Test
    void noPublishedBaselineCannotStandForAnEmptyCatalogOrAcceptDeltas() {
        var projection = new MetaCatalogDeploymentProjection();
        var prepared = projection.prepare(List.of(), 1);
        assertThatThrownBy(() -> projection.requireCurrent("tenant-a", List.of()))
                .isInstanceOf(org.pangrova.metadata.api.exception.CatalogBackendException.class);
        assertThatThrownBy(() -> projection.prepareChanges(List.of(), 1))
                .isInstanceOf(IllegalStateException.class);
        assertThat(prepared.publish()).isTrue();
        projection.requireCurrent("tenant-a", List.of());
        assertThat(projection.prepareChanges(List.of(), 1).publish()).isTrue();
        assertThatThrownBy(() -> projection.requireCurrent("", List.of()))
                .isInstanceOf(org.pangrova.metadata.api.exception.CatalogBackendException.class);
    }

    @Test
    void installsCompleteVerifiedRosterAndKeepsReadOnlyHistory() {
        var projection = new MetaCatalogDeploymentProjection();
        var first = descriptor("alpha", "inc-a", 1, "alpha-v1");
        var beta = descriptor("beta", "inc-b", 2, "beta-v2");

        var initial = projection.prepare(entries(List.of(first, beta)), 4);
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
        var replacement = projection.prepare(entries(List.of(alphaNext)), 4);
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(first, beta);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();
        assertThat(replacement.publish()).isTrue();
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(alphaNext);
        assertThat(projection.getCatalogDescriptor("beta")).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(first);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).contains(alphaNext);
        assertThat(projection.findCatalogDescriptorRevision("beta", "inc-b", 2)).contains(beta);
        assertThat(projection.prepare(entries(List.of(alphaNext)), 4).publish()).isTrue();
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(alphaNext);
    }

    @Test
    void intervalKeepsUnlistedNamesAndCannotExceedOrRewriteTheInstalledRoster() {
        var projection = new MetaCatalogDeploymentProjection();
        var alpha = descriptor("alpha", "inc-a", 1, "alpha-v1");
        var beta = descriptor("beta", "inc-b", 2, "beta-v2");
        var next = descriptor("alpha", "inc-a", 2, "alpha-v2");
        assertThat(projection.prepare(entries(List.of(alpha, beta)), 2).publish()).isTrue();
        var interval = projection.prepareChanges(entries(List.of(next)), 2);
        assertThat(projection.getCatalogDescriptor("alpha")).contains(alpha);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();
        assertThat(interval.publish()).isTrue();
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(next, beta);
        assertThat(projection.prepareChanges(entries(List.of()), 2).publish()).isTrue();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(alpha);
        assertThatThrownBy(() -> projection.prepareChanges(entries(List.of(descriptor("other", "x", 1, "v1"))), 2))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("complete roster bound");
        assertThatThrownBy(() -> projection.prepareChanges(entries(List.of(descriptor("alpha", "inc-a", 2, "bad"))), 2))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("immutable descriptor");
        assertThat(projection.listAllCatalogDescriptors()).containsExactly(next, beta);
    }

    @Test
    void abandonedAndStaleCandidatesNeverEnterHistoryAcrossNameReuse() {
        var projection = new MetaCatalogDeploymentProjection();
        var original = descriptor("alpha", "inc-a", 1, "a1");
        var abandoned = descriptor("alpha", "inc-a", 2, "a2");
        var replacement = descriptor("alpha", "inc-b", 1, "b1");
        assertThat(projection.prepare(entries(List.of(original)), 1).publish()).isTrue();
        var stale = projection.prepareChanges(entries(List.of(abandoned)), 1);
        assertThat(projection.prepare(entries(List.of(replacement)), 1).publish()).isTrue();
        assertThat(stale.publish()).isFalse();
        assertThat(projection.getCatalogDescriptor("alpha")).contains(replacement);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(original);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-b", 1)).contains(replacement);
        assertThat(projection.prepare(entries(List.of()), 1).publish()).isTrue();
        assertThat(projection.listAllCatalogDescriptors()).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 2)).isEmpty();
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-a", 1)).contains(original);
        assertThat(projection.findCatalogDescriptorRevision("alpha", "inc-b", 1)).contains(replacement);
        assertThatThrownBy(() -> projection.prepare(entries(List.of(descriptor("alpha", "inc-a", 1, "changed"))), 1))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("immutable descriptor");
    }

    @Test
    void rejectsChangedImmutableRevisionDuplicateNamesAndUnboundedRoster() {
        var projection = new MetaCatalogDeploymentProjection();
        var first = descriptor("alpha", "inc-a", 1, "alpha-v1");
        assertThat(projection.prepare(entries(List.of(first)), 2).publish()).isTrue();

        var changed = descriptor("alpha", "inc-a", 1, "changed");
        assertThatThrownBy(() -> projection.prepare(entries(List.of(changed)), 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("immutable descriptor");
        assertThatThrownBy(() -> projection.prepare(entries(List.of(first, first)), 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate");
        assertThatThrownBy(() -> projection.prepare(entries(List.of(first)), 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> projection.prepare(entries(List.of(first, descriptor("beta", "inc-b", 1, "b"))), 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(projection.getCatalogDescriptor("alpha")).contains(first);
    }

    @Test
    void immutableRevisionAlsoBindsTheExactConfigurationCommitmentAfterRemoval() {
        var projection = new MetaCatalogDeploymentProjection();
        var descriptor = descriptor("alpha", "inc-a", 1, "a1");
        var first = new MetaCatalogDeploymentProjection.Entry(descriptor, "ab".repeat(32));
        var other = new MetaCatalogDeploymentProjection.Entry(descriptor, "ba".repeat(32));
        assertThat(projection.prepare(List.of(first), 1).publish()).isTrue();
        assertThatThrownBy(() -> projection.prepareChanges(List.of(other), 1))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("immutable descriptor");
        assertThat(projection.prepare(List.of(), 1).publish()).isTrue();
        assertThatThrownBy(() -> projection.prepare(List.of(other), 1))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("immutable descriptor");
        assertThat(projection.prepare(List.of(first), 1).publish()).isTrue();
        assertThatThrownBy(() -> new MetaCatalogDeploymentProjection.Entry(descriptor, "bad"))
                .isInstanceOf(IllegalArgumentException.class);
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
