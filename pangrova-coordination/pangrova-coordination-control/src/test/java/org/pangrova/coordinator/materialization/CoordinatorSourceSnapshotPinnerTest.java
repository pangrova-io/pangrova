package org.pangrova.coordinator.materialization;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.pangrova.connector.api.enums.AffectedKeyScalarType;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.enums.PartitionAlignmentShape;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.MaterializationCapabilities;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;

/** Connector resolution and capability-version fencing for source snapshot holds. */
class CoordinatorSourceSnapshotPinnerTest {

    private static final SourceRef SOURCE = new SourceRef("iceberg", "lake", "db", "orders");
    private static final SourceSnapshotRef SNAPSHOT = new SourceSnapshotRef(
            "iceberg", "snap-1", "a".repeat(64), "b".repeat(64), Instant.EPOCH, true);
    private static final SourceSnapshotRef NEXT_SNAPSHOT = new SourceSnapshotRef(
            "iceberg", "snap-2", "a".repeat(64), "b".repeat(64), Instant.EPOCH, true);

    @Test
    void delegatesPinsToTheOwningConnectorProvider() {
        FakeProvider provider = new FakeProvider(
                MaterializationCapabilities.CURRENT_VERSION);
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);

        PinnedSource pinned = pinning.pin("tenant", SOURCE, SNAPSHOT, "attempt-1");

        assertThat(pinned.pinOwner()).isEqualTo("attempt-1");
        assertThat(pinned.snapshot()).isEqualTo(SNAPSHOT);
        assertThat(provider.pins).isEqualTo(1);
    }

    @Test
    void rejectsAnUnknownCapabilityVersionBeforePinning() {
        FakeProvider provider = new FakeProvider(
                MaterializationCapabilities.CURRENT_VERSION + 1);
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);

        assertThatThrownBy(() -> pinning.pin("tenant", SOURCE, SNAPSHOT, "attempt-1"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Unsupported materialization capability version");
        assertThat(provider.pins).isZero();
    }

    @Test
    void plansAndAcquiresOnlyTheHoldsSupportedByEachSource() {
        FakeProvider provider = pinningProvider();
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);
        pinning.changeSet(held("snap-1"), held("snap-2"), ChangeSetMode.APPEND_ONLY, PartitionAlignment.NONE);
        pinning.pin("tenant", SOURCE, SNAPSHOT, "attempt-1");

        SourceRef unpinnable = new SourceRef("iceberg", "lake", "db", "staging");
        provider.noRetention = Optional.of(unpinnable);
        assertThatThrownBy(() -> pinning.pin("tenant", unpinnable, SNAPSHOT, "attempt-1"))
                .isInstanceOf(MaterializationException.class)
                .hasMessageContaining("cannot retain");
        assertThat(provider.pins).isEqualTo(1);
    }

    @Test
    void newPinUsesCurrentCapabilityVersionEvenAfterPriorSuccessfulPin() {
        FakeProvider provider = pinningProvider();
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);
        PinnedSource original = pinning.pin("tenant", SOURCE, SNAPSHOT, "attempt-1");
        provider.version++;

        assertThatThrownBy(() -> pinning.pin("tenant", SOURCE, NEXT_SNAPSHOT, "attempt-2"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Unsupported materialization capability version");
        assertThat(provider.pins).isEqualTo(1);
        pinning.unpin(original);
        assertThat(provider.unpins).isEqualTo(1);
    }

    @Test
    void rejectsASourceWhoseConnectorDoesNotOwnTheCatalog() {
        FakeProvider provider = new FakeProvider(
                MaterializationCapabilities.CURRENT_VERSION);
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);
        SourceRef foreign = new SourceRef("paimon", "lake", "db", "orders");

        assertThatThrownBy(() -> pinning.pin("tenant", foreign, SNAPSHOT, "attempt-1"))
                .isInstanceOf(MaterializationException.class)
                .hasMessageContaining("does not match catalog");
    }

    @Test
    void unpinDoesNotRequireCapabilitiesOfADroppedSource() {
        FakeProvider provider = new FakeProvider(
                MaterializationCapabilities.CURRENT_VERSION);
        provider.capabilitiesFailure = new IllegalStateException("source dropped");
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);

        pinning.unpin(new PinnedSource("tenant", SOURCE, SNAPSHOT, "attempt-1"));

        assertThat(provider.unpins).isEqualTo(1);
    }

    @Test
    void delegatesChangeSetsToTheProviderWhenTheModeIsSupported() {
        FakeProvider provider = pinningProvider();
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);

        ChangeSetPlan plan = pinning.changeSet(held("snap-1"), held("snap-2"),
                ChangeSetMode.APPEND_ONLY, PartitionAlignment.NONE);

        assertThat(provider.changeSets).isEqualTo(1);
        assertThat(plan.fromSnapshot().snapshotToken()).isEqualTo("snap-1");
        assertThat(plan.toSnapshot().snapshotToken()).isEqualTo("snap-2");
        assertThat(pinning.verify(held("snap-1"), held("snap-2"), plan).complete()).isTrue();
        assertThat(provider.verifies).isEqualTo(1);
    }

    @Test
    void rejectsChangeSetsTheConnectorCannotProve() {
        FakeProvider provider = new FakeProvider(
                MaterializationCapabilities.CURRENT_VERSION, true, false, true, false, false, false);
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);

        assertThatThrownBy(() -> pinning.changeSet(held("snap-1"), held("snap-2"),
                ChangeSetMode.APPEND_ONLY, PartitionAlignment.NONE))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(org.pangrova.common.enums.PangrovaErrorCode
                                    .MATERIALIZATION_CAPABILITY_UNAVAILABLE);
                    assertThat(error.getMessage()).contains("APPEND_ONLY");
                });
        assertThat(provider.changeSets).isZero();
    }

    @Test
    void rejectsChangeSetsAcrossDifferentSources() {
        FakeProvider provider = pinningProvider();
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);
        PinnedSource other = new PinnedSource("tenant",
                new SourceRef("iceberg", "lake", "db", "customers"), NEXT_SNAPSHOT, "attempt-1");

        assertThatThrownBy(() -> pinning.changeSet(held("snap-1"), other,
                ChangeSetMode.APPEND_ONLY, PartitionAlignment.NONE))
                .isInstanceOf(MaterializationException.class)
                .hasMessageContaining("same source");
        assertThat(provider.changeSets).isZero();
    }

    @Test
    void requiresOneTenantForChangeSetPlanning() {
        FakeProvider provider = pinningProvider();
        CoordinatorSourceSnapshotPinner pinning = pinning(provider);
        PinnedSource other = new PinnedSource("another-tenant", SOURCE, NEXT_SNAPSHOT, "attempt-2");
        assertThatThrownBy(() -> pinning.changeSet(held("snap-1"), other, ChangeSetMode.APPEND_ONLY, PartitionAlignment.NONE))
                .isInstanceOf(MaterializationException.class)
                .hasMessageContaining("same source and tenant");
        assertThat(provider.changeSets).isZero();
    }

    @Test
    void forwardsOnlyDirectSourceGroupNamesToTheSelectedProof() {
        var provider = new FakeProvider(MaterializationCapabilities.CURRENT_VERSION,
                true, false, true, false, true, true);
        var pinner = pinning(provider);
        var alignment = new PartitionAlignment(PartitionAlignmentShape.AGGREGATE, List.of(
                new PartitionAlignment.Column("region", "r", true),
                new PartitionAlignment.Column("total", "sum_total", false),
                new PartitionAlignment.Column("city", "c", true)));
        for (var mode : List.of(ChangeSetMode.AFFECTED_KEY, ChangeSetMode.CDC)) {
            var plan = pinner.changeSet(held("snap-1"), held("snap-2"), mode, alignment);
            assertThat(plan.mode()).isEqualTo(mode);
            assertThat(provider.grouping).containsExactly("region", "city");
        }
        assertThat(provider.changeSets).isZero();
    }

    @Test
    void rejectsMissingOrDifferentGroupingAndUnqualifiedProvidersBeforeExecution() {
        var provider = new FakeProvider(MaterializationCapabilities.CURRENT_VERSION,
                true, false, true, false, true, true);
        var pinner = pinning(provider);
        var changed = new PartitionAlignment(PartitionAlignmentShape.AGGREGATE,
                List.of(new PartitionAlignment.Column("renamed", "r", true)));
        assertThatThrownBy(() -> pinner.changeSet(held("snap-1"), held("snap-2"),
                ChangeSetMode.CDC, PartitionAlignment.NONE)).hasMessageContaining("source grouping columns");
        assertThat(provider.grouping).isEmpty();
        assertThatThrownBy(() -> pinner.changeSet(held("snap-1"), held("snap-2"),
                ChangeSetMode.AFFECTED_KEY, changed)).hasMessageContaining("differs from the planned source");
        var unavailable = pinningProvider();
        assertThatThrownBy(() -> pinning(unavailable).changeSet(held("snap-1"), held("snap-2"),
                ChangeSetMode.CDC, changed)).hasMessageContaining("cannot serve CDC");
        assertThat(unavailable.grouping).isEmpty();
    }

    private static PinnedSource held(String token) {
        SourceSnapshotRef snapshot = token.equals("snap-2") ? NEXT_SNAPSHOT : SNAPSHOT;
        return new PinnedSource("tenant", SOURCE, snapshot, "attempt-1");
    }

    private static FakeProvider pinningProvider() {
        return new FakeProvider(MaterializationCapabilities.CURRENT_VERSION,
                true, true, true, false, false, false);
    }

    private static CoordinatorSourceSnapshotPinner pinning(SourceProvider provider) {
        Connector connector = new FakeConnector(provider);
        CatalogRegistry registry = new CatalogRegistry(memoryTableStores(), new EmptyStore(),
                descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
        registry.register(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));
        return new CoordinatorSourceSnapshotPinner(registry);
    }

    private static final class FakeProvider implements SourceProvider {
        private int version;
        private Optional<SourceRef> noRetention = Optional.empty();
        private final boolean snapshotPin;
        private final boolean appendOnlyProof;
        private final boolean changeSet;
        private final boolean partitionReplace;
        private final boolean affectedKey;
        private final boolean cdc;
        private List<String> grouping = List.of();
        private int pins;
        private int unpins;
        private int changeSets;
        private int verifies;
        private RuntimeException capabilitiesFailure;

        private FakeProvider(int version) {
            this(version, true, false, false, false, false, false);
        }

        private FakeProvider(int version, boolean snapshotPin, boolean appendOnlyProof,
                boolean changeSet, boolean partitionReplace, boolean affectedKey, boolean cdc) {
            this.version = version;
            this.snapshotPin = snapshotPin;
            this.appendOnlyProof = appendOnlyProof;
            this.changeSet = changeSet;
            this.partitionReplace = partitionReplace;
            this.affectedKey = affectedKey;
            this.cdc = cdc;
        }

        @Override
        public String connectorId() {
            return "iceberg";
        }

        @Override
        public MaterializationCapabilities capabilities(SourceRef source) {
            if (capabilitiesFailure != null) {
                throw capabilitiesFailure;
            }
            if (noRetention.filter(source::equals).isPresent()) {
                return new MaterializationCapabilities(version, false, false, false, false, false, false, false, false);
            }
            return new MaterializationCapabilities(version, snapshotPin, appendOnlyProof,
                    changeSet, partitionReplace, affectedKey, cdc, true, true);
        }

        @Override
        public SourceSnapshotRef describe(SourceRef source, String tenant,
                String snapshotToken, String policyFingerprint) {
            return SNAPSHOT;
        }

        @Override
        public PinnedSource pin(SourceRef source, String tenant, SourceSnapshotRef expected,
                String pinOwner) {
            pins++;
            return new PinnedSource(tenant, source, expected, pinOwner);
        }

        @Override
        public ChangeSetPlan changeSet(PinnedSource from, PinnedSource to, ChangeSetMode mode) {
            changeSets++;
            return new ChangeSetPlan(from.source(), from.snapshot(), to.snapshot(), mode,
                    "change-set-" + changeSets, Instant.EPOCH, java.util.List.of());
        }

        @Override
        public ChangeSetPlan snapshotCdcChangeSet(PinnedSource from, PinnedSource to, List<String> groups) {
            return groupedPlan(from, to, ChangeSetMode.CDC, groups);
        }

        @Override
        public ChangeSetPlan affectedKeyChangeSet(PinnedSource from, PinnedSource to, List<String> groups) {
            return groupedPlan(from, to, ChangeSetMode.AFFECTED_KEY, groups);
        }

        private ChangeSetPlan groupedPlan(PinnedSource from, PinnedSource to, ChangeSetMode mode,
                List<String> groups) {
            grouping = List.copyOf(groups);
            var membership = new AffectedKeyMembership(List.of(
                    new AffectedKeyMembership.Field(1, "city", AffectedKeyScalarType.STRING),
                    new AffectedKeyMembership.Field(2, "region", AffectedKeyScalarType.STRING)), List.of());
            return new ChangeSetPlan(from.source(), from.snapshot(), to.snapshot(), mode,
                    membership.fingerprint(mode, from.source(), from.tenant(), from.snapshot(), to.snapshot()),
                    Instant.EPOCH, List.of(), Optional.of(membership));
        }

        @Override
        public ChangeProof verify(PinnedSource from, PinnedSource to, ChangeSetPlan plan) {
            plan.requirePinnedEndpoints(from, to);
            verifies++;
            return new ChangeProof(plan.source(), plan.fromSnapshot().snapshotToken(),
                    plan.toSnapshot().snapshotToken(), plan.mode(), "proof-1", "v1",
                    Instant.EPOCH, true);
        }

        @Override
        public void unpin(PinnedSource pinned) {
            unpins++;
        }
    }

    private static final class FakeConnector implements Connector {
        private final SourceProvider provider;

        private FakeConnector(SourceProvider provider) {
            this.provider = provider;
        }

        @Override
        public Optional<SourceProvider> getMaterializationSourceProvider() {
            return Optional.of(provider);
        }

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectorSplitManager getSplitManager() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectorPageSinkProvider getPageSinkProvider() {
            throw new UnsupportedOperationException();
        }
    }

    private static final class EmptyStore implements CatalogDeploymentRepository {
        @Override
        public java.util.Optional<org.pangrova.metadata.api.catalog.CatalogDescriptor>
                findCatalogDescriptorRevision(String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        @Override
        public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
        }

        @Override
        public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            return Optional.empty();
        }

        @Override
        public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) { throw new UnsupportedOperationException("Read-only catalog fixture"); }

        @Override
        public List<CatalogDescriptor> listAllCatalogDescriptors() {
            return List.of();
        }

    }
}
