package org.pangrova.coordinator.materialization;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.materialization.CommitEvidence;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.PhysicalIdentity;
import org.pangrova.materialization.api.domain.OutputSchema;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits.GenerationOutput;
import org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

class CoordinatorGenerationOutputRetentionTest {
    private static final PhysicalTableRef PHYSICAL = new PhysicalTableRef(
            "lake", InternalNamespace.SCHEMA_NAME, InternalNamespace.candidateTableName("a".repeat(32)));
    private static final SchemaTableName TABLE = new SchemaTableName(PHYSICAL.schema(), PHYSICAL.table());
    private static final QualifiedTableName NAME = new QualifiedTableName("lake", TABLE.schema(), TABLE.table());
    private static final PublishedMaterialization PUBLICATION = new PublishedMaterialization(
            new MaterializationId(new TenantId("tenant"), QualifiedName.parse("lake.raw.events")),
            MaterializationKind.DYNAMIC_TABLE, ObjectState.ACTIVE,
            new GenerationId(UUID.fromString("f8c6c2d1-7a3e-401a-913c-4d24641d4dc7")),
            PHYSICAL, 1, "SELECT id FROM lake.raw.source",
            new OutputSchema(List.of(new ColumnDefinition("id", "BIGINT", true, 0))),
            Set.of(), RefreshKind.FULL, new SourceVector(Map.of(), 1), Instant.EPOCH);
    private static final GenerationOutput CAPTURE = new GenerationOutput(
            UUID.fromString("7a6b190e-86a8-44c9-ae89-e39c8c688e92"), "lance", 41, "a".repeat(64), "b".repeat(64),
            Optional.empty());
    private static final TableIdentity ICEBERG = new TableIdentity("ICEBERG", UUID.randomUUID().toString(),
            "s3://bucket/generation", "c".repeat(64));

    @Test
    void plannerBindsTheCommittedHeldVersionAfterTheProviderAdvances() {
        var retained = new HeldOutput(Optional.of(new RetainedGenerationOutput.Selection(41, "version-41")));
        try (var fixture = new Fixture(Optional.of(retained))) {
            var selected = fixture.restore();
            assertThat(selected).isPresent();
            assertThat(fixture.planRead(selected).snapshotId()).hasValue(CAPTURE.version());
            assertThat(retained.receipt).isEqualTo(CAPTURE.receipt(PUBLICATION.generation(), PHYSICAL));
            assertThat(retained.verified.sourceIdentity()).isEqualTo("version-41");
            assertThat(fixture.metadata.bound).isEqualTo(List.of(41L));
        }
    }

    @Test
    void aKnownFormatOutputMissingItsHoldDoesNotBecomeAnOrdinaryRead() {
        try (var fixture = new Fixture(Optional.of(new HeldOutput(Optional.empty())))) {
            assertThatThrownBy(fixture::restore).isInstanceOf(MaterializationException.class)
                    .hasMessageContaining("Original generation hold is missing");
            assertThat(fixture.metadata.bound).isEmpty();
        }
    }

    @Test
    void anotherRetainedVersionCannotReplaceTheCommittedOutput() {
        var retained = new HeldOutput(Optional.of(new RetainedGenerationOutput.Selection(44, "version-44")));
        try (var fixture = new Fixture(Optional.of(retained))) {
            assertThatThrownBy(fixture::restore).isInstanceOf(MaterializationException.class)
                    .hasMessageContaining("Retained generation version differs from its committed output");
            assertThat(fixture.metadata.bound).isEmpty();
        }
    }

    @Test
    void aCatalogWithoutTheQualifiedContractKeepsItsOriginalPath() {
        try (var fixture = new Fixture(Optional.empty())) {
            var selected = fixture.restore();
            assertThat(selected).isEmpty();
            assertThat(fixture.planRead(selected).snapshotId()).hasValue(44);
            assertThat(fixture.metadata.bound).containsExactly(44L);
        }
    }

    @Test
    void checksExactLiveReceiptBeforeDropAndReleasesOnlyAfterDrop() {
        var owner = new HeldOutput(Optional.of(new RetainedGenerationOutput.Selection(41, "version-41")));
        try (var fixture = new Fixture(Optional.of(owner))) {
            fixture.metadata.live = 41;
            fixture.retire(CAPTURE);
            assertThat(owner.trace).containsExactly("restore", "verify", "drop", "release");
            assertThat(fixture.metadata.dropped).containsExactly(41L);
        }
    }

    @Test
    void automaticRetirementRequiresMetadataOptInWithOrWithoutReadRetention() {
        var owner = new HeldOutput(Optional.of(new RetainedGenerationOutput.Selection(41, "version-41")));
        var paimon = new GenerationOutput(CAPTURE.attemptId(), "paimon", CAPTURE.version(),
                CAPTURE.fingerprint(), CAPTURE.manifestSha256(), Optional.empty());
        for (var retention : List.of(Optional.<RetainedGenerationOutput>empty(),
                Optional.<RetainedGenerationOutput>of(owner))) {
            try (var fixture = new Fixture(retention, "paimon")) {
                fixture.metadata.automaticRetirement = false;
                fixture.metadata.live = 41;
                assertThatThrownBy(() -> fixture.retire(paimon)).isInstanceOf(MaterializationException.class)
                        .hasMessageContaining("does not support automatic materialization physical retirement");
                assertThat(fixture.metadata.bound).isEmpty();
                assertThat(fixture.metadata.dropped).isEmpty();
            }
        }
        assertThat(owner.trace).isEmpty();
    }

    @Test
    void preservesReplacementsEvenWhenTheirNumericVersionMatches() {
        var owner = new HeldOutput(Optional.of(new RetainedGenerationOutput.Selection(41, "version-41")));
        try (var fixture = new Fixture(Optional.of(owner))) {
            fixture.metadata.live = 41;
            fixture.metadata.identityPrefix = "replacement-";
            assertThatThrownBy(() -> fixture.retire(CAPTURE)).isInstanceOf(MaterializationException.class);
            assertThat(owner.trace).containsExactly("restore");
            assertThat(fixture.metadata.dropped).isEmpty();
            var wrongConnector = new GenerationOutput(CAPTURE.attemptId(), "iceberg", CAPTURE.version(),
                    CAPTURE.fingerprint(), CAPTURE.manifestSha256(), Optional.empty());
            assertThatThrownBy(() -> fixture.retire(wrongConnector)).isInstanceOf(MaterializationException.class);
            assertThat(owner.trace).containsExactly("restore");
            assertThat(fixture.metadata.dropped).isEmpty();
        }
    }

    @Test
    void missingRetainedHeadRequiresOriginalRetirementAcknowledgement() {
        var owner = new HeldOutput(Optional.of(new RetainedGenerationOutput.Selection(41, "version-41")));
        try (var fixture = new Fixture(Optional.of(owner))) {
            fixture.metadata.live = null;
            assertThatThrownBy(() -> fixture.retire(CAPTURE)).isInstanceOf(MaterializationException.class);
            assertThat(owner.trace).containsExactly("finish");
            assertThat(fixture.metadata.dropped).isEmpty();
        }
        var absent = new HeldOutput(Optional.empty());
        try (var fixture = new Fixture(Optional.of(absent))) {
            fixture.metadata.live = null;
            assertThatThrownBy(() -> fixture.retire(CAPTURE)).isInstanceOf(MaterializationException.class);
            assertThat(absent.trace).containsExactly("finish");
            assertThat(fixture.metadata.dropped).isEmpty();
        }
    }

    @Test
    void missingRetainedHeadUsesOnlyOriginalOwnerAcknowledgement() {
        var owner = new HeldOutput(Optional.empty());
        owner.retirementAcknowledged = true;
        try (var fixture = new Fixture(Optional.of(owner))) {
            fixture.metadata.live = null;
            fixture.retire(CAPTURE);
            assertThat(owner.trace).containsExactly("finish");
            assertThat(fixture.metadata.dropped).isEmpty();
        }
    }

    @Test
    void ordinaryRetirementRequiresTheCurrentSnapshotAndAnActualHandle() {
        try (var fixture = new Fixture(Optional.empty(), "iceberg")) {
            var output = fixture.ordinaryOutput();
            assertThatThrownBy(() -> fixture.retire(output)).isInstanceOf(MaterializationException.class);
            assertThat(fixture.metadata.bound).containsExactly(44L);
            fixture.metadata.live = null;
            assertThatThrownBy(() -> fixture.retire(output)).isInstanceOf(MaterializationException.class)
                    .hasMessageContaining("no retirement receipt");
            assertThat(fixture.metadata.dropped).isEmpty();
            fixture.metadata.live = 41;
            assertThatThrownBy(() -> fixture.retire(output)).isInstanceOf(MaterializationException.class)
                    .hasMessageContaining("registration is missing");
            assertThat(fixture.metadata.dropped).isEmpty();
            var descriptor = fixture.catalog.getCatalog("lake").getDescriptor();
            fixture.catalog.tableControl().registrations().registerCreatedFromConnector(
                    fixture.metadata, fixture.session(), "lake", PHYSICAL.schema(), PHYSICAL.table(), "reader",
                    new org.pangrova.table.api.identity.CatalogDeploymentIdentity(
                            descriptor.incarnationId(), descriptor.revision())).orElseThrow();
            assertThatThrownBy(() -> fixture.retire(output, Instant.EPOCH))
                    .isInstanceOf(MaterializationException.class)
                    .hasMessageContaining("original managed CREATE");
            assertThat(fixture.metadata.dropped).isEmpty();
            fixture.retire(output);
            assertThat(fixture.metadata.dropped).containsExactly(41L);
        }
    }

    @Test
    void sameVersionCannotReplaceTheAdmittedPhysicalTableOrDeployment() {
        try (var fixture = new Fixture(Optional.empty(), "iceberg")) {
            fixture.metadata.live = 41;
            var output = fixture.ordinaryOutput();
            assertThatThrownBy(() -> fixture.retire(ordinary(Optional.empty())))
                    .isInstanceOf(MaterializationException.class);
            var original = output.physicalIdentity().orElseThrow();
            var other = new PhysicalIdentity("d".repeat(64), original.tableUuid(),
                    original.location(), original.schemaSha256());
            assertThatThrownBy(() -> fixture.retire(ordinary(Optional.of(other))))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("deployment");
            for (var drift : List.of(
                    new TableIdentity("ICEBERG", UUID.randomUUID().toString(), ICEBERG.location(), "c".repeat(64)),
                    new TableIdentity("ICEBERG", ICEBERG.formatTableUuid(), "s3://bucket/replaced", "c".repeat(64)),
                    new TableIdentity("ICEBERG", ICEBERG.formatTableUuid(), ICEBERG.location(), "a".repeat(64)))) {
                fixture.metadata.current = drift;
                assertThatThrownBy(() -> fixture.retire(output)).isInstanceOf(MaterializationException.class);
                fixture.metadata.current = ICEBERG;
                fixture.metadata.selected = drift;
                assertThatThrownBy(() -> fixture.retire(output)).isInstanceOf(MaterializationException.class);
                fixture.metadata.selected = ICEBERG;
            }
            fixture.metadata.current = null;
            assertThatThrownBy(() -> fixture.retire(output)).isInstanceOf(MaterializationException.class);
            fixture.metadata.current = ICEBERG;
            fixture.metadata.selected = null;
            assertThatThrownBy(() -> fixture.retire(output)).isInstanceOf(MaterializationException.class);
            assertThat(fixture.metadata.dropped).isEmpty();
        }
    }

    private static GenerationOutput ordinary(Optional<PhysicalIdentity> identity) {
        return new GenerationOutput(CAPTURE.attemptId(), "iceberg", CAPTURE.version(),
                CAPTURE.fingerprint(), CAPTURE.manifestSha256(), identity);
    }

    private static final class Fixture implements AutoCloseable {
        private final TestConnectorQuery query = new TestConnectorQuery("generation-reader", "reader", "tenant",
                Map.of("catalog", "lake", "schema", "raw"));
        private final VersionedMetadata metadata;
        private final CatalogRegistry catalog;

        private Fixture(Optional<RetainedGenerationOutput> retention) {
            this(retention, "lance");
        }

        private Fixture(Optional<RetainedGenerationOutput> retention, String connector) {
            metadata = new VersionedMetadata(retention);
            if ("iceberg".equals(connector)) {
                metadata.current = ICEBERG;
                metadata.selected = ICEBERG;
            }
            catalog = new CatalogRegistry(memoryTableStores(), new CatalogDeclaration(),
                    descriptor -> new ConnectorCatalogHandle(descriptor, new ReadConnector(metadata)), null, null);
            catalog.register(new CatalogDescriptor("lake", CatalogType.CONNECTOR, connector,
                    CatalogState.ACTIVE, Map.of(), "", Set.of("tenant")));
        }

        GenerationOutput ordinaryOutput() {
            var deployment = RetainedCatalogDeployment.open(catalog, PHYSICAL.catalog(), "tenant");
            return ordinary(Optional.of(new PhysicalIdentity(deployment.fingerprint(),
                    UUID.fromString(ICEBERG.formatTableUuid()), ICEBERG.location(), ICEBERG.schemaFingerprint())));
        }

        void retire(GenerationOutput output) {
            retire(output, Instant.now());
        }

        void retire(GenerationOutput output, Instant committedAt) {
            var generation = Generation.candidate(PUBLICATION.generation(), PUBLICATION.object(),
                    new IncarnationId(UUID.randomUUID()), 1, new AttemptId(output.attemptId()), Optional.empty(),
                    PHYSICAL, RefreshKind.FULL, new SourceVector(Map.of(), 1), Instant.EPOCH)
                    .commit(new CommitEvidence(output.connectorId(), output.fingerprint(), output.manifestSha256(),
                            "fixture", committedAt), committedAt)
                    .publish(committedAt).retire();
            new CoordinatorGenerationOutputRetention(catalog).retire(generation, output);
        }

        ConnectorSession session() {
            return query.session("lake", "raw");
        }

        Optional<CoordinatorGenerationOutputRetention.ReadSelection> restore() {
            try (var operation = query.authority().enterOperation()) {
                return new CoordinatorGenerationOutputRetention(catalog).restore(PUBLICATION, CAPTURE, session());
            }
        }

        ConnectorReadSelection planRead(Optional<CoordinatorGenerationOutputRetention.ReadSelection> selected) {
            var resolver = new PlanningReadBindingResolver(catalog, session(), catalog.tableStatistics(),
                    key -> key.equals(NAME)
                            ? selected.map(CoordinatorGenerationOutputRetention.ReadSelection::publication)
                            : Optional.empty());
            return resolver.resolve(NAME.catalog(), NAME.schema(), NAME.table()).orElseThrow();
        }

        @Override public void close() {
            query.seal();
            query.authority().cleanupMetadata().requireSuccess();
            query.retire();
            catalog.shutdown();
        }
    }

    private static final class HeldOutput implements RetainedGenerationOutput {
        private final Optional<Selection> original;
        private Receipt receipt;
        private final List<String> trace = new java.util.ArrayList<>();
        private ConnectorReadSelection verified;
        private boolean retirementAcknowledged;

        private HeldOutput(Optional<Selection> original) {
            this.original = original;
        }

        @Override public Optional<Selection> restore(Receipt request) {
            trace.add("restore");
            receipt = request;
            return original;
        }

        @Override public void requireSelection(Receipt request, ConnectorReadSelection selected) {
            assertThat(request).isEqualTo(receipt);
            trace.add("verify");
            verified = selected;
        }

        @Override public boolean finishRetirementWithoutHead(Receipt request) {
            assertThat(request).isEqualTo(CAPTURE.receipt(PUBLICATION.generation(), PHYSICAL));
            trace.add("finish");
            return retirementAcknowledged;
        }

        @Override public void acquire(Receipt request) { throw new UnsupportedOperationException(); }
        @Override public void release(Receipt request) {
            assertThat(request).isEqualTo(receipt);
            trace.add("release");
        }
    }

    private record Version(long snapshot) implements ConnectorTableHandle {
        @Override public Version withTimeTravelSnapshot(String version) {
            return new Version(Long.parseLong(version));
        }
    }

    private static final class VersionedMetadata implements ConnectorMetadata {
        private final Optional<RetainedGenerationOutput> retention;
        private final List<Long> bound = new java.util.ArrayList<>();
        private final List<Long> dropped = new java.util.ArrayList<>();
        private boolean automaticRetirement = true;

        @Override public boolean supportsAutomaticMaterializationRetirement() {
            return automaticRetirement;
        }

        private TableIdentity current;
        private TableIdentity selected;
        private Integer live = 44;
        private String identityPrefix = "version-";

        private VersionedMetadata(Optional<RetainedGenerationOutput> retention) {
            this.retention = retention;
        }

        @Override public Optional<RetainedGenerationOutput> generationOutputRetention(ConnectorSession session) {
            return retention;
        }

        @Override public Optional<TableIdentity> getTableIdentity(
                ConnectorSession session, ConnectorTableHandle handle) {
            return Optional.ofNullable(current);
        }

        @Override public ConnectorReadSelection bindRead(ConnectorSession session, ConnectorTableHandle handle) {
            long version = ((Version) handle).snapshot();
            bound.add(version);
            var declaration = getTableMetadata(session, handle);
            var schema = Optional.ofNullable(selected).map(identity -> new ConnectorReadSchemaIdentity(
                    identity, "iceberg.table-fields.v1", declaration.typedColumns(),
                    org.pangrova.connector.api.enums.FieldIdStability.NON_REUSABLE_NAMESPACE));
            return new ConnectorReadSelection(handle, new ConnectorTableReadMetadata(
                    declaration, TableDeclarationEvidence.EXACT),
                    TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(version),
                    identityPrefix + version, schema, Optional.empty(), Optional.empty());
        }

        @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName table) {
            return table.equals(TABLE) && live != null ? new Version(live) : null;
        }

        @Override public void retireMaterializationOutput(ConnectorSession session, ConnectorTableHandle handle,
                TableIdentity allocation, OptionalLong snapshot) {
            assertThat(allocation).isEqualTo(ICEBERG);
            assertThat(snapshot).hasValue(CAPTURE.version());
            dropped.add(((Version) handle).snapshot());
        }

        @Override public void dropTable(ConnectorSession session, ConnectorTableHandle handle) {
            assertThat(retention).isPresent();
            dropped.add(((Version) handle).snapshot());
            retention.filter(HeldOutput.class::isInstance).map(HeldOutput.class::cast)
                    .ifPresent(owner -> owner.trace.add("drop"));
        }

        @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
            var fields = selected == null ? List.<ConnectorTableMetadata.Column>of()
                    : List.of(new ConnectorTableMetadata.Column("id", org.pangrova.types.enums.PangrovaType.BIGINT,
                            java.util.OptionalInt.of(1)));
            return new ConnectorTableMetadata(TABLE, List.of("id"), fields, Map.of());
        }

        @Override public Map<String, ColumnHandle> getColumnHandles(
                ConnectorSession session, ConnectorTableHandle table) { return Map.of(); }
        @Override public TableStatistics getTableStatistics(
                ConnectorSession session, ConnectorTableHandle table) { return TableStatistics.UNKNOWN; }
        @Override public List<String> listSchemaNames(ConnectorSession session) { return List.of(TABLE.schema()); }
        @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
            return List.of(TABLE);
        }
        @Override public void createSchema(ConnectorSession session, String name, Map<String, String> properties) {
            throw new UnsupportedOperationException();
        }
        @Override public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String name) {
            return Optional.empty();
        }
    }

    private record ReadConnector(ConnectorMetadata metadata) implements Connector {
        @Override public ConnectorMetadata getMetadata(ConnectorSession session) { return metadata; }
        @Override public ConnectorSplitManager getSplitManager() { throw new UnsupportedOperationException(); }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() { throw new UnsupportedOperationException(); }
    }

    private static final class CatalogDeclaration implements CatalogDeploymentRepository {
        private CatalogDescriptor current;

        @Override public void saveCatalogDescriptor(CatalogDescriptor descriptor) { current = descriptor; }
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            return Optional.ofNullable(current).filter(descriptor -> descriptor.name().equals(name));
        }
        @Override public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
                String name, String incarnation, long revision) {
            return getCatalogDescriptor(name).filter(descriptor ->
                    descriptor.incarnationId().equals(incarnation) && descriptor.revision() == revision);
        }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
            throw new UnsupportedOperationException();
        }
        @Override public List<CatalogDescriptor> listAllCatalogDescriptors() { return List.of(current); }
    }
}
