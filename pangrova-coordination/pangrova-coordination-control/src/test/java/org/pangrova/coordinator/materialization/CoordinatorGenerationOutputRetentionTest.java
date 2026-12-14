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
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.MaterializationId;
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
            UUID.fromString("7a6b190e-86a8-44c9-ae89-e39c8c688e92"), "lance", 41, "a".repeat(64), "b".repeat(64));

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

    private static final class Fixture implements AutoCloseable {
        private final TestConnectorQuery query = new TestConnectorQuery("generation-reader", "reader", "tenant",
                Map.of("catalog", "lake", "schema", "raw"));
        private final VersionedMetadata metadata;
        private final CatalogRegistry catalog;

        private Fixture(Optional<RetainedGenerationOutput> retention) {
            metadata = new VersionedMetadata(retention);
            catalog = new CatalogRegistry(memoryTableStores(), new CatalogDeclaration(),
                    descriptor -> new ConnectorCatalogHandle(descriptor, new ReadConnector(metadata)), null, null);
            catalog.register(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance",
                    CatalogState.ACTIVE, Map.of(), "", Set.of("tenant")));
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
        private ConnectorReadSelection verified;

        private HeldOutput(Optional<Selection> original) {
            this.original = original;
        }

        @Override public Optional<Selection> restore(Receipt request) {
            receipt = request;
            return original;
        }

        @Override public void requireSelection(Receipt request, ConnectorReadSelection selected) {
            assertThat(request).isEqualTo(receipt);
            verified = selected;
        }

        @Override public void acquire(Receipt request) { throw new UnsupportedOperationException(); }
        @Override public void release(Receipt request) { throw new UnsupportedOperationException(); }
    }

    private record Version(long snapshot) implements ConnectorTableHandle {
        @Override public Version withTimeTravelSnapshot(String version) {
            return new Version(Long.parseLong(version));
        }
    }

    private static final class VersionedMetadata implements ConnectorMetadata {
        private final Optional<RetainedGenerationOutput> retention;
        private final List<Long> bound = new java.util.ArrayList<>();

        private VersionedMetadata(Optional<RetainedGenerationOutput> retention) {
            this.retention = retention;
        }

        @Override public Optional<RetainedGenerationOutput> generationOutputRetention(ConnectorSession session) {
            return retention;
        }

        @Override public ConnectorReadSelection bindRead(ConnectorSession session, ConnectorTableHandle handle) {
            long version = ((Version) handle).snapshot();
            bound.add(version);
            return new ConnectorReadSelection(handle, new ConnectorTableReadMetadata(
                    getTableMetadata(session, handle), TableDeclarationEvidence.EXACT),
                    TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(version), "version-" + version,
                    Optional.empty(), Optional.empty(), Optional.empty());
        }

        @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName table) {
            return table.equals(TABLE) ? new Version(44) : null;
        }

        @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
            return new ConnectorTableMetadata(TABLE, List.of("id"), List.of(), Map.of());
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
