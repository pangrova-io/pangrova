package org.pangrova.coordinator.query.execution;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.RealtimeCdcTableInitialization;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.lance.LanceColumn;
import org.pangrova.connector.lance.LanceOutputHandle;
import org.pangrova.connector.lance.LanceOutputHandleCodec;
import org.pangrova.connector.lance.LanceTableHandle;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.build.type.RawSqlTypeParser;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.write.WriteAuthorityRequest;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Actual original DDL capture and scheduler write allocation, stopping before any Native dispatch. */
class RealtimeCreateWriteAdmissionTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "dbo", "events");
    private static final SchemaTableName NAME = new SchemaTableName(TABLE.schema(), TABLE.table());
    private static final Map<String, String> PROPERTIES = Map.of(CdcTargetKind.PROPERTY, "EVENT_TABLE");
    private static final String ORIGINAL = "360aed51-6edd-4956-872e-d1b12599e518";
    private static final String REPLACED = "0e067823-9412-4ed5-a678-3e1fe184a59d";

    @Test
    void originalCreatePinsTheActualEmptyLanceAllocationBeforeWriteContextPublication() {
        var fixture = new Fixture();

        fixture.engine.ensureWriteContextRegistered(fixture.session, fixture.original);

        var retained = fixture.tracker.peekWriteState(fixture.session.queryId());
        assertThat(retained).isNotNull();
        assertThat(retained.outputHandle().nativeDatasetFileSource().orElseThrow().tableId()).isEqualTo(ORIGINAL);
        assertThat(retained.outputHandle().nativeWriteAllocation().orElseThrow().writeId()).isEqualTo("v1-write");
        assertThat(fixture.metadata.inserts).isOne();
        var proof = DeferredAuthorizationScopeCodec.originalRealtimeCreate(retained.authorizationReceipt())
                .orElseThrow();
        assertThat(proof.executionId()).isEqualTo(fixture.session.queryId());
        assertThat(proof.tableId()).isEqualTo(ORIGINAL);
        assertThat(proof.principal()).isEqualTo("alice");
        assertThat(proof.sourceVersion()).isZero();
        var scope = DeferredAuthorizationScopeCodec.decode(retained.authorizationReceipt().authorizationScope());
        assertThat(scope.permissions()).singleElement()
                .satisfies(permission -> assertThat(permission.privilege()).isEqualTo(Privilege.INSERT));
    }

    @Test
    void onlyTheOriginalCreateOwnerCanBindItsWriteDeclaration() {
        var fixture = new Fixture();
        var admission = fixture.original.realtimeCreate().orElseThrow();
        var definition = admission.inputDefinition(fixture.session);
        assertThat(definition.executionId()).isEqualTo(fixture.session.queryId());
        assertThat(definition.tenant()).isEqualTo(fixture.session.tenantId());
        assertThat(definition.table()).isEqualTo(TABLE);
        var differentOwner = new Fixture().session;
        assertThat(differentOwner.queryId()).isEqualTo(fixture.session.queryId());
        assertThatThrownBy(() -> admission.inputDefinition(differentOwner))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("original admitted CREATE owner");
        assertThat(fixture.metadata.inserts).isZero();
    }

    @Test
    void normalRecreatedV0AllocationCannotBecomeTheOriginalCreateWriteContext() {
        var fixture = new Fixture();
        fixture.metadata.allocationTable = metadataHandle(REPLACED);

        assertThatThrownBy(() -> fixture.engine.ensureWriteContextRegistered(fixture.session, fixture.original))
                .hasRootCauseMessage("Realtime empty write allocation differs from its original definition");

        assertThat(fixture.metadata.inserts).isOne();
        assertThat(fixture.tracker.hasWriteContext(fixture.session.queryId())).isFalse();
    }

    private static final class Fixture {
        final EventMetadata metadata = new EventMetadata();
        final NativeWriteCommitTracker tracker = new NativeWriteCommitTracker();
        final QuerySchedulingEngine engine;
        final QuerySession session;
        final DmlWriteContext original;

        Fixture() {
            var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                    Map.of("warehouse", "s3://example-fixture/warehouse"), "", Set.of("tenant"));
            var connector = new Connector() {
                @Override public ConnectorMetadata getMetadata(ConnectorSession ignored) { return metadata; }
                @Override public ConnectorOutputHandleCodec getOutputHandleCodec() {
                    return new LanceOutputHandleCodec();
                }
                @Override public ConnectorSplitManager getSplitManager() {
                    throw new AssertionError("Write admission does not dispatch a Worker");
                }
                @Override public ConnectorPageSourceProvider getPageSourceProvider() {
                    throw new AssertionError("Empty write must not perform source I/O");
                }
            };
            var registry = new CatalogRegistry(memoryTableStores(), new LocalDeployments(),
                    ignored -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(descriptor);
            engine = new QuerySchedulingEngine(new QuerySchedulingEngine.SchedulingDependencies(
                    null, null, null, null, registry, null, 0), Fixture::receipt);
            engine.setWriteCommitTracker(tracker);
            session = new QuerySession("original-create", Map.of(),
                    new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH), "tenant",
                    Optional.of(new ConnectorQueryAuthority() {
                        @Override public String queryId() { return "original-create"; }
                        @Override public boolean isClosed() { return false; }
                        @Override public void requireDrained() {}
                        @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
                    }), new OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var columns = RealtimeCdcEventSchema.columns().stream().map(column ->
                    new CreateTableStatement.ColumnDefinition(column.name(),
                            RawSqlTypeParser.parse(column.type().name()), column.nullable(),
                            Optional.empty(), Optional.empty())).toList();
            var create = new CreateTableStatement(Identifier.of(TABLE.catalog(), TABLE.schema(), TABLE.table()),
                    columns, false, List.of("event_id"), List.of(), List.of(), false, Optional.empty(), PROPERTIES);
            var capture = new DdlExecutor(registry).executeRealtimeEventCreate(create,
                    new StatementExecutionContext(null, session.queryId(), session), Optional.empty()).orElseThrow();
            var definitions = GeneratedColumnMetadataCodec.decode(metadata.declaration.properties());
            var declaration = WriteDeclarationSnapshot.capture(TABLE, metadata.declaration, definitions.toByteArray(),
                    false);
            original = new DmlWriteContext(TABLE, "INSERT", List.of(), Optional.of(
                    new WritePolicyObservation(List.of(), Set.of(Privilege.INSERT), declaration)))
                    .withRealtimeCreate(capture);
        }

        private static org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt(
                WriteAuthorityRequest request) {
            var permission = new DeferredAuthorizationScope.TablePermission(request.table(), Set.of(),
                    Privilege.INSERT, AuthorizedReadMode.NONE, PolicySnapshot.empty());
            return DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                    List.of(permission), Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                            request.compiledDeclaration(), List.of()))));
        }
    }

    private static final class LocalDeployments implements CatalogDeploymentRepository {
        private CatalogDescriptor descriptor;

        @Override public void saveCatalogDescriptor(CatalogDescriptor value) { descriptor = value; }
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            return Optional.ofNullable(descriptor).filter(value -> value.name().equals(name));
        }
        @Override public Optional<CatalogDescriptor> findCatalogDescriptorRevision(String name, String incarnationId,
                long revision) {
            return getCatalogDescriptor(name).filter(value -> value.incarnationId().equals(incarnationId)
                    && value.revision() == revision);
        }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
            throw new AssertionError("Write admission does not drop a catalog");
        }
        @Override public List<CatalogDescriptor> listAllCatalogDescriptors() { return List.of(); }
    }

    private static final class EventMetadata implements ConnectorMetadata, RealtimeCdcTableInitialization {
        private LanceTableHandle created;
        private LanceTableHandle allocationTable;
        private ConnectorTableMetadata declaration;
        private int inserts;

        @Override public List<String> listSchemaNames(ConnectorSession session) { return List.of(TABLE.schema()); }
        @Override public boolean hasExactSchemaName(ConnectorSession session, String schema) {
            return TABLE.schema().equals(schema);
        }
        @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
            return created == null ? List.of() : List.of(NAME);
        }
        @Override public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schema) {
            return Optional.empty();
        }
        @Override public void createSchema(ConnectorSession session, String schema, Map<String, String> properties) {
            throw new AssertionError("Write admission does not create a schema");
        }

        @Override public ConnectorOutputTableHandle createTable(ConnectorSession session,
                ConnectorTableMetadata table) {
            declaration = table;
            created = metadataHandle(ORIGINAL);
            allocationTable = created;
            return allocate(created, "declaration");
        }

        @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
            return NAME.equals(name) ? created : null;
        }

        @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
            return declaration;
        }

        @Override public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session,
                ConnectorTableHandle table) { return Map.of(); }

        @Override public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
            return TableStatistics.UNKNOWN;
        }

        @Override public Optional<org.pangrova.connector.api.metadata.table.TableIdentity> getTableIdentity(
                ConnectorSession session, ConnectorTableHandle table) {
            return table.tableIdentity();
        }

        @Override public org.pangrova.connector.api.metadata.table.TableCapabilities getTableCapabilities(
                ConnectorSession session, ConnectorTableHandle table) {
            return LanceTableHandle.CAPABILITIES;
        }

        @Override public ConnectorOutputTableHandle beginInsert(ConnectorSession session,
                ConnectorTableHandle table) {
            throw new AssertionError("Qualified event CREATE may not fall back to ordinary INSERT");
        }

        @Override public ConnectorOutputTableHandle beginOriginalRealtimeEventInsert(ConnectorSession session,
                ConnectorTableHandle table, ConnectorOutputTableHandle original) {
            assertThat(original.nativeDatasetFileSource().orElseThrow().tableId()).isEqualTo(ORIGINAL);
            inserts++;
            return allocate(allocationTable, "v1-write");
        }

        @Override public long realtimeEventBaseVersion(ConnectorSession session, ConnectorTableHandle table) {
            return ((LanceTableHandle) table).version();
        }

        @Override public void initializeRealtimeEventTable(ConnectorSession session, ConnectorTableHandle table,
                byte[] scope) {
            throw new AssertionError("This fixture stops before Worker and v2 initialization");
        }
    }

    private static LanceTableHandle metadataHandle(String id) {
        var columns = RealtimeCdcEventSchema.columns().stream().map(column -> new LanceColumn(column.name(),
                column.type(), PangrovaTypeConverter.toType(column.type()).getTypeSignature())).toList();
        return new LanceTableHandle(TABLE.catalog(), "tenant", NAME, id, "s3://example-fixture/warehouse/" + id + ".lance",
                columns, PROPERTIES, new byte[32], 0, 1, 0);
    }

    private static LanceOutputHandle allocate(LanceTableHandle table, String id) {
        var allocation = new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.CREATE, 0,
                table.schemaFence(), id, "staging/" + id, "1", RealtimeCdcEventSchema.names());
        return new LanceOutputHandle(table, allocation, "INSERT", null, null, null,
                new NativeDatasetFileLimits(64 * 1024, 64 * 1024, 64 * 1024, 1));
    }
}
