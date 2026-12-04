package org.pangrova.coordinator.query.execution.dispatch;

import org.pangrova.planner.enums.PlannedDmlOperation;
import org.pangrova.query.dispatch.StatementResult;

import java.util.List;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.coordinator.query.execution.dispatch.DeleteDispatchFixture.Fixture;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.object.TableMetadata;
import org.pangrova.metadata.api.schema.SchemaChange;
import org.pangrova.metadata.api.resolution.MetadataService;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.api.resolution.ResolvedTable;
import org.pangrova.planner.analysis.DmlWriteTarget;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.query.execution.dispatch.DeleteDispatchFixture.CATALOG;
import static org.pangrova.coordinator.query.execution.dispatch.DeleteDispatchFixture.SCHEMA;
import static org.pangrova.coordinator.query.execution.dispatch.DeleteDispatchFixture.TABLE_NAME;
import static org.pangrova.coordinator.query.execution.dispatch.DeleteDispatchFixture.assertDmlResult;
import static org.pangrova.coordinator.query.execution.dispatch.DeleteDispatchFixture.deleteAll;

/** Compiles the original DELETE AST through the domain-facing planner and canonical protocol. */
class PlanExecutionFactoryDeleteCompilationTest {

    @ParameterizedTest(name = "empty survivor compilation, partitioned={0}")
    @ValueSource(booleans = {false, true})
    void deleteAllCompilesAsProtectedDeleteWithEmptySurvivors(boolean partitioned) {
        var fixture = new Fixture(partitioned);
        fixture.metadata.deleteFailure = new UnsupportedOperationException("Metadata DELETE is unsupported");
        SqlCompiler compiler = buildCompiler(fixture);
        fixture.onDispatch = statement -> {
            PlannedQuery write = compiler.compileStatementToPlannedQuery(statement);
            var connectorSession = org.pangrova.coordinator.query.session.SessionContextConverter.toConnectorSession(
                    fixture.session, CATALOG, SCHEMA);
            var actual = fixture.metadata.getTableMetadata(connectorSession,
                    fixture.metadata.getTableHandle(connectorSession, DeleteDispatchFixture.TABLE));
            var definitions = org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.decode(actual.properties());
            assertThat(write.dmlWriteTarget()).contains(
                    new DmlWriteTarget(TABLE_NAME.parts(), PlannedDmlOperation.DELETE,
                            java.util.Optional.of(org.pangrova.connector.api.commit.WriteDeclarationSnapshot.capture(
                                    new org.pangrova.connector.api.metadata.table.QualifiedTableName(CATALOG, SCHEMA,
                                            DeleteDispatchFixture.TABLE.table()),
                                    actual, definitions.toByteArray(), false))));
            try {
                var proto = io.substrait.proto.Plan.parseFrom(write.serializeValidated(compiler));
                var input = proto.getRelations(0).getRoot().getInput();
                assertThat(input.hasFilter()).isTrue();
                assertThat(input.getFilter().getCondition().hasLiteral()).isTrue();
                assertThat(input.getFilter().getCondition().getLiteral().getBoolean()).isFalse();
            } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
                throw new AssertionError("DELETE must serialize to the canonical protocol", failure);
            }
        };

        StatementResult result = fixture.execute(deleteAll());

        assertDmlResult(result);
        fixture.assertNativePending("dispatch");
    }

    static SqlCompiler buildCompiler(Fixture fixture) {
        var schemaBuilder = new MetadataSchemaBuilder(new DeleteSchemaListing(), fixture.registry);
        return new SqlCompiler(new PangrovaPlanner(schemaBuilder.buildRootSchema(
                org.pangrova.coordinator.metadata.MetadataPlanningTestSessions.session())),
                new SubstraitConverter(), new SubstraitPlanSerializer());
    }

    /** Only catalog/schema listing is allowed while building the real planner schema. */
    private static final class DeleteSchemaListing implements MetadataService {
        @Override
        public java.util.Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            throw new UnsupportedOperationException("Fixture does not provide catalog deployments");
        }

        @Override
        public java.util.Optional<CatalogDescriptor> findCatalogDescriptorRevision(
                String name, String incarnation, long revision) {
            throw new UnsupportedOperationException("Fixture does not provide deployment history");
        }

        @Override
        public List<String> listCatalogs(MetadataSessionContext session) {
            return List.of(CATALOG);
        }

        @Override
        public List<String> listDurableCatalogs(MetadataSessionContext session) {
            return List.of(CATALOG);
        }

        @Override
        public List<String> listSchemas(MetadataSessionContext session, String catalogName) {
            assertThat(catalogName).isEqualTo(CATALOG);
            return List.of(SCHEMA);
        }

        @Override
        public List<org.pangrova.connector.api.metadata.table.SchemaTableName> listTables(
                MetadataSessionContext session, String catalogName, String schemaName) {
            throw new AssertionError("DELETE compilation must not list tables");
        }

        @Override
        public void createSchema(MetadataSessionContext session, String catalogName, String schemaName,
                java.util.Map<String, String> properties) {
            throw new AssertionError("DELETE compilation must not create schemas");
        }

        @Override
        public void dropSchema(MetadataSessionContext session, String catalogName, String schemaName) {
            throw new AssertionError("DELETE compilation must not drop schemas");
        }

        @Override
        public java.util.Optional<java.util.Map<String, String>> schemaProperties(
                MetadataSessionContext session, String catalogName, String schemaName) {
            if (!listSchemas(session, catalogName).contains(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            return java.util.Optional.empty();
        }

        @Override
        public org.pangrova.connector.api.metadata.SchemaPropertyMutation alterSchemaProperties(
                MetadataSessionContext session, String catalogName, String schemaName,
                java.util.Map<String, String> updates, List<String> removals) {
            throw new AssertionError("DELETE compilation must not alter schema properties");
        }

        @Override
        public org.pangrova.metadata.api.resolution.CatalogPropertyMutation alterCatalogProperties(
                MetadataSessionContext session, String catalogName,
                java.util.Map<String, String> updates, List<String> removals) {
            throw new AssertionError("DELETE compilation must not alter catalog properties");
        }

        @Override
        public void createCatalog(MetadataSessionContext session, CatalogDescriptor descriptor) {
            throw new AssertionError("DELETE compilation must not create catalogs");
        }

        @Override
        public void dropCatalog(MetadataSessionContext session, String catalogName, boolean cascade) {
            throw new AssertionError("DELETE compilation must not drop catalogs");
        }

        @Override
        public ResolvedTable resolveTable(MetadataSessionContext session, QualifiedTableRef tableRef) {
            throw new AssertionError("Table schemas must be resolved through the guarded connector");
        }

        @Override
        public void createTable(MetadataSessionContext session, QualifiedTableRef tableRef, TableMetadata metadata) {
            throw new AssertionError("DELETE compilation must not create tables");
        }

        @Override
        public void dropTable(MetadataSessionContext session, QualifiedTableRef tableRef) {
            throw new AssertionError("DELETE compilation must not drop tables");
        }

        @Override
        public void alterTable(MetadataSessionContext session, QualifiedTableRef tableRef, List<SchemaChange> changes) {
            throw new AssertionError("DELETE compilation must not alter tables");
        }

        @Override
        public void beginQuery(org.pangrova.metadata.api.session.MetadataSessionContext context) {
            String queryId = context.queryId();
            throw new AssertionError("Compilation must not begin a metadata transaction");
        }

        @Override
        public void cleanupQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) {
            String queryId = authority.queryId();
            throw new AssertionError("Compilation must not end a metadata transaction");
        }
    }
}
