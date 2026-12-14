package org.pangrova.coordinator.metadata;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.materialization.CoordinatorMaterializationPlanner;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.coordinator.testinfra.DynamicTablePublicationFixtures;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.PlanningRequest;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.coordinator.materialization.MaterializationSourceReadAdmission;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.security.mask.InMemoryEnrichedColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Real SDK and Calcite selection: an empty source is not an implicit unversioned Native CTAS scan. */
class EmptyMaterializationSourceSdkIntegrationTest {
    private static final String SQL = "SELECT id FROM lake.db.events";
    private static final Map<String, String> PROPERTIES = Map.of("catalog", "lake", "schema", "db");
    private static final TenantId TENANT = new TenantId("tenant");
    private static final UserIdentity READER = new UserIdentity("reader", Set.of(), Map.of(), Instant.EPOCH);
    @TempDir Path warehouse;

    @Test
    void materializationRequiresTheSameEmptySelectionAcrossTheFirstCommit() throws Exception {
        try (var sdk = open()) {
            sdk.createNamespace(Namespace.of("db"));
            Table table = sdk.createTable(TableIdentifier.of("db", "events"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var registry = new CatalogRegistry(memoryTableStores(), new MetadataBootstrapTest.InMemoryCatalogDeployments(),
                    descriptor -> new ConnectorCatalogHandle(descriptor, new IcebergConnector(descriptor.name(), open())),
                    null, null);
            try {
                registry.register(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                        Map.of("type", "hadoop", "warehouse", warehouse.toString()), "", Set.of(TENANT.value())));
                var metadata = new CatalogMetadata(registry, null, null, null);
                var authority = authority();
                String originalIdentity;
                var lifetime = lifetime();
                metadata.beginQuery(lifetime.metadataSession());
                try {
                    var actor = actor(lifetime);
                    var compiler = compiler(metadata, registry, actor);
                    var planned = compiler.compileDefinitionQuery(SQL);
                    var binding = planned.splitSources().get(0).readBinding().orElseThrow();
                    assertThat(binding.state()).isEqualTo(ReadSnapshotState.EMPTY);
                    originalIdentity = binding.sourceIdentity();
                    assertThat(binding.statistics().rowCount()).isZero();
                    var planner = new CoordinatorMaterializationPlanner(compiler, actor, registry,
                            new DynamicTablePublicationFixtures.InMemoryCatalog(), TENANT, authority);
                    for (MaterializationKind kind : MaterializationKind.values()) {
                        var vector = planner.plan(request(kind)).sourceVector();
                        assertThat(vector.snapshots().values()).singleElement().satisfies(snapshot ->
                                assertThat(snapshot.snapshotToken()).isEqualTo("empty:" + binding.sourceIdentity()));
                    }
                    var selection = new QuerySession.SourceSelection(Map.of(), Map.of(),
                            Map.of("lake.db.events", binding.sourceIdentity()));
                    var internal = actor.withInternalMaterializationExecution();
                    MaterializationSourceReadAdmission.verifyEmptySources(internal.withSourceSelection(selection), planned);
                    for (var changed : java.util.List.of(Map.of("lake.db.events", "different"),
                            Map.of("lake.db.other", binding.sourceIdentity()))) {
                        var invalid = internal.withSourceSelection(new QuerySession.SourceSelection(Map.of(), Map.of(), changed));
                        assertThatThrownBy(() -> MaterializationSourceReadAdmission.verifyEmptySources(invalid, planned))
                                .isInstanceOf(MaterializationException.class);
                    }
                    append(table);
                    assertThat(table.currentSnapshot()).isNotNull();
                    assertOrdinaryEmpty(registry, actor, planned);
                    assertThatThrownBy(() -> planner.plan(request(MaterializationKind.DYNAMIC_TABLE)))
                            .isInstanceOf(MaterializationException.class);
                } finally {
                    closeQuery(metadata, lifetime);
                }
                verifyNewNonemptySelection(registry, metadata, authority, table.currentSnapshot().snapshotId(),
                        originalIdentity);
            } finally {
                registry.shutdown();
            }
        }
    }

    private static void assertOrdinaryEmpty(CatalogRegistry registry, QuerySession actor, PlannedQuery planned) {
        var splits = SplitFetcher.fetchSplitsWithFilePaths(planned.splitSources(), registry, Map.of(),
                planned.queryOutputColumns(), actor, FileGranularity.WHOLE_OBJECT);
        assertThat(splits).isEmpty();
    }

    private static void verifyNewNonemptySelection(CatalogRegistry registry, CatalogMetadata metadata,
            DynamicRbacAccessControl authority, long snapshot, String originalIdentity) {
        var lifetime = lifetime();
        metadata.beginQuery(lifetime.metadataSession());
        try {
            var actor = actor(lifetime);
            var compiler = compiler(metadata, registry, actor);
            var rebound = compiler.compileDefinitionQuery(SQL);
            var internal = actor.withInternalMaterializationExecution().withSourceSelection(
                    new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of("lake.db.events", originalIdentity)));
            assertThatThrownBy(() -> MaterializationSourceReadAdmission.verifyEmptySources(internal, rebound))
                    .isInstanceOf(MaterializationException.class).hasMessageContaining("selection changed");
            var planner = new CoordinatorMaterializationPlanner(compiler, actor, registry,
                    new DynamicTablePublicationFixtures.InMemoryCatalog(), TENANT, authority);
            var planned = planner.plan(request(MaterializationKind.DYNAMIC_TABLE));
            assertThat(planned.sourceVector().snapshots().values()).singleElement().satisfies(selected -> {
                assertThat(selected.isEmptySource()).isFalse();
                assertThat(selected.snapshotToken()).isEqualTo(Long.toString(snapshot));
            });
        } finally {
            closeQuery(metadata, lifetime);
        }
    }

    private HadoopCatalog open() {
        var config = new Configuration();
        config.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        config.setBoolean("fs.file.impl.disable.cache", true);
        return new HadoopCatalog(config, warehouse.toString());
    }

    private static TestConnectorQuery lifetime() {
        return new TestConnectorQuery("empty-materialization-" + UUID.randomUUID(), READER.principal(),
                TENANT.value(), PROPERTIES);
    }

    private static QuerySession actor(TestConnectorQuery lifetime) {
        return new QuerySession(lifetime.authority().queryId(), PROPERTIES, READER, TENANT.value(), Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(lifetime.authority());
    }

    private static void closeQuery(CatalogMetadata metadata, TestConnectorQuery lifetime) {
        lifetime.seal();
        metadata.cleanupQuery(lifetime.authority());
        lifetime.retire();
    }

    private static SqlCompiler compiler(CatalogMetadata metadata, CatalogRegistry registry, QuerySession actor) {
        var session = SessionContextConverter.toConnectorSession(actor);
        var root = new MetadataSchemaBuilder(metadata, registry).buildRootSchema(session);
        return new SqlCompiler(new PangrovaPlanner(root, List.of("lake", "db")),
                new SubstraitConverter(), new SubstraitPlanSerializer()).forSession(session);
    }

    private static PlanningRequest request(MaterializationKind kind) {
        return new PlanningRequest(new MaterializationId(TENANT, QualifiedName.parse("lake.db.derived")), kind,
                org.pangrova.materialization.api.enums.RefreshMode.FULL,
                SQL, new Principal(READER.principal()), 1, PROPERTIES);
    }

    private static DynamicRbacAccessControl authority() {
        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of("reader-role"));
        roles.grantRoleToUser(UserRoleAssignment.of(READER.principal(), "reader-role"));
        var grant = PrivilegeGrant.of("reader-role", Privilege.SELECT, "TABLE", "lake", "db", "events", null);
        return new DynamicRbacAccessControl(new StaticGrantStore(List.of(grant)), roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new InMemoryEnrichedColumnMaskStore()));
    }

    private static void append(Table table) throws IOException {
        var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/first.parquet"))
                .schema(table.schema()).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", 7L);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
    }
}
