package org.pangrova.coordinator.query.execution;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.junit.jupiter.api.Test;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.coordinator.query.statement.StatementTestSessions;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Authorize and compile real SQL before testing the selected connector allocation boundary. */
class StableRowUpdateAdmissionTest {
    private static final String UPDATE = "UPDATE target_rows SET score = score + 1 WHERE id = 5";
    private static final String MERGE = "MERGE INTO target_rows t USING source_rows s ON t.id = s.id ";
    private static final String MATCH = "WHEN MATCHED THEN UPDATE SET score = s.score ";
    private static final String INSERT = "WHEN NOT MATCHED THEN INSERT (id, score) VALUES (s.id, s.score)";
    private static final String URI = "s3://test-bucket/table.lance";
    private static final List<String> COLUMNS = List.of("id", "score");
    private static final Version CURRENT = new Version(3);
    private static final ConnectorSession SESSION = StatementTestSessions.connector("test_cat", "default");
    private static final SchemaTableName NAME = new SchemaTableName("default", "target_rows");
    private final Metadata metadata = new Metadata();

    @Test
    void stableUpdateAndMixedMergeKeepTheirSqlActionsAndAllocateFromTheOriginalSnapshot() throws Exception {
        for (var sql : List.of(UPDATE, MERGE + MATCH, MERGE + MATCH + INSERT)) {
            var compiled = compile(sql);
            var context = compiled.context();
            var graph = compiled.plan().withIsolatedWriteInputs().fragmentForCluster(4);
            for (var stage : graph.stages()) {
                if (stage.taskType().equals("OUTPUT")) continue;
                var scan = stage.fragment().splitSources().get(0);
                boolean target = scan.tableName().equals(NAME.table());
                assertThat(scan.stableRowId()).isEqualTo(target);
                assertThat(scan.tableColumns()).isEqualTo(COLUMNS);
                var plan = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(
                        stage.fragment().toSubstraitBytes(context.compiler()));
                var fields = org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.physicalProjection(plan)
                        .requireHistorySource(scan.qualifiedName(), org.pangrova.protocol.v2.CatalogExecutionBinding
                                .newBuilder().setCatalogName(scan.catalogName()).build());
                assertThat(fields).isEqualTo(target ? List.of("id", "score", "$pangrova$stable_row_id") : COLUMNS);
            }
            var write = context.dmlWriteContext().orElseThrow();
            var mode = UPDATE.equals(sql) ? NativeWriteOperation.UPDATE : NativeWriteOperation.MERGE;
            assertThat(compiled.plan().usesStableRowUpdate()).isTrue();
            assertThat(write.writeMode()).isEqualTo(mode.name());
            var observed = write.policyObservation().orElseThrow();
            assertThat(observed.writePrivileges()).isEqualTo(sql.endsWith(INSERT)
                    ? Set.of(Privilege.UPDATE, Privilege.INSERT) : Set.of(Privilege.UPDATE));
            assertThat(observed.reads()).hasSize(UPDATE.equals(sql) ? 1 : 2).allSatisfy(permission ->
                    assertThat(permission.columns()).containsExactlyInAnyOrderElementsOf(COLUMNS));
            StableRowUpdateAdmission.requireStatement(write, context.compiler().parseToAst(sql));
            var admission = StableRowUpdateAdmission.bind(compiled.plan(), write, CURRENT, "tenant-a", metadata, SESSION);
            var output = admission.begin(metadata, SESSION);
            admission.requireAllocation(output);
            assertThat(output.writeMode()).isEqualTo(mode.name());
            assertThatThrownBy(() -> StableRowUpdateAdmission.requireAllocation(Optional.empty(), output))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> admission.requireAllocation(new Output(mode, publication("b"))))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("protected source");
            assertThatThrownBy(() -> admission.requireAllocation(new Output(NativeWriteOperation.OVERWRITE,
                    publication("a")))).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void insertOnlyMergeStaysOnAppendAndCannotClaimUpdateAuthority() {
        var compiled = compile(MERGE + INSERT);
        assertThat(compiled.plan().usesStableRowUpdate()).isFalse();
        var write = compiled.context().dmlWriteContext().orElseThrow();
        assertThat(write.writeMode()).isEqualTo("INSERT");
        assertThat(write.policyObservation().orElseThrow().writePrivileges()).containsExactly(Privilege.INSERT);
        assertThatThrownBy(() -> StableRowUpdateAdmission.requireStatement(write,
                compiled.context().compiler().parseToAst(MERGE + MATCH))).isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void cannotRebindProtectedRowsOrDropEitherActionOrSelectEvidence() {
        var compiled = compile(MERGE + MATCH + INSERT);
        var write = compiled.context().dmlWriteContext().orElseThrow();
        var observation = write.policyObservation().orElseThrow();
        assertThatThrownBy(() -> StableRowUpdateAdmission.requireStatement(write,
                compiled.context().compiler().parseToAst(MERGE + MATCH))).isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> StableRowUpdateAdmission.bind(compiled.plan(), write, new Version(4),
                "tenant-a", metadata, SESSION)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> StableRowUpdateAdmission.bind(compiled.plan(), write, CURRENT,
                "tenant-b", metadata, SESSION)).isInstanceOf(AccessDeniedException.class);
        var missing = new DmlWriteContext(write.targetTable(), write.writeMode(), List.of(), Optional.of(
                new WritePolicyObservation(List.of(), observation.writePrivileges(), observation.declaration())));
        assertThatThrownBy(() -> StableRowUpdateAdmission.bind(compiled.plan(), missing, CURRENT,
                "tenant-a", metadata, SESSION)).isInstanceOf(AccessDeniedException.class);
        var targetOnly = observation.reads().stream().filter(read -> read.table().equals(write.targetTable())).toList();
        var lostSource = new DmlWriteContext(write.targetTable(), write.writeMode(), List.of(), Optional.of(
                new WritePolicyObservation(targetOnly, observation.writePrivileges(), observation.declaration())));
        assertThatThrownBy(() -> StableRowUpdateAdmission.bind(compiled.plan(), lostSource, CURRENT,
                "tenant-a", metadata, SESSION)).isInstanceOf(AccessDeniedException.class);
        var overwrite = new DmlWriteContext(write.targetTable(), "OVERWRITE", List.of(), write.policyObservation());
        assertThatThrownBy(() -> StableRowUpdateAdmission.bind(compiled.plan(), overwrite, CURRENT,
                "tenant-a", metadata, SESSION)).isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void mergeCannotReevaluateAnUnversionedSourceAcrossItsTwoBranches() {
        var compiled = compile(MERGE + MATCH + INSERT, false);
        var write = compiled.context().dmlWriteContext().orElseThrow();
        assertThatThrownBy(() -> StableRowUpdateAdmission.bind(compiled.plan(), write, CURRENT,
                "tenant-a", metadata, SESSION)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("exact version of every input");
    }

    private static QueryPipelineExecutor.ProtectedDml compile(String sql) {
        return compile(sql, true);
    }

    private static QueryPipelineExecutor.ProtectedDml compile(String sql, boolean pinSource) {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.add("test_cat", new AbstractSchema()).add("default", new AbstractSchema());
        var actor = StatementTestSessions.context();
        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of("reader"));
        roles.grantRoleToUser(UserRoleAssignment.of(actor.userIdentity().principal(), "reader"));
        var grants = List.of("target_rows", "source_rows").stream().map(table -> {
            var read = selection(table, pinSource);
            schema.add(table, MetadataResolvedTable.fromReadBinding(() -> read));
            return PrivilegeGrant.of("reader", Privilege.SELECT, "TABLE", "test_cat", "default", table, null);
        }).toList();
        var auth = new DynamicRbacAccessControl(new StaticGrantStore(grants), roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore()));
        var compiler = new SqlCompiler(new PangrovaPlanner(root, List.of("test_cat", "default")),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var security = new SecurityPolicyApplier(compiler, new AccessControlEnforcer(auth),
                new ColumnMaskApplier(auth), new RowFilterApplier(auth));
        return QueryPipelineExecutor.compileProtectedDml(security, compiler, compiler.parseToAst(sql), actor);
    }

    private static ConnectorReadSelection selection(String table, boolean pinSource) {
        var metadata = new ConnectorTableMetadata(new SchemaTableName("default", table), COLUMNS,
                COLUMNS.stream().map(name -> new ConnectorTableMetadata.Column(name, PangrovaType.BIGINT)).toList(),
                Map.of());
        var version = NAME.table().equals(table) ? CURRENT : new Version(2);
        boolean pinned = pinSource || NAME.table().equals(table);
        return new ConnectorReadSelection(version,
                new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT), TableStatistics.UNKNOWN,
                pinned ? ReadSnapshotState.SNAPSHOT : ReadSnapshotState.UNVERSIONED,
                pinned ? OptionalLong.of(version.version()) : OptionalLong.empty(),
                "source-" + table, Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static AcceptedSourceSnapshot publication(String member) {
        var deployment = new SourceCatalogDeployment("test_cat", "incarnation", 1);
        var id = member.repeat(64);
        return new AcceptedSourceSnapshot(deployment, "tenant-a", "table-id", 1, URI, 3,
                "_pangrova/prepared/" + id + ".manifest", new byte[32], new byte[32], 100, "V2", id, 1, "c".repeat(64));
    }

    private record Version(long version) implements ConnectorTableHandle {
        @Override public boolean requiresStableRowIdentity() { return true; }
        @Override public boolean supportsStableRowUpdate() { return true; }
        @Override public Optional<TableIdentity> tableIdentity() {
            return Optional.of(new TableIdentity("LANCE", "table-id", URI, "0".repeat(64)));
        }
    }

    private record Output(NativeWriteOperation mode, AcceptedSourceSnapshot base) implements ConnectorOutputTableHandle {
        @Override public String writeMode() { return mode.name(); }
        @Override public OptionalLong writeBaseSnapshotId() { return OptionalLong.of(base.version()); }
        @Override public Optional<TableIdentity> tableIdentity() { return CURRENT.tableIdentity(); }
        @Override public Optional<SchemaTableName> targetTable() { return Optional.of(NAME); }
        @Override public Optional<AcceptedSourceSnapshot> acceptedWriteBaseSnapshot() { return Optional.of(base); }
        @Override public Optional<ExactObjectRevision> nativeDatasetFileBaseRevision() {
            return Optional.of(new ExactObjectRevision(StorageType.S3, base.exactRevisionScopeSha256(),
                    "table.lance/" + base.manifestRelativePath(), "version-1", base.manifestSize()));
        }
        @Override public Optional<NativeDatasetFileLimits> nativeDatasetFileLimits() {
            return Optional.of(new NativeDatasetFileLimits(1024, 256, 32));
        }
        @Override public Optional<NativeWriteAllocation> nativeWriteAllocation() {
            return Optional.of(new NativeWriteAllocation(URI, mode, base.version(), base.schemaSha256(),
                    "write-id", "stage/prefix", "generation", COLUMNS));
        }
    }

    private static final class Metadata implements ConnectorMetadata {
        @Override public Optional<AcceptedSourceSnapshot> retainedPublication(ConnectorSession session,
                ConnectorReadSelection selected) {
            assertThat(selected.handle()).isEqualTo(CURRENT);
            return Optional.of(publication("a"));
        }
        @Override public ConnectorOutputTableHandle beginUpdate(ConnectorSession session, ConnectorTableHandle table) {
            assertThat(table).isEqualTo(CURRENT);
            return new Output(NativeWriteOperation.UPDATE, publication("a"));
        }
        @Override public ConnectorOutputTableHandle beginMerge(ConnectorSession session, ConnectorTableHandle table) {
            assertThat(table).isEqualTo(CURRENT);
            return new Output(NativeWriteOperation.MERGE, publication("a"));
        }
        @Override public List<String> listSchemaNames(ConnectorSession session) { return List.of("default"); }
        @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
            return List.of(NAME);
        }
        @Override public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schema) {
            return Optional.empty();
        }
        @Override public void createSchema(ConnectorSession session, String schema, Map<String, String> properties) {
            throw new AssertionError();
        }
        @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName table) {
            return CURRENT;
        }
        @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
            return selection(NAME.table(), true).declaration().metadata();
        }
        @Override public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session,
                ConnectorTableHandle table) { return Map.of(); }
        @Override public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
            return TableStatistics.UNKNOWN;
        }
    }
}
