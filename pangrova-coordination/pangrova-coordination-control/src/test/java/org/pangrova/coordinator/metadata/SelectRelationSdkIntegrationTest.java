package org.pangrova.coordinator.metadata;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.metadata.table.RelationName;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.parser.syntax.TimeTravelSqlClauses;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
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
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.SystemTableSplitDetail;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Actual Paimon SDK, typed SQL/Calcite, query-local selection and canonical split evidence. */
class SelectRelationSdkIntegrationTest {
    @TempDir Path warehouse;

    private static final QualifiedTableName ORDERS = new QualifiedTableName("lake", "db", "orders");
    private static final QualifiedTableName SNAPSHOTS =
            new QualifiedTableName("lake", "db", "orders$snapshots");

    @Test
    void typedMetadataAliasSharesOneSelectionThroughStatisticsAndSplitEncoding() throws Exception {
        try (var sdk = new FileSystemCatalog(new LocalFileIO(), new org.apache.paimon.fs.Path(warehouse.toString()))) {
            sdk.createDatabase("db", false);
            create(sdk, "orders", "id");
            create(sdk, "orders$snapshots", "literal_id");
            create(sdk, "orphan$snapshots", "orphan_id");

            var factory = new PluginConnectorHandleFactory(getClass().getClassLoader(),
                    new SecretResolverRegistry(), descriptor -> Optional.empty());
            var registry = new CatalogRegistry(memoryTableStores(), new MetadataBootstrapTest.InMemoryCatalogDeployments(),
                    factory, null, null);
            var metadataService = new CatalogMetadata(registry, null, null, null);
            registry.register(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon",
                    CatalogState.ACTIVE, Map.of("warehouse", warehouse.toString(), "cache-enabled", "false"),
                    "", Set.of()));
            var query = new TestConnectorQuery("typed-select");
            metadataService.beginQuery(query.metadataSession());
            try {
                var session = query.session("lake", "db");
                var owner = new PlanningReadBindingResolver(registry, session);
                var root = new MetadataSchemaBuilder(metadataService, registry).buildRootSchema(session, owner);
                var planner = new PangrovaPlanner(root, List.of("lake", "db"));
                assertThat(owner.resolve("lake", "db", "orders$snapshots")).isEmpty();
                assertThatThrownBy(() -> planner.planForPolicyApplication(
                        "SELECT * FROM lake.db.\"orders$snapshots\"")).hasMessageContaining("Quoted table names");

                var plan = planner.planForPolicyApplication(
                        "SELECT d.id AS data_id, m.snapshot_id AS sid FROM lake.db.orders d "
                                + "JOIN LAKE.DB.ORDERS$SNAPSHOTS m ON d.id = m.snapshot_id");
                assertThat(plan.preOptimizationColumnNames()).containsExactly("data_id", "sid");
                var prepared = org.pangrova.planner.analysis.PlanSplitSourceExtractor.prepare(plan.plan());
                prepared.requireCurrent();
                var sources = prepared.descriptors();
                assertThat(sources).hasSize(2);
                verifyTypedAuthorityAndDispatch(registry, query, session.getUser(), plan.toPlannedQuery(), sources);
                var system = verifySelectedSources(owner, planner, sources);

                var connector = registry.metadataForQuery("lake", session);
                var splitter = registry.getCatalog("lake").getSplitManager();
                var splitSource = splitter.getBoundSplits(null, session, connector, system, null,
                        Constraint.EMPTY, SplitPlanningBudget.standard());
                verifySnapshotSplit(splitSource);
                // A later physical adoption cannot inherit a previously observed metadata selection.
                var handle = connector.getPhysicalTableHandle(session, new SchemaTableName("db", "orders"));
                registry.tableControl().registrations().adopt("lake", "db", "orders", session.getUser(),
                        connector.getTableIdentity(session, handle), connector.observeVersion(session, handle));
                assertThatThrownBy(() -> owner.resolve("lake", "db", "orders$snapshots"))
                        .hasMessageContaining("ownership changed");
                assertThatThrownBy(prepared::requireCurrent).hasMessageContaining("ownership changed");

                // An independently compiled, now controlled read proves the physical UUID and location.
                var controlledOwner = new PlanningReadBindingResolver(registry, session);
                var controlledRoot = new MetadataSchemaBuilder(metadataService, registry)
                        .buildRootSchema(session, controlledOwner);
                var controlled = new PangrovaPlanner(controlledRoot, List.of("lake", "db"))
                        .planForPolicyApplication("SELECT snapshot_id FROM orders$snapshots").toPlannedQuery();
                var controlledRead = controlled.splitSources().get(0).readBinding().orElseThrow();
                assertThat(controlledOwner.resolve("lake", "db", "orders$snapshots")).containsSame(controlledRead);
                assertThat(connector.getTableIdentity(session, controlledRead.handle()))
                        .isEqualTo(connector.getTableIdentity(session, handle));

                var historicalRead = verifyHistoricalFiles(registry, metadataService, session);

                // Exact controlled admission checks schema before and after selection, while
                // previously bound immutable metadata remains valid across same-table schema evolution.
                var stale = connector.discoverRelation(session, "db",
                        org.pangrova.connector.api.metadata.table.RelationName.metadata("orders",
                                org.pangrova.connector.api.enums.MetadataTableKind.FILES));
                sdk.alterTable(new Identifier("db", "orders", null, null),
                        List.of(org.apache.paimon.schema.SchemaChange.addColumn("new_column", DataTypes.BIGINT())),
                        false);
                assertThatThrownBy(() -> stale.binder().bind(session, stale.handle(), evidence ->
                        assertThat(evidence).isPresent())).hasMessageContaining("schema changed during selection");
                connector.validateReadBinding(session, controlledRead);
                connector.validateReadBinding(session, historicalRead);

                // A same-location drop/recreate must not read through old metadata or owner evidence.
                String originalUuid = sdk.getTable(new Identifier("db", "orders", null, null)).uuid();
                sdk.dropTable(new Identifier("db", "orders", null, null), false);
                create(sdk, "orders", "replacement_id");
                assertThat(sdk.getTable(new Identifier("db", "orders", null, null)).uuid())
                        .isNotEqualTo(originalUuid);
                assertThatThrownBy(() -> splitter.getBoundSplits(null, session, connector, controlledRead, null,
                        Constraint.EMPTY, SplitPlanningBudget.standard()))
                        .hasMessageContaining("metadata base physical identity changed");
                var freshRoot = new MetadataSchemaBuilder(metadataService, registry).buildRootSchema(session);
                assertThatThrownBy(() -> new PangrovaPlanner(freshRoot, List.of("lake", "db"))
                        .planForPolicyApplication("SELECT snapshot_id FROM orders$snapshots"))
                        .hasStackTraceContaining("format identity");
            } finally {
                query.seal();
                metadataService.cleanupQuery(query.authority());
                query.retire();
                registry.shutdown();
                factory.shutdown();
            }
        }
    }

    private static ConnectorReadSelection verifySelectedSources(PlanningReadBindingResolver owner,
            PangrovaPlanner planner, List<SplitSourceDescriptor> sources) {
        var physical = owner.resolve("lake", "db", "orders").orElseThrow();
        var system = owner.resolve("lake", "db", "orders$snapshots").orElseThrow();
        assertThat(sources.stream().flatMap(source -> source.readBinding().stream()).toList())
                .containsExactlyInAnyOrder(physical, system);
        assertThat(physical.declaration().metadata().columns()).containsExactly("id");
        assertThat(system.state()).isEqualTo(ReadSnapshotState.METADATA);
        assertThat(system.declaration().metadata().columns()).contains("snapshot_id").doesNotContain("literal_id");
        assertThat(owner.statistics(ORDERS)).isSameAs(physical.statistics());
        assertThat(owner.statistics(SNAPSHOTS)).isSameAs(system.statistics());
        assertThat(system.statistics().rowCount()).isOne();
        // A declaration in one catalog cannot mint a decorated name in another deployment.
        assertThat(owner.resolve("other", "db", "orders$snapshots")).isEmpty();
        assertThatThrownBy(() -> planner.planForPolicyApplication("SELECT * FROM lake.db.orphan$snapshots"))
                .hasMessageContaining("orphan$snapshots");
        return system;
    }

    /** Existing public historical $files route, exact snapshot and typed metadata leaf. */
    private static ConnectorReadSelection verifyHistoricalFiles(CatalogRegistry registry,
            CatalogMetadata metadataService, org.pangrova.connector.api.session.ConnectorSession session)
            throws Exception {
        var snapshotSession = PlanningSnapshotSelectors.bind(session,
                Map.of(PlanningSnapshotSelectors.tableKey("lake", "db", "orders$files"), 1L));
        var queryCompiler = new SqlCompiler().withSessionPlanner((scope, revision) ->
                new PangrovaPlanner(new MetadataSchemaBuilder(metadataService, registry)
                        .buildRootSchema(scope), List.of("lake", "db"))).forSession(snapshotSession);
        var historical = queryCompiler.compileForPolicyApplication(TimeTravelSqlClauses.extract(
                "SELECT file_path FROM orders$files FOR VERSION AS OF 1")).toPlannedQuery();
        var descriptor = historical.splitSources().get(0);
        assertThat(descriptor.relationAuthority()).isEqualTo(new PlanningRelationAuthority(
                ORDERS, RelationName.metadata("orders", MetadataTableKind.FILES)));
        var selected = descriptor.readBinding().orElseThrow();
        assertThat(selected.snapshotId()).hasValue(1);
        assertThat(selected.declaration().metadata().table()).isEqualTo(new SchemaTableName("db", "orders$files"));
        var connector = registry.metadataForQuery("lake", session);
        var files = registry.getCatalog("lake").getSplitManager().getBoundSplits(null, session, connector,
                selected, null, Constraint.EMPTY, SplitPlanningBudget.standard());
        try {
            assertThat(files.getNextBatch(10)).isNotEmpty();
        } finally {
            files.close();
        }
        return selected;
    }

    private static void verifyTypedAuthorityAndDispatch(CatalogRegistry registry, TestConnectorQuery query,
            String principal, PlannedQuery plan, List<SplitSourceDescriptor> sources) {
        var expected = new PlanningRelationAuthority(ORDERS, RelationName.metadata("orders",
                MetadataTableKind.SNAPSHOTS));
        assertThat(plan.readRelations()).containsExactlyInAnyOrder(
                PlanningRelationAuthority.physical(ORDERS), expected);
        var metadata = sources.stream().filter(source -> source.relationAuthority().equals(expected))
                .findFirst().orElseThrow();
        assertThat(metadata.qualifiedName()).isEqualTo(SNAPSHOTS.toString());
        assertThat(metadata.withConstraint(Constraint.EMPTY).relationAuthority()).isEqualTo(expected);
        var identity = new UserIdentity(principal, Set.of(), Map.of(), Instant.EPOCH);
        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of("reader"));
        roles.grantRoleToUser(UserRoleAssignment.of(principal, "reader"));
        var grants = List.of(PrivilegeGrant.of("reader", Privilege.SELECT, "TABLE", "lake", "db", "orders", null));
        var authority = new DynamicRbacAccessControl(new StaticGrantStore(grants), roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new InMemoryEnrichedColumnMaskStore()));
        var actor = new QuerySession(query.authority().queryId(), Map.of("catalog", "lake", "schema", "db"),
                identity, "component-tenant", Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withQueryAuthority(query.authority());
        var security = new SecurityPolicyApplier(new SqlCompiler(), new AccessControlEnforcer(authority),
                new ColumnMaskApplier(authority), new RowFilterApplier(authority));
        var protectedPlan = security.applyPolicies(plan, actor);
        assertThat(protectedPlan.readRelations()).containsExactlyInAnyOrder(
                PlanningRelationAuthority.physical(ORDERS), expected);
        var selected = protectedPlan.splitSources().stream()
                .filter(source -> source.relationAuthority().equals(expected)).findFirst().orElseThrow();
        var splits = SplitFetcher.fetchSplitsWithFilePaths(List.of(selected, selected.withConstraint(Constraint.EMPTY)),
                registry, Map.of(), List.of("snapshot_id"), actor, FileGranularity.WHOLE_OBJECT);
        assertThat(splits).hasSize(1);
        var wire = splits.get(0).data();
        assertThat(wire.hasCatalog()).isTrue();
        assertThat(wire.getConnectorId()).isEqualTo("paimon");
        var detail = org.pangrova.protocol.source.DataSplitProtoCodec.fileDetail(wire).getSystemTable();
        assertThat(detail.getKind()).isEqualTo(SystemTableSplitDetail.Kind.PAIMON_SNAPSHOTS);
        assertThat(detail.getSnapshotId()).isOne();
    }

    private static void verifySnapshotSplit(ConnectorSplitSource splitSource) throws Exception {
        try {
            var splits = splitSource.getNextBatch(10);
            assertThat(splits).hasSize(1);
            var wire = DataSplit.parseFrom(CanonicalConnectorSplit.from(splits.get(0)).toByteArray());
            var detail = org.pangrova.protocol.source.DataSplitProtoCodec.fileDetail(wire).getSystemTable();
            assertThat(detail.getKind()).isEqualTo(SystemTableSplitDetail.Kind.PAIMON_SNAPSHOTS);
            assertThat(detail.getSnapshotId()).isOne();
            assertThat(splitSource.isFinished()).isTrue();
        } finally {
            splitSource.close();
        }
    }

    @Test
    void icebergControlledMetadataUsesActualPhysicalUuidAcrossAllNativeSelectors() throws Exception {
        var sdk = org.apache.iceberg.CatalogUtil.buildIcebergCatalog("lake",
                Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
        try {
            ((org.apache.iceberg.catalog.SupportsNamespaces) sdk)
                    .createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            var id = org.apache.iceberg.catalog.TableIdentifier.of("db", "orders");
            var schema = new org.apache.iceberg.Schema(org.apache.iceberg.types.Types.NestedField.required(
                    1, "id", org.apache.iceberg.types.Types.LongType.get()));
            var table = sdk.createTable(id, schema);
            // The contract is metadata-only; write a real Iceberg manifest and snapshot via the SDK.
            var file = org.apache.iceberg.DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/source.parquet")
                    .withFormat(org.apache.iceberg.FileFormat.PARQUET)
                    .withRecordCount(1).withFileSizeInBytes(32).build();
            table.newFastAppend().appendFile(file).commit();

            var factory = new PluginConnectorHandleFactory(getClass().getClassLoader(),
                    new SecretResolverRegistry(), descriptor -> Optional.empty());
            var registry = new CatalogRegistry(memoryTableStores(), new MetadataBootstrapTest.InMemoryCatalogDeployments(),
                    factory, null, null);
            var metadataService = new CatalogMetadata(registry, null, null, null);
            registry.register(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
                    CatalogState.ACTIVE, Map.of("warehouse", warehouse.toString(), "type", "hadoop"), "", Set.of()));
            var query = new TestConnectorQuery("typed-iceberg-select");
            metadataService.beginQuery(query.metadataSession());
            try {
                var session = query.session("lake", "db");
                var connector = registry.metadataForQuery("lake", session);
                var physical = connector.getPhysicalTableHandle(session, new SchemaTableName("db", "orders"));
                var identity = connector.getTableIdentity(session, physical).orElseThrow();
                registry.tableControl().registrations().adopt("lake", "db", "orders", session.getUser(),
                        Optional.of(identity), connector.observeVersion(session, physical));

                var owner = new PlanningReadBindingResolver(registry, session);
                var root = new MetadataSchemaBuilder(metadataService, registry).buildRootSchema(session, owner);
                var planned = new PangrovaPlanner(root, List.of("lake", "db"))
                        .planForPolicyApplication("SELECT snapshot_id FROM orders$snapshots").toPlannedQuery();
                var selected = planned.splitSources().get(0).readBinding().orElseThrow();
                assertThat(selected.declaration().metadata().columns()).contains("snapshot_id");
                assertThat(owner.resolve("lake", "db", "orders$snapshots")).containsSame(selected);

                for (var kind : List.of(org.pangrova.connector.api.enums.MetadataTableKind.SNAPSHOTS,
                        org.pangrova.connector.api.enums.MetadataTableKind.HISTORY,
                        org.pangrova.connector.api.enums.MetadataTableKind.REFS,
                        org.pangrova.connector.api.enums.MetadataTableKind.MANIFESTS,
                        org.pangrova.connector.api.enums.MetadataTableKind.FILES,
                        org.pangrova.connector.api.enums.MetadataTableKind.ENTRIES,
                        org.pangrova.connector.api.enums.MetadataTableKind.PARTITIONS)) {
                    var discovery = connector.discoverRelation(session, "db",
                            org.pangrova.connector.api.metadata.table.RelationName.metadata("orders", kind));
                    assertThat(discovery).isNotNull();
                    var bound = discovery.binder().bind(session, discovery.handle(),
                            evidence -> assertThat(evidence).contains(identity));
                    assertThat(connector.getTableIdentity(session, bound.handle())).contains(identity);
                    connector.validateReadBinding(session, bound);
                }
                sdk.dropTable(id, true);
                sdk.createTable(id, schema);
                assertThatThrownBy(() -> connector.validateReadBinding(session, selected))
                        .hasMessageContaining("metadata base physical identity changed");
                var fresh = new MetadataSchemaBuilder(metadataService, registry).buildRootSchema(session);
                assertThatThrownBy(() -> new PangrovaPlanner(fresh, List.of("lake", "db"))
                        .planForPolicyApplication("SELECT snapshot_id FROM orders$snapshots"))
                        .hasStackTraceContaining("format identity");
            } finally {
                query.seal();
                metadataService.cleanupQuery(query.authority());
                query.retire();
                registry.shutdown();
                factory.shutdown();
            }
        } finally {
            if (sdk instanceof AutoCloseable closeable) closeable.close();
        }
    }

    private static void create(FileSystemCatalog sdk, String name, String field) throws Exception {
        var identifier = new Identifier("db", name, null, null);
        sdk.createTable(identifier, Schema.newBuilder().column(field, DataTypes.BIGINT())
                .option("bucket", "-1").option("file.format", "parquet").build(), false);
        ReadBindingSdkFixture.write((FileStoreTable) sdk.getTable(identifier), 1);
    }
}
