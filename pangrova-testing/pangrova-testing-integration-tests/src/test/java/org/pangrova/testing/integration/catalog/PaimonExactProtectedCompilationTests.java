package org.pangrova.testing.integration.catalog;

import java.util.function.Function;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.event.MetadataEventDispatcher;
import org.pangrova.metadata.schema.SchemaEvolutionValidator;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.constants.TestObservability;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual V215 Paimon observation and historical Iceberg SDK selection through the same protected compiler. */
final class PaimonExactProtectedCompilationTests {
    private static final QualifiedTableName ICEBERG = new QualifiedTableName("ice_selected", "raw", "readings");

    private PaimonExactProtectedCompilationTests() {}

    @FunctionalInterface
    interface PhysicalInspection {
        void verify(AuthorizedRelation metadata,
                Function<ConnectorReadSelection, AuthorizedRelation> compile) throws Exception;
    }

    static void verify(DataSource db, QualifiedTableName source, ConnectorReadSelection paimon,
            org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment,
            org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority observer,
            PhysicalInspection physical) throws Exception {
        Path warehouse = Files.createTempDirectory("selected-iceberg");
        try (var sdk = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            sdk.createNamespace(Namespace.of(ICEBERG.schema()));
            var table = sdk.createTable(TableIdentifier.of(ICEBERG.schema(), ICEBERG.table()),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            long snapshot = append(table, "first", 101);
            new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(new CatalogDescriptor(
                    ICEBERG.catalog(), CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of("warehouse", warehouse.toString(), "type", "hadoop"), "", Set.of("tenant")));

            var grants = new JdbcGrantStore(db);
            grant(grants, source);
            var policies = new JdbcRowPolicyStore(db);
            policies.savePolicy(new RowPolicy(0, "retained-selection-test", source.catalog(), source.schema(),
                    source.table(), "region <> 'retained-region'", List.of("writer"), true, 1, null));
            var actor = new QuerySession("exact-retained-compilation", Map.of("catalog", source.catalog(),
                    "schema", source.schema()), new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH),
                    "tenant", Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var metadata = new IcebergMetadata(sdk, ICEBERG.catalog());
            var iceSession = SessionContextConverter.toConnectorSession(actor, ICEBERG.catalog(), ICEBERG.schema());
            var handle = metadata.getTableHandle(iceSession, new SchemaTableName(ICEBERG.schema(), ICEBERG.table()));
            var identity = metadata.getTableIdentity(iceSession, handle).orElseThrow();
            var ice = metadata.bindReadWithIdentityCheck(iceSession, handle,
                    handle.withTimeTravelSnapshot(Long.toString(snapshot)),
                    observed -> assertThat(observed).contains(identity));
            metadata.validateReadBinding(iceSession, ice);
            assertThat(append(table, "later", 202)).isNotEqualTo(snapshot);

            var registry = PaimonDatasetReferenceTests.openDescriptorRegistry(db, source.catalog(), actor.tenantId());
            assertThat(registry.listCatalogNames()).contains(ICEBERG.catalog()).doesNotContain(source.catalog());
            var access = readAccess(db, grants, registry);
            var registered = registry.tableControl().registrations().registerCreated(
                    ICEBERG.catalog(), ICEBERG.schema(), ICEBERG.table(), "alice", Optional.of(identity),
                    Optional.empty());
            assertThat(registered).isPresent();
            try (var cache = new TieredMetadataCache();
                    var events = new MetadataEventDispatcher();
                    var transport = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
                var catalog = new CatalogMetadata(registry, cache, events, new SchemaEvolutionValidator());
                var compiler = new SqlCompiler().withSessionPlanner((scope, revision) -> new PangrovaPlanner(
                        new MetadataSchemaBuilder(catalog, registry).buildRootSchema(scope),
                        List.of(scope.getCatalog().orElseThrow(), scope.getSchema().orElseThrow())));
                var tracker = new CoordinatorTaskTracker();
                var context = QueryDispatcherContext.withDefaults(compiler, new AccessControlEnforcer(access),
                        new ColumnMaskApplier(access), new RowFilterApplier(access), transport,
                        new TaskScheduler(new LoadBalancedStrategy(), ignored -> Optional.empty()),
                        new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry()), tracker, registry,
                        null, null, 0);
                var statements = new StatementDispatcher(new StatementDispatcherContext(null, List.of(), List.of(),
                        access));
                var dispatcher = new QueryDispatcher(context, statements);
                assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(
                        "SELECT id FROM " + source, actor.withSourceSnapshots(
                                Map.of(key(source), paimon.snapshotId().orElseThrow())), Map.of(source, paimon), Map.of(source, deployment)))
                        .hasMessageContaining("live query owner");
                var state = new QueryStateMachine();
                var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(actor.queryId()));
                var admitted = actor.withQueryAuthority(authority);
                try {
                    var fixture = new PaimonDatasetEnrollmentTests.Fixture(
                            db, registry, dispatcher, grants, access, tracker);
                    var sources = new PaimonDatasetEnrollmentTests.Sources(source, paimon, ICEBERG, ice);
                    verifyStableReadAuthority(fixture, admitted, sources, observer);
                    var relation = verifyCompiled(dispatcher, admitted, grants, source, paimon, ice, deployment);
                    PaimonDatasetEnrollmentTests.verify(fixture, admitted, sources, observer);
                    var tableName = TableIdentifier.of(ICEBERG.schema(), ICEBERG.table());
                    assertThat(sdk.dropTable(tableName, true)).isTrue();
                    var recreated = sdk.createTable(tableName, table.schema());
                    assertThat(append(recreated, "replacement", 999)).isPositive();
                    var replacementHandle = metadata.getTableHandle(
                            iceSession, new SchemaTableName(ICEBERG.schema(), ICEBERG.table()));
                    var replacement = metadata.getTableIdentity(iceSession, replacementHandle).orElseThrow();
                    assertThat(replacement.formatTableUuid()).isNotEqualTo(identity.formatTableUuid());
                    registry.tableControl().registrations().registerCreated(
                            ICEBERG.catalog(), ICEBERG.schema(), ICEBERG.table(), "alice",
                            Optional.of(replacement), Optional.empty());
                    assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(
                            "SELECT id FROM " + ICEBERG,
                            admitted.withSourceSnapshots(Map.of(key(ICEBERG), snapshot)), Map.of(ICEBERG, ice), Map.of()))
                            .hasStackTraceContaining("retained format identity");
                    var current = registry.tableControl().find(ICEBERG.catalog(), ICEBERG.schema(), ICEBERG.table())
                            .orElseThrow();
                    assertThat(current.state()).isEqualTo(org.pangrova.table.api.enums.TableControlState.ACTIVE);
                    assertThat(current.formatTableUuid()).isEqualTo(replacement.formatTableUuid());
                    // Reuse this still-admitted dispatcher and the original selected snapshot for physical evidence.
                    var original = admitted.withSourceSnapshots(Map.of(key(source), paimon.snapshotId().orElseThrow()));
                    physical.verify(relation, selected -> dispatcher.compileSelectedAuthorizedRelation(
                            "SELECT id, region FROM " + source, original, Map.of(source, selected), Map.of(source, deployment)));
                } finally {
                    state.tryTransition(QueryState.CANCELLED);
                    tracker.sealQueryIssuance(actor.queryId());
                    authority.cleanupMetadata().requireSuccess();
                    tracker.retireQueryIssuance(actor.queryId());
                }
            } finally {
                registry.shutdown();
            }
        } finally {
            try (var paths = Files.walk(warehouse)) {
                for (var item : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(item);
                }
            }
        }
    }

    private static void verifyPrivateRequiresExactScope(
            org.pangrova.metadata.catalog.registry.CatalogRegistry registry, QueryDispatcher dispatcher,
            QuerySession admitted, QualifiedTableName source, ConnectorReadSelection paimon) {
        var descriptor = registry.requireRetainedSourceDescriptor(source.catalog(), admitted.tenantId());
        if (descriptor.deploymentUse()
                == org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(
                    "SELECT id FROM " + source, admitted.withSourceSnapshots(Map.of(key(source),
                            paimon.snapshotId().orElseThrow())), Map.of(source, paimon), Map.of()))
                    .hasMessageContaining("not found");
        }
    }

    private static DynamicRbacAccessControl readAccess(DataSource db, JdbcGrantStore grants,
            org.pangrova.metadata.catalog.registry.CatalogRegistry registry) {
        var roles = new JdbcRoleStore(db);
        return new DynamicRbacAccessControl(grants, roles,
                new org.pangrova.persistence.workflow.postgresql.security.PostgresTableReadPolicyAuthority(
                        db, registry::requireLocalDeployment, registry::requireRetainedMetadataPolicyTarget,
                        new org.pangrova.metadata.security.MetadataTableControlPolicyProjections(),
                        RowLevelSecurityFilter::renderPolicies, ColumnMaskingProcessor::renderMasks), roles);
    }

    private static void verifyStableReadAuthority(PaimonDatasetEnrollmentTests.Fixture fixture, QuerySession actor,
            PaimonDatasetEnrollmentTests.Sources sources,
            org.pangrova.coordinator.feature.TrainingDatasetStatementService.PaimonSourceAuthority observer)
            throws Exception {
        var source = sources.paimon();
        var grants = fixture.grants();
        grant(grants, ICEBERG);
        grants.addGrant(PrivilegeGrant.of("writer", Privilege.ALL, "SCHEMA", source.catalog(), "ml", null, null));
        PaimonDatasetQualificationTests.verifyUnboundPolicyAndRebind(fixture, actor, sources, observer);
        verifyPrivateRequiresExactScope(fixture.registry(), fixture.dispatcher(), actor, source,
                sources.paimonSelection());
        assertThatThrownBy(() -> fixture.access().beginReadAuthorization(actor.userIdentity()).rowFilter(
                source.catalog(), source.schema(), source.table())).hasMessageContaining(source.catalog());
        assertThat(grants.revokeGrants("writer", Privilege.SELECT, ICEBERG.catalog(),
                ICEBERG.schema(), ICEBERG.table())).isPositive();
    }

    private static AuthorizedRelation verifyCompiled(QueryDispatcher dispatcher, QuerySession actor,
            JdbcGrantStore grants, QualifiedTableName source, ConnectorReadSelection paimon,
            ConnectorReadSelection ice, org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment) {
        var metadata = Map.of(source, deployment);
        long paimonSnapshot = paimon.snapshotId().orElseThrow();
        long iceSnapshot = ice.snapshotId().orElseThrow();
        String first = key(source);
        String second = key(ICEBERG);
        String singleSql = "SELECT id, region FROM " + source;
        String mixedSql = "SELECT p.id, p.region, i.id AS ice_id FROM " + source + " p JOIN " + ICEBERG
                + " i ON p.id=i.id";
        var one = actor.withSourceSnapshots(Map.of(first, paimonSnapshot));
        var two = actor.withSourceSnapshots(Map.of(first, paimonSnapshot, second, iceSnapshot));
        var vector = Map.of(source, paimon, ICEBERG, ice);
        assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(mixedSql, two, vector, metadata))
                .isInstanceOf(AuthorizationDeniedException.class);
        grant(grants, ICEBERG);

        assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(singleSql, one, Map.of(source, paimon),
                Map.of(source, new org.pangrova.connector.api.metadata.SourceCatalogDeployment(deployment.catalog(),
                        deployment.incarnation(), deployment.revision() + 1))))
                .hasMessageContaining("metadata-only catalog deployment changed");
        var relation = dispatcher.compileSelectedAuthorizedRelation(singleSql, one, Map.of(source, paimon), metadata);
        assertThat(relation.sources()).singleElement().satisfies(scan -> assertThat(scan.readBinding()).contains(paimon));
        assertThat(relation.observedPolicies().get(source.toString()).rowFilter())
                .hasValueSatisfying(filter -> assertThat(filter).contains("retained-region"));
        assertThat(relation.requireReadPermissions()).singleElement().satisfies(permission -> {
            assertThat(permission.table()).isEqualTo(source);
            assertThat(permission.columns()).containsExactlyInAnyOrder("id", "region");
        });

        var mixed = dispatcher.compileSelectedAuthorizedRelation(mixedSql, two, vector, metadata);
        assertThat(mixed.sources()).hasSize(2).allSatisfy(scan ->
                assertThat(scan.readBinding()).contains(vector.get(scan.relationAuthority().base())));
        assertThat(mixed.sourceSchemas()).containsOnlyKeys(source.toString(), ICEBERG.toString());
        assertThat(mixed.observedPolicies().get(source.toString()).rowFilter()).isPresent();
        assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(singleSql, two, vector, metadata))
                .hasMessageContaining("exact authenticated source set");
        assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(mixedSql, two, Map.of(source, paimon), Map.of(source, deployment)))
                .hasMessageContaining("complete source snapshot vector");
        assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(singleSql,
                actor.withSourceSnapshots(Map.of(first, paimonSnapshot + 1)), Map.of(source, paimon), Map.of(source, deployment)))
                .hasMessageContaining("mismatched exact selected source");
        assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(
                "SELECT id FROM " + source.catalog() + "." + source.schema() + ".absent", one, Map.of(source, paimon), Map.of(source, deployment)))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> dispatcher.compileSelectedAuthorizedRelation(
                singleSql + " FOR VERSION AS OF " + paimonSnapshot, one, Map.of(source, paimon), Map.of(source, deployment)))
                .hasMessageContaining("cannot override its explicit source snapshot");
        return relation;
    }

    private static String key(QualifiedTableName table) {
        return PlanningSnapshotSelectors.tableKey(table.catalog(), table.schema(), table.table());
    }

    private static void grant(JdbcGrantStore grants, QualifiedTableName table) {
        grants.addGrant(PrivilegeGrant.of("writer", Privilege.SELECT, "TABLE",
                table.catalog(), table.schema(), table.table(), null));
    }

    private static long append(Table table, String file, long value) throws Exception {
        var writer = Parquet.<org.apache.iceberg.data.Record>writeData(table.io().newOutputFile(
                        table.location() + "/data/" + file + ".parquet"))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(PartitionSpec.unpartitioned()).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", value);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
    }
}
