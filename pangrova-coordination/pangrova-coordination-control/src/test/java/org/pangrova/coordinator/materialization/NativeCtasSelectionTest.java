package org.pangrova.coordinator.materialization;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionFingerprint;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.OutputSchema;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.PolicySnapshot;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.RefreshPlan;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.ExecutionRequest;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

class NativeCtasSelectionTest {
    @Test
    void affectedKeysAreReplacementNotAppendRanges() {
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.APPEND_ONLY)).isTrue();
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.PARTITION_REPLACE)).isFalse();
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.AFFECTED_KEY)).isFalse();
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.CDC)).isFalse();
    }

    @Test
    void ctasRecompilesTheSameNamedTableInTheStoredDefinitionSchema() {
        var request = request(new SourceSnapshotRef("iceberg", "72", "schema", "policy", Instant.EPOCH, true));
        var authority = new TestConnectorQuery("query");
        var actor = new UserIdentity("reader", Set.of("analysts"), Map.of(), Instant.EPOCH);
        var caller = new QuerySession("query", Map.of("catalog", "lake", "schema", "scratch", "timezone", "UTC"),
                actor, "tenant", Optional.of(authority.authority()), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withPublicationRevision(OptionalLong.of(9));
        var context = new StatementExecutionContext(null, caller.queryId(), caller);
        var registry = new CatalogRegistry(memoryTableStores(), new MemoryCatalog());
        registry.register(new CatalogDescriptor("lake", CatalogType.INTERNAL, "iceberg",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));
        try {
            var engine = new NativeCtasExecutionEngine(context, registry, null, null, null);
            var scoped = engine.scopedContext(request, Optional.empty()).session();
            var empty = request(new SourceSnapshotRef("iceberg", "empty:state", "schema", "policy", Instant.EPOCH, true));
            var bound = engine.scopedContext(empty, Optional.empty()).session();
            assertThat(bound.sourceSelection().emptySources()).containsExactlyEntriesOf(Map.of("lake.db.events", "state"));
            assertThat(bound.sourceSnapshots()).isEmpty();
            assertThatThrownBy(() -> caller.withSourceSelection(bound.sourceSelection()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> bound.withSourceSnapshots(Map.of("lake.db.events", 3L)))
                    .isInstanceOf(IllegalStateException.class);
            var connector = SessionContextConverter.toConnectorSession(scoped);
            var compiler = compilerWithSameNamedTables();
            assertThat(compiler.forSession(SessionContextConverter.toConnectorSession(caller))
                    .compileToPlannedQuery(request.definition().sql()).queryOutputColumnTypeNames())
                    .containsExactly("VARCHAR");
            assertThat(compiler.forSession(connector, scoped.publicationRevision())
                    .compileToPlannedQuery(request.definition().sql()).queryOutputColumnTypeNames())
                    .containsExactly("BIGINT");
            assertThat(connector.getProperties()).containsEntry("timezone", "Asia/Shanghai");
            assertThat(PlanningSnapshotSelectors.snapshot(connector, "lake", "db", "events")).hasValue(72);
            assertThat(PlanningSnapshotSelectors.snapshot(connector, "lake", "scratch", "events")).isEmpty();
            assertThat(scoped.queryAuthority().orElseThrow()).isSameAs(authority.authority());
            assertThat(scoped.queryId()).isEqualTo(caller.queryId());
            assertThat(scoped.tenantId()).isEqualTo(caller.tenantId());
            assertThat(scoped.userIdentity().groups()).isEqualTo(actor.groups());
            assertThat(scoped.publicationRevision()).hasValue(9);
            assertThat(scoped.sourceIncrementalRanges()).isEmpty();
            assertThat(caller.sessionProperties()).containsEntry("schema", "scratch");
        } finally {
            registry.shutdown();
            authority.seal();
            authority.retire();
        }
    }

    private static SqlCompiler compilerWithSameNamedTables() {
        var root = CalciteSchema.createRootSchema(false);
        var catalog = root.add("lake", new AbstractSchema());
        var compiler = new SqlCompiler();
        for (var column : Map.of("db", "BIGINT", "scratch", "VARCHAR").entrySet()) {
            var statement = (CreateTableStatement) compiler.parseToAst("CREATE TABLE events (id "
                    + column.getValue() + ")");
            var decl = TableDeclarationCompiler.compile(new SchemaTableName(column.getKey(), "events"), statement);
            catalog.add(column.getKey(), new AbstractSchema()).add("events", new MetadataResolvedTable(decl));
        }
        return compiler.withSessionPlanner((session, revision) ->
                new PangrovaPlanner(root, List.of(session.getCatalog().orElseThrow(),
                        session.getSchema().orElseThrow())));
    }

    @Test
    void unheldEmptySourceFailsBeforeAnyNativePlanningOrDispatch() {
        var empty = new SourceSnapshotRef("iceberg", SourceSnapshotRef.EMPTY_TOKEN_PREFIX + "identity",
                "schema", "policy", Instant.EPOCH, true);
        var engine = new NativeCtasExecutionEngine(null, null, null, null, null);
        var held = request(empty);
        var unheld = new ExecutionRequest(held.attempt(), held.generation(), held.definition(), held.capability(), held.options(),
                held.plan(), List.of(), Optional.empty());
        assertThatThrownBy(() -> engine.execute(unheld)).isInstanceOf(MaterializationException.class)
                .hasMessageContaining("exact empty-source selection");
    }

    @Test
    void nativeDispatchRequiresTheActualReservationScopeAndTime() {
        var r = request(new SourceSnapshotRef("iceberg", "4", "schema", "policy", Instant.EPOCH, true));
        var c = r.capability();
        var now = c.issuedAt();
        NativeCtasExecutionEngine.requireOriginalCapability(r, now);
        // Same object, attempt, table, scope and epoch, but another generation.
        var substituted = new MaterializationWriteCapability(c.object(), c.incarnation(), c.definitionRevision(),
                c.attempt(), c.candidateTable(), new GenerationId(UUID.randomUUID()), c.sourceVectorHash(),
                c.definer(), c.controlEpoch(), c.issuedAt(), c.expiresAt());
        assertThatThrownBy(() -> new ExecutionRequest(r.attempt(), r.generation(), r.definition(), substituted,
                r.options(), r.plan(), r.heldSources(), r.retainedRead())).hasMessageContaining("original candidate generation");
        for (var wrong : List.of(
                new MaterializationWriteCapability(c.object(), new IncarnationId(UUID.randomUUID()),
                        c.definitionRevision(), c.attempt(), c.candidateTable(), c.generation(), c.sourceVectorHash(),
                        c.definer(), c.controlEpoch(), c.issuedAt(), c.expiresAt()),
                new MaterializationWriteCapability(c.object(), c.incarnation(), c.definitionRevision() + 1,
                        c.attempt(), c.candidateTable(), c.generation(), c.sourceVectorHash(), c.definer(),
                        c.controlEpoch(), c.issuedAt(), c.expiresAt()),
                new MaterializationWriteCapability(c.object(), c.incarnation(), c.definitionRevision(), c.attempt(),
                        c.candidateTable(), c.generation(), c.sourceVectorHash(), c.definer(), c.controlEpoch() + 1,
                        c.issuedAt(), c.expiresAt()),
                new MaterializationWriteCapability(c.object(), c.incarnation(), c.definitionRevision(), c.attempt(),
                        c.candidateTable(), c.generation(), "a".repeat(64), c.definer(), c.controlEpoch(),
                        c.issuedAt(), c.expiresAt()),
                new MaterializationWriteCapability(c.object(), c.incarnation(), c.definitionRevision(), c.attempt(),
                        c.candidateTable(), c.generation(), c.sourceVectorHash(), new Principal("other"), c.controlEpoch(),
                        c.issuedAt(), c.expiresAt()),
                new MaterializationWriteCapability(c.object(), c.incarnation(), c.definitionRevision(), c.attempt(),
                        c.candidateTable(), c.generation(), c.sourceVectorHash(), c.definer(), c.controlEpoch(),
                        c.issuedAt(), c.expiresAt().plusSeconds(1)))) {
            var mismatch = new ExecutionRequest(r.attempt(), r.generation(), r.definition(), wrong, r.options(), r.plan(),
                    r.heldSources(), r.retainedRead());
            assertThatThrownBy(() -> NativeCtasExecutionEngine.requireOriginalCapability(mismatch, now))
                    .isInstanceOf(MaterializationException.class);
        }
        assertThatThrownBy(() -> NativeCtasExecutionEngine.requireOriginalCapability(r, now.minusNanos(1)))
                .isInstanceOf(MaterializationException.class);
        assertThatThrownBy(() -> NativeCtasExecutionEngine.requireOriginalCapability(r, c.expiresAt()))
                .isInstanceOf(MaterializationException.class);
    }

    private static ExecutionRequest request(SourceSnapshotRef snapshot) {
        var now = Instant.now();
        var source = new SourceRef("iceberg", "lake", "db", "events");
        var vector = new SourceVector(Map.of(source, snapshot), 1);
        var object = new MaterializationId(new TenantId("tenant"), QualifiedName.parse("lake.db.derived"));
        var definer = new Principal("reader");
        var incarnation = new IncarnationId(UUID.randomUUID());
        var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE, incarnation,
                definer, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        String sql = "SELECT id FROM events";
        var definition = new DefinitionRevision(object, 1, sql, new DefinitionFingerprint(sql, "plan"),
                new OutputSchema(List.of(new ColumnDefinition("id", "BIGINT", true, 0))),
                Set.of(source), Set.of(), new PolicySnapshot(Map.of(source, "policy")),
                SecurityMode.DEFINER, definer, Set.of("analysts"),
                Map.of("catalog", "lake", "schema", "db", "timezone", "Asia/Shanghai"), now);
        var id = new AttemptId(UUID.randomUUID());
        var candidate = new PhysicalTableRef("lake", InternalNamespace.SCHEMA_NAME,
                InternalNamespace.candidateTableName(UUID.randomUUID().toString().replace("-", "")));
        var fence = new ExecutionFence("query", 1, now.plusSeconds(120));
        var attempt = RefreshAttempt.reserve(id, new CommandId("empty-source"), header, definition, definer,
                new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL, vector,
                        TriggerKind.MANUAL, fence, candidate), now);
        var generationId = new GenerationId(UUID.randomUUID());
        var capability = new MaterializationWriteCapability(object, incarnation, 1, id, candidate,
                generationId, vector.canonicalHash(), definer, 1, now, now.plusSeconds(120));
        var generation = Generation.candidate(generationId, object, incarnation, 1, id, Optional.empty(),
                candidate, RefreshKind.FULL, vector, now);
        return new ExecutionRequest(attempt, generation, definition, capability, Map.of(),
                Optional.of(new RefreshPlan(RefreshKind.FULL, sql, Map.of(), "strategy-plan")),
                List.of(new PinnedSource(object.tenant().value(), source, snapshot, id.value().toString())),
                Optional.empty());
    }

    private static final class MemoryCatalog implements CatalogDeploymentRepository {
        private CatalogDescriptor current;

        @Override
        public void saveCatalogDescriptor(CatalogDescriptor descriptor) { current = descriptor; }

        @Override
        public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            return Optional.ofNullable(current).filter(descriptor -> descriptor.name().equals(name));
        }

        @Override
        public Optional<CatalogDescriptor> findCatalogDescriptorRevision(String name, String incarnation, long revision) {
            return getCatalogDescriptor(name).filter(descriptor ->
                    descriptor.incarnationId().equals(incarnation) && descriptor.revision() == revision);
        }

        @Override
        public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
            throw new UnsupportedOperationException("Selection fixture does not change deployments");
        }

        @Override
        public List<CatalogDescriptor> listAllCatalogDescriptors() { return List.of(); }
    }
}
