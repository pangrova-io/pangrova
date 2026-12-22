package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.enums.SchedulePauseAction;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.dynamictable.DurableDynamicTableResolver;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.execution.api.identity.QueryId;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.usecase.ReaderPinLeases;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.PlannerContext;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.mv.DynamicTableRewriter;
import org.pangrova.planner.mv.MaterializedViewRewriteCatalog;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Proves suspended ordinary SELECT visibility over a genuinely published local SDK generation. */
final class SuspendedPublicationFixture {
    private SuspendedPublicationFixture() {}

    static QualifiedName objectName(MaterializationRuntimeQualification mode) {
        String prefix = mode.suspendedRead() || mode.pausedReplacement()
                || mode.appendRetained() || mode.partitionRetained()
                || mode == MaterializationRuntimeQualification.SOURCE_FRESHNESS
                || mode == MaterializationRuntimeQualification.ORIGINAL_BASE_REOPEN ? "lake.raw." : "raw.";
        return QualifiedName.parse(prefix + "admission_" + UUID.randomUUID().toString().replace("-", ""));
    }

    static MaterializationKind kind(MaterializationRuntimeQualification mode) {
        return mode == MaterializationRuntimeQualification.SUSPENDED_MV_READ
                ? MaterializationKind.MATERIALIZED_VIEW : MaterializationKind.DYNAMIC_TABLE;
    }

    static boolean exerciseIfEnabled(MaterializationRuntimeQualification mode,
            AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, JdbcMaterializationRepository repo,
            Generation generation, DynamicRbacAccessControl access) throws java.sql.SQLException {
        if (!mode.suspendedRead()) return false;
        var object = generation.object();
        var header = repo.findObject(object).orElseThrow();
        var user = header.definer().name();
        var parts = object.name().parts();
        grantLogical(fixture, user, parts);
        var writer = new JdbcMaterializationCatalog(fixture.db());
        var reader = new JdbcMaterializationCatalog(fixture.db());
        var active = writer.findPublished(object).orElseThrow();
        assertThat(active.state()).isEqualTo(ObjectState.ACTIVE);
        var initialEpoch = writer.registryEpoch(object.tenant());

        try (var old = new Read(fixture, repo, reader, initialEpoch, parts, user, access)) {
            old.plan(generation, parts);
            assertThat(old.rewriteCandidates()).hasSize(kind(mode) == MaterializationKind.MATERIALIZED_VIEW ? 1 : 0);
            old.assertPinned(generation);

            repo.controlSchedule(AtomicPauseFixture.command(header, SchedulePauseAction.SUSPEND));
            var suspended = repo.findObject(object).orElseThrow();

            long suspendedEpoch = writer.registryEpoch(object.tenant());
            assertThat(suspendedEpoch).isGreaterThan(initialEpoch);
            var paused = reader.snapshot(object.tenant(), OptionalLong.of(suspendedEpoch)).find(object.name()).orElseThrow();
            assertThat(paused.state()).isEqualTo(ObjectState.SUSPENDED);
            assertThat(paused.generation()).isEqualTo(active.generation());
            assertThat(paused.definitionRevision()).isEqualTo(active.definitionRevision());
            assertThat(paused.publishedAt()).isEqualTo(active.publishedAt());
            assertThat(repo.findSchedule(object).orElseThrow().state()).isEqualTo(ScheduleState.SUSPENDED);
            assertThat(old.publications.snapshot().find(object.name())).contains(active);
            old.assertPinned(generation);
            try (var fresh = new Read(fixture, repo, reader, suspendedEpoch, parts, user, access)) {
                assertThat(fresh.rewriteCandidates()).isEmpty();
                assertThat(fresh.isPinned(generation)).isFalse();
                fresh.plan(generation, parts);
                fresh.assertPinned(generation);
                old.assertPinned(generation);
            }
            old.assertPinned(generation);
            MaterializationStatusFixture.suspendedView(fixture, generation, access, true);
            repo.controlSchedule(AtomicPauseFixture.command(suspended, SchedulePauseAction.RESUME));
            assertThat(writer.registryEpoch(object.tenant())).isGreaterThan(suspendedEpoch);
            assertThat(reader.findPublished(object)).contains(active);
            MaterializationStatusFixture.suspendedView(fixture, generation, access, false);
        }
        assertThat(repo.findReaderPins(generation.id())).isEmpty();
        TargetLagCommandAcceptance.verify(fixture, generation, access);
        return true;
    }

    static void grantLogical(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            String user, List<String> parts) {
        var roles = new JdbcRoleStore(fixture.db());
        var grants = new JdbcGrantStore(fixture.db());
        String name = "publication-" + UUID.randomUUID();
        roles.createRole(Role.of(name));
        roles.grantRoleToUser(UserRoleAssignment.of(user, name));
        grants.addGrant(PrivilegeGrant.of(name, Privilege.SELECT, "TABLE", parts.get(0), parts.get(1), parts.get(2), null));
    }

    private static final class Read implements AutoCloseable {
        private final AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture;
        private final JdbcMaterializationRepository repository;
        private final JdbcExecutionAnchorStore anchors;
        private final ExecutionAnchor anchor;
        private final TestConnectorQuery lifetime;
        private final QuerySession actor;
        private final ReaderPinLeases leases;
        private final PlanningMaterializations publications;
        private final MaterializedViewRewriteCatalog rewrite;
        private final SqlCompiler compiler;
        private final DynamicRbacAccessControl access;

        private Read(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, JdbcMaterializationRepository repo,
                JdbcMaterializationCatalog catalog, long revision, List<String> parts, String user,
                DynamicRbacAccessControl access) {
            this.fixture = fixture;
            this.repository = repo;
            this.access = access;
            String queryId = "publication-read-" + UUID.randomUUID();
            var properties = Map.of("catalog", parts.get(0), "schema", parts.get(1), "user", user);
            lifetime = new TestConnectorQuery(queryId, user, fixture.actor().tenantId(), properties);
            actor = new QuerySession(queryId, properties, fixture.actor().userIdentity(),
                    fixture.actor().tenantId(), Optional.empty(), fixture.actor().traceContext(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                    .withQueryAuthority(lifetime.authority());
            anchors = new JdbcExecutionAnchorStore(fixture.db());
            anchor = anchors.tryAcquire(queryId, "publication-reader", UUID.randomUUID().toString(),
                    Duration.ofMinutes(10)).orElseThrow();
            fixture.metadata().beginQuery(lifetime.metadataSession());
            leases = ReaderPinLeases.forActiveQueries(repo, Instant::now);
            var connectorSession = SessionContextConverter.toConnectorSession(actor);
            publications = new PlanningMaterializations(catalog, actor.tenantId(), OptionalLong.of(revision));
            var pin = new MaterializationReadPin(Optional.of(leases), connectorSession);
            var resolver = new DurableDynamicTableResolver(publications, parts.get(0), parts.get(1), pin);
            rewrite = KernelMaterializedViewRewriteCatalog.create(publications, connectorSession,
                    access, Instant.now(), pin).orElseThrow();
            var root = new MetadataSchemaBuilder(fixture.metadata(), fixture.registry()).buildRootSchema(connectorSession);
            var planner = new PangrovaPlanner(root, parts.subList(0, 2),
                    new PlannerContext(null, rewrite, new DynamicTableRewriter(resolver), null));
            compiler = new SqlCompiler(planner, new SubstraitConverter(),
                    new SubstraitPlanSerializer()).forSession(connectorSession);
        }

        private List<MaterializedViewRewriteCatalog.PublishedView> rewriteCandidates() {
            return rewrite.candidates(Set.of("lake.raw.events"));
        }

        private void plan(Generation generation, List<String> parts) {
            var input = compiler.compileStatementToPlannedQuery(compiler.parseToAst("SELECT g FROM " + String.join(".", parts)));
            var checked = AffectedKeyInsertReadFenceIntegrationTest.security(compiler, access)
                    .applyPoliciesObserved(input, actor).plan();
            var physical = generation.physicalTable();
            assertThat(checked.physicalToLogicalDynamicTables()).containsEntry(
                    new QualifiedTableName(physical.catalog(), physical.schema(), physical.table()),
                    QualifiedTableName.resolve(parts));
            assertThat(checked.columnNames()).containsExactly("g");
        }

        private boolean isPinned(Generation generation) {
            return repository.findReaderPins(generation.id()).stream()
                    .anyMatch(pin -> pin.reader().equals(ReaderId.query(new QueryId(actor.queryId()))));
        }

        private void assertPinned(Generation generation) {
            assertThat(isPinned(generation)).isTrue();
        }

        @Override
        public void close() {
            lifetime.seal();
            fixture.metadata().cleanupQuery(lifetime.authority());
            lifetime.retire();
            leases.release(new QueryId(actor.queryId()));
            assertThat(anchors.release(anchor)).isTrue();
        }
    }
}
