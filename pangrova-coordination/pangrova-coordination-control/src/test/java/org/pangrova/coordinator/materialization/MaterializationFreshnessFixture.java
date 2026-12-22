package org.pangrova.coordinator.materialization;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.Table;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.port.PlanningRequest;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.types.value.TypedRow;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary authorized current metadata reads over real Calcite, Iceberg and independent PostgreSQL snapshots. */
final class MaterializationFreshnessFixture {
    private MaterializationFreshnessFixture() { }

    static DefinitionRevision definition(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            MaterializationId object, MaterializationKind kind, String sql, DynamicRbacAccessControl access) {
        try (var query = new Read(fixture, fixture.actor().userIdentity().principal(), access)) {
            var actor = query.session();
            var principal = new Principal(actor.userIdentity().principal());
            var planned = query.planner().plan(new PlanningRequest(object, kind, org.pangrova.materialization.api.enums.RefreshMode.FULL, sql, principal,
                    actor.userIdentity().groups(), 1, actor.sessionProperties()));
            return new DefinitionRevision(object, 1, sql, planned.binding(), planned.outputSchema(),
                    planned.sourceVector().snapshots().keySet(), planned.dependencies(), planned.policySnapshot(),
                    SecurityMode.DEFINER, principal, actor.userIdentity().groups(), actor.sessionProperties(), Instant.now());
        }
    }

    static void verify(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repository, Generation published, Table source,
            DynamicRbacAccessControl access) throws Exception {
        var object = published.object();
        var header = repository.findObject(object).orElseThrow();
        var user = fixture.actor().userIdentity().principal();
        SuspendedPublicationFixture.grantLogical(fixture, user, object.name().parts());
        assertThat(repository.findStatus(object).orElseThrow().published().orElseThrow().sources())
                .isEqualTo(published.sourceVector());
        try (var query = new Read(fixture, user, access)) {
            var reader = new MaterializationStatusReader(repository, access);
            var context = query.context();
            var shown = reader.published(context, header.kind(), Optional.empty());
            assertThat(shown.rows()).singleElement().satisfies(row -> {
                assertThat(row.getString("source_freshness")).isEqualTo("NOT_OBSERVED");
                assertThat(row.getString("source_observed_at")).isNull();
            });
            requireFreshness(reader.describe(context, header.kind(), object, query::planner).rows().get(0), "CURRENT");
        }
        source.refresh();
        long before = source.currentSnapshot().snapshotId();
        source.newAppend().appendFile(AffectedKeyInsertReadFenceIntegrationTest.rawFile(source, 2, "y", 5)).commit();
        try (var query = new Read(fixture, user, access)) {
            var reader = new MaterializationStatusReader(repository, access);
            requireFreshness(reader.describe(query.context(), header.kind(), object, query::planner).rows().get(0), "CHANGED");
        }
        verifyPolicyDrift(fixture, repository, header, user, access);
        // An ordinary reader of the output is not thereby entitled to source metadata.
        String readerName = "freshness-output-reader";
        SuspendedPublicationFixture.grantLogical(fixture, readerName, object.name().parts());
        try (var query = new Read(fixture, readerName, access)) {
            var reader = new MaterializationStatusReader(repository, access);
            var row = reader.describe(query.context(), header.kind(), object,
                    () -> { throw new AssertionError("Non-definer must not start source observation"); }).rows().get(0);
            assertThat(row.getString("source_freshness")).isEqualTo("UNKNOWN");
            assertThat(row.getString("source_observed_at")).isNull();
        }
        // Only this temporary fixture's expired history is removed; no product data is touched.
        source.refresh();
        source.expireSnapshots().expireSnapshotId(before).commit();
        source.refresh();
        assertThat(source.snapshot(before)).isNull();
        try (var query = new Read(fixture, user, access)) {
            var row = new MaterializationStatusReader(repository, access)
                    .describe(query.context(), header.kind(), object, query::planner).rows().get(0);
            assertThat(row.getString("source_freshness")).isEqualTo("UNKNOWN");
            assertThat(row.getString("source_observed_at")).isNull();
        }
    }

    private static void verifyPolicyDrift(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repository,
            org.pangrova.materialization.api.domain.MaterializationObject header,
            String user, DynamicRbacAccessControl access) {
        var policies = new org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore(fixture.db());
        var name = "freshness-policy-" + UUID.randomUUID();
        policies.savePolicy(new org.pangrova.security.api.rowfilter.RowPolicy(0, name, "lake", "raw", "events",
                "id > 0", java.util.List.of(), true, 1, null));
        try (var query = new Read(fixture, user, access)) {
            var row = new MaterializationStatusReader(repository, access)
                    .describe(query.context(), header.kind(), header.id(), query::planner).rows().get(0);
            assertThat(row.getString("source_freshness")).isEqualTo("UNKNOWN");
            assertThat(row.getString("source_observed_at")).isNull();
        } finally {
            policies.getPolicies("lake", "raw", "events").stream()
                    .filter(policy -> name.equals(policy.policyName()))
                    .forEach(policy -> policies.deletePolicy(policy.policyId()));
        }
    }

    private static void requireFreshness(TypedRow row, String state) {
        assertThat(row.getString("source_freshness")).isEqualTo(state);
        assertThat(row.getString("source_observed_at")).isNotBlank();
        assertThat(Instant.parse(row.getString("source_observed_at"))).isAfterOrEqualTo(
                Instant.parse(row.getString("published_at")));
    }

    private static final class Read implements AutoCloseable {
        private final AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture;
        private final TestConnectorQuery lifetime;
        private final QuerySession session;
        private final DynamicRbacAccessControl access;

        private Read(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, String user,
                DynamicRbacAccessControl access) {
            this.fixture = fixture;
            this.access = access;
            var original = fixture.actor();
            Map<String, String> properties = original.sessionProperties();
            String id = "freshness-" + UUID.randomUUID();
            lifetime = new TestConnectorQuery(id, user, original.tenantId(), properties);
            session = new QuerySession(id, properties, new UserIdentity(user, Set.of(), Map.of(), Instant.EPOCH),
                    original.tenantId(), Optional.empty(), original.traceContext(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(lifetime.authority());
            fixture.metadata().beginQuery(lifetime.metadataSession());
        }

        QuerySession session() { return session; }

        StatementExecutionContext context() { return new StatementExecutionContext(null, session.queryId(), session); }

        CoordinatorMaterializationPlanner planner() {
            return new CoordinatorMaterializationPlanner(fixture.compiler(session), session, fixture.registry(),
                    new JdbcMaterializationCatalog(fixture.db()),
                    new org.pangrova.materialization.api.domain.TenantId(session.tenantId()), access);
        }

        @Override
        public void close() {
            lifetime.seal();
            fixture.metadata().cleanupQuery(lifetime.authority());
            lifetime.retire();
        }
    }
}
