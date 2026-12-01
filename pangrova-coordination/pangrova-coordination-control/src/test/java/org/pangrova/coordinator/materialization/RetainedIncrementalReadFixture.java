package org.pangrova.coordinator.materialization;

import org.apache.iceberg.Table;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Role;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationPlanAdmissions;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadReleases;
import org.pangrova.query.api.session.QuerySession;

import javax.sql.DataSource;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Shared original generation, admitted child query and exact release oracle for incremental fixtures. */
final class RetainedIncrementalReadFixture {
    private RetainedIncrementalReadFixture() {}

    record Context(AffectedKeyInsertReadFenceIntegrationTest.Fixture original,
            JdbcMaterializationRepository repository, IcebergMaterializationSourceProvider provider,
            JdbcMaterializationPlanAdmissions admissions, DefinitionRevision definition, Generation published,
            PhysicalTableRef destination, long epoch) {}

    @FunctionalInterface
    interface Work {
        void run(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture) throws Exception;
    }

    static void withChild(Context context, Work work) throws Exception {
        var old = context.original();
        var actor = old.actor();
        var lifetime = new TestConnectorQuery("incremental-retained-" + UUID.randomUUID(),
                actor.userIdentity().principal(), actor.tenantId(), actor.sessionProperties());
        old.metadata().beginQuery(lifetime.metadataSession());
        try {
            var nextActor = new QuerySession(lifetime.authority().queryId(), actor.sessionProperties(),
                    actor.userIdentity(), actor.tenantId(), Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture())
                    .withQueryAuthority(lifetime.authority()).withInternalMaterializationExecution();
            work.run(new AffectedKeyInsertReadFenceIntegrationTest.Fixture(
                    old.db(), old.sdk(), old.registry(), old.metadata(), nextActor));
        } finally {
            lifetime.seal();
            old.metadata().cleanupQuery(lifetime.authority());
            lifetime.retire();
        }
    }

    static void verifyRelease(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            IcebergMaterializationSourceProvider provider, Table source, Table base, AttemptId id) throws Exception {
        var db = fixture.db();
        var store = new JdbcMaterializationRetainedReadReleases(db);
        var original = new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow();
        assertThat(original.states().values()).containsOnly(MaterializationRetainedReadHoldStore.State.HELD);
        assertThat(count(db, id, "SELECT count(*) FROM materialization.source_pins WHERE attempt_id=?")).isZero();
        assertBaseReader(db, id, true);
        var first = store.begin(id, Role.BEFORE);
        assertThat(provider.releaseRetainedRead(first.request()).matches(first.request())).isTrue();
        var recovered = new CoordinatorRetainedReadRelease(fixture.registry(),
                new JdbcMaterializationRetainedReadReleases(db));
        assertThat(recovered.release(id, Role.BEFORE).id()).isEqualTo(first.id());
        assertBaseReader(db, id, true);
        assertThat(recovered.release(id, Role.TARGET).confirmed()).isTrue();
        assertBaseReader(db, id, true);
        assertThat(recovered.release(id, Role.BASE_PHYSICAL).confirmed()).isTrue();
        assertBaseReader(db, id, false);
        assertThat(count(db, id, "SELECT count(*) FROM materialization.retained_read_release_completions WHERE attempt_id=?"))
                .isOne();
        assertThat(new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow()).isEqualTo(original);
        for (var role : original.reservation().scope().roles()) {
            var selection = original.reservation().selection(role);
            var table = role == Role.BASE_PHYSICAL ? base : source;
            table.refresh();
            String tag = "pangrova_materialization_" + Sha256Digests.sha256Hex(
                    selection.expectedPin(original.reservation().scope()).pinOwner()).substring(0, 32)
                    + '_' + selection.selectedSnapshot();
            assertThat(table.refs()).doesNotContainKey(tag);
            assertThat(table.snapshot(selection.selectedSnapshot())).isNotNull();
        }
    }

    private static void assertBaseReader(DataSource db, AttemptId id, boolean expected) throws java.sql.SQLException {
        assertThat(count(db, id, """
                SELECT count(*) FROM materialization.reader_pins p
                WHERE p.reader_kind='REFRESH_ATTEMPT' AND p.reader_id=CAST(? AS text)
                """)).isEqualTo(expected ? 1 : 0);
    }

    private static long count(DataSource db, AttemptId id, String sql) throws java.sql.SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(sql)) {
            query.setObject(1, id.value());
            try (var rows = query.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }
}
