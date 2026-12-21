package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadReleaseStore.PendingMember;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationPlanAdmissions;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadReleases;
import org.pangrova.query.api.session.QuerySession;

import javax.sql.DataSource;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
        var leases = org.pangrova.materialization.usecase.ReaderPinLeases.forActiveQueries(context.repository(), java.time.Instant::now);
        SuspendedPublicationFixture.grantLogical(old, actor.userIdentity().principal(), context.published().object().name().parts());
        old.metadata().beginQuery(lifetime.metadataSession());
        try {
            var nextActor = new QuerySession(lifetime.authority().queryId(), actor.sessionProperties(),
                    actor.userIdentity(), actor.tenantId(), Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                    .withQueryAuthority(lifetime.authority()).withInternalMaterializationExecution();
            work.run(new AffectedKeyInsertReadFenceIntegrationTest.Fixture(
                    old.db(), old.sdk(), old.registry(), old.metadata(), nextActor, Optional.of(leases)));
        } finally {
            lifetime.seal();
            old.metadata().cleanupQuery(lifetime.authority());
            lifetime.retire();
            leases.release(new org.pangrova.execution.api.identity.QueryId(lifetime.authority().queryId()));
        }
    }

    static PublishedMaterializationBaseRead originalBase(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            Generation generation) {
        var actor = fixture.actor();
        var requester = new QuerySession(actor.queryId(), actor.sessionProperties(), actor.userIdentity(),
                actor.tenantId(), actor.queryAuthority(), actor.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        return PublishedMaterializationBaseRead.observe(generation, requester, fixture.registry(),
                new org.pangrova.persistence.materialization.postgresql.JdbcNativeMaterializationCommits(fixture.db()),
                fixture::compiler, fixture.sourceAuthority());
    }

    static void requireNoReleaseCandidate(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            AttemptId id) throws Exception {
        var store = new JdbcMaterializationRetainedReadReleases(fixture.db());
        assertThat(store.pendingAfter(Optional.empty(), 16)).isEmpty();
        assertThat(new CoordinatorRetainedReadRelease(fixture.registry(), store).sweep(1).examined()).isZero();
        assertThat(count(fixture.db(), id, "SELECT count(*) FROM materialization.retained_read_releases WHERE attempt_id=?"))
                .isZero();
        assertBaseReader(fixture.db(), id, true);
    }

    /** Exercises the actual bounded leader maintenance edge against real PG and official JDBC catalog CAS. */
    static void verifyMaintenanceRelease(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            IcebergMaterializationSourceProvider provider, Table source, Table base, AttemptId id) throws Exception {
        var db = fixture.db();
        var store = new JdbcMaterializationRetainedReadReleases(db);
        var original = new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow();
        assertThat(store.pendingAfter(Optional.empty(), 3)).containsExactly(
                new PendingMember(id, RetainedReadRole.TARGET), new PendingMember(id, RetainedReadRole.BEFORE),
                new PendingMember(id, RetainedReadRole.BASE_PHYSICAL));
        assertThatThrownBy(() -> store.pendingAfter(Optional.empty(), 0)).hasMessageContaining("page size");
        assertThatThrownBy(() -> store.pendingAfter(Optional.empty(), 257)).hasMessageContaining("page size");
        assertBaseReader(db, id, true);

        // Real tag removal succeeded, but the original durable acknowledgement was lost.
        var intent = store.begin(id, RetainedReadRole.TARGET);
        assertThat(provider.releaseRetainedRead(intent.request()).matches(intent.request())).isTrue();
        var maintenance = new CoordinatorRetainedReadRelease(fixture.registry(), store);
        assertThat(maintenance.sweep(1)).isEqualTo(new CoordinatorRetainedReadRelease.SweepReport(1, 1, 0));
        assertThat(store.begin(id, RetainedReadRole.TARGET).id()).isEqualTo(intent.id());
        assertBaseReader(db, id, true);

        // A temporary reversible rename of our own isolated source makes BEFORE unavailable.
        // The healthy BASE must still be examined on the next page; it cannot release the reader alone.
        var name = TableIdentifier.of(original.reservation().selection(RetainedReadRole.BEFORE).source().schema(),
                original.reservation().selection(RetainedReadRole.BEFORE).source().table());
        var temporary = TableIdentifier.of(name.namespace(), "release_retry_" + UUID.randomUUID().toString().replace("-", ""));
        fixture.sdk().renameTable(name, temporary);
        try {
            assertThat(maintenance.sweep(1)).isEqualTo(new CoordinatorRetainedReadRelease.SweepReport(1, 0, 1));
            assertThat(maintenance.sweep(1)).isEqualTo(new CoordinatorRetainedReadRelease.SweepReport(1, 1, 0));
            assertThat(store.begin(id, RetainedReadRole.BEFORE).confirmed()).isFalse();
            assertThat(store.begin(id, RetainedReadRole.BASE_PHYSICAL).confirmed()).isTrue();
            assertBaseReader(db, id, true);
        } finally {
            fixture.sdk().renameTable(temporary, name);
        }
        // End of the page order wraps, so the original unconfirmed BEFORE cannot starve.
        assertThat(maintenance.sweep(1).examined()).isZero();
        confirmConcurrentRetry(fixture, maintenance);
        assertThat(maintenance.sweep(1).examined()).isZero();
        assertThat(store.pendingAfter(Optional.empty(), 3)).isEmpty();
        verifyReleased(fixture, source, base, id, original);
    }

    private static void confirmConcurrentRetry(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            CoordinatorRetainedReadRelease maintenance) throws Exception {
        var peer = new CoordinatorRetainedReadRelease(fixture.registry(),
                new JdbcMaterializationRetainedReadReleases(fixture.db()));
        var start = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> {
                start.await();
                return maintenance.sweep(1);
            });
            var second = pool.submit(() -> {
                start.await();
                return peer.sweep(1);
            });
            start.countDown();
            var a = first.get(30, TimeUnit.SECONDS);
            var b = second.get(30, TimeUnit.SECONDS);
            assertThat(a.confirmed() + b.confirmed()).isGreaterThanOrEqualTo(1);
            // An exact metadata CAS loser may be reported as retryable; positive completion is the oracle.
            assertThat(a.failed() + b.failed()).isLessThanOrEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    static void verifyRelease(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            IcebergMaterializationSourceProvider provider, Table source, Table base, AttemptId id) throws Exception {
        var db = fixture.db();
        var store = new JdbcMaterializationRetainedReadReleases(db);
        var original = new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow();
        assertThat(original.states().values()).containsOnly(RetainedReadHoldState.HELD);
        assertThat(count(db, id, "SELECT count(*) FROM materialization.source_pins WHERE attempt_id=?")).isZero();
        assertBaseReader(db, id, true);
        var first = store.begin(id, RetainedReadRole.BEFORE);
        assertThat(provider.releaseRetainedRead(first.request()).matches(first.request())).isTrue();
        var recovered = new CoordinatorRetainedReadRelease(fixture.registry(),
                new JdbcMaterializationRetainedReadReleases(db));
        assertThat(recovered.release(id, RetainedReadRole.BEFORE).id()).isEqualTo(first.id());
        assertBaseReader(db, id, true);
        assertThat(recovered.release(id, RetainedReadRole.TARGET).confirmed()).isTrue();
        assertBaseReader(db, id, true);
        assertThat(recovered.release(id, RetainedReadRole.BASE_PHYSICAL).confirmed()).isTrue();
        verifyReleased(fixture, source, base, id, original);
    }

    private static void verifyReleased(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, Table source,
            Table base, AttemptId id, MaterializationRetainedReadHoldStore.Recorded original) throws Exception {
        var db = fixture.db();
        assertBaseReader(db, id, false);
        assertThat(count(db, id, "SELECT count(*) FROM materialization.retained_read_release_completions WHERE attempt_id=?"))
                .isOne();
        assertThat(new JdbcMaterializationRetainedReadHolds(db).find(id).orElseThrow()).isEqualTo(original);
        for (var role : original.reservation().scope().roles()) {
            var selection = original.reservation().selection(role);
            var table = role == RetainedReadRole.BASE_PHYSICAL ? base : source;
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
