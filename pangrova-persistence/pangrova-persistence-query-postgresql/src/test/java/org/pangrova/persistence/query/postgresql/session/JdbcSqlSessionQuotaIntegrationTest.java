package org.pangrova.persistence.query.postgresql.session;

import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class JdbcSqlSessionQuotaIntegrationTest extends ContainerTestBase {
    private static final Duration LIFETIME = Duration.ofMinutes(5);

    @Test
    void activeOwnerQuotaIsSharedAcrossCoordinatorsAndExpiresOrCloses() throws Exception {
        verifyOwnerQuota(MigratedPostgres.create());
    }

    @Test
    void activeTenantQuotaBoundsMultipleOwnersAndRejectsStaleTransactions() throws Exception {
        verifyTenantQuota(MigratedPostgres.create());
    }

    @Test
    void replayHorizonIsImmutableAndAdmissionWaitDoesNotConsumeLifetime() throws Exception {
        verifyHorizon(MigratedPostgres.create());
    }

    @Test
    void expiredAcceptedIdentityDoesNotCompareOrReplayTheRequest() throws Exception {
        verifyExpiredIdentity(MigratedPostgres.create().unwrap(PGSimpleDataSource.class));
    }

    static void verifyExpiredIdentity(PGSimpleDataSource source) throws SQLException {
        var store = new JdbcSqlSessionStore(source);
        var owner = new SqlSessionState.Owner("replay-horizon", "alice");
        var request = request("retained-key", LIFETIME);
        var opened = store.openOrReplay(owner, request);
        var set = new SqlSessionState.Mutation("accepted", opened.selection(), "schema", "updated");
        var changedSet = new SqlSessionState.Mutation("accepted", opened.selection(), "schema", "other");
        var accepted = store.set(owner, set);
        var key = new SqlSessionState.ReceiptKey(opened.selection().sessionId(), "accepted");
        store.close(owner, key.sessionId());
        assertThat(store.openOrReplay(owner, request)).isEqualTo(opened);
        assertThat(store.mutationReceipt(owner, key)).contains(accepted);
        assertThatThrownBy(() -> store.set(owner, changedSet)).isInstanceOfSatisfying(SqlSessionException.class,
                failure -> assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.MUTATION_CONFLICT));

        // Each test owns its database. Advance only this datasource's SQL observation clock;
        // leave the production replay predicate, immutable receipts and triggers in place.
        String schema = source.getCurrentSchema();
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE FUNCTION clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE
                    AS $$ SELECT pg_catalog.clock_timestamp() + interval '8 days' $$
                    """);
        }
        source.setCurrentSchema(schema + ",pg_catalog");
        try {
            requireExpired(() -> store.openOrReplay(owner, request));
            requireExpired(() -> store.openOrReplay(owner, new SqlSessionState.Open(request.keyDigest(),
                    Map.of("schema", "other"), request.lifetimeMillis() + 1)));
            requireExpired(() -> store.set(owner, set));
            requireExpired(() -> store.set(owner, changedSet));
            requireExpired(() -> store.mutationReceipt(owner, key));
            assertThat(store.mutationReceipt(owner, new SqlSessionState.ReceiptKey(key.sessionId(), "missing")))
                    .isEmpty();
            assertThat(store.mutationReceipt(new SqlSessionState.Owner("other-tenant", "alice"), key)).isEmpty();
        } finally {
            source.setCurrentSchema(schema);
        }
        // Advancing the observation clock did not rewrite or reissue the historical identity.
        assertThat(store.openOrReplay(owner, request)).isEqualTo(opened);
        assertThat(store.mutationReceipt(owner, key)).contains(accepted);
    }

    private static void requireExpired(Runnable operation) {
        assertThatThrownBy(operation::run).isInstanceOfSatisfying(SqlSessionException.class,
                failure -> assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.RECEIPT_EXPIRED));
    }

    static void verifyOwnerQuota(DataSource source) throws Exception {
        var a = new JdbcSqlSessionStore(source);
        var b = new JdbcSqlSessionStore(source);
        var owner = new SqlSessionState.Owner("quota-owner-" + UUID.randomUUID(), "alice");
        var originalRequest = request("initial", LIFETIME);
        var original = a.openOrReplay(owner, originalRequest);
        for (int i = 0; i < 6; i++) a.open(owner, Map.of(), LIFETIME);
        List<Callable<Object>> requests = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            var opening = request("competing-" + i, LIFETIME);
            var store = i % 2 == 0 ? a : b;
            requests.add(() -> result(() -> store.openOrReplay(owner, opening)));
        }
        assertOneWinner(race(requests), requests.size() - 1);
        // At quota an exact open replay is not a new session; changed request stays a conflict.
        assertThat(b.openOrReplay(owner, originalRequest)).isEqualTo(original);
        assertThatThrownBy(() -> b.openOrReplay(owner, new SqlSessionState.Open(originalRequest.keyDigest(),
                Map.of("schema", "changed"), originalRequest.lifetimeMillis())))
                .isInstanceOfSatisfying(SqlSessionException.class,
                        failure -> assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.OPEN_CONFLICT));
        requireQuota(() -> b.open(owner, Map.of(), LIFETIME));
        var mutated = a.set(owner, new SqlSessionState.Mutation("accepted", original.selection(), "schema", "updated"));
        a.close(owner, original.selection().sessionId());
        assertThat(b.openOrReplay(owner, originalRequest)).isEqualTo(original);
        assertThat(b.mutationReceipt(owner, new SqlSessionState.ReceiptKey(original.selection().sessionId(), "accepted")))
                .contains(mutated);
        var expiring = b.open(owner, Map.of(), Duration.ofSeconds(1));
        requireQuota(() -> a.open(owner, Map.of(), LIFETIME));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThatThrownBy(() -> a.activeHead(owner, expiring.selection().sessionId()))
                        .isInstanceOfSatisfying(SqlSessionException.class,
                                failure -> assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE)));
        assertThat(a.open(owner, Map.of(), LIFETIME)).isNotNull();
        requireQuota(() -> b.open(owner, Map.of(), LIFETIME));
    }

    static void verifyTenantQuota(DataSource source) throws Exception {
        var a = new JdbcSqlSessionStore(source);
        var b = new JdbcSqlSessionStore(source);
        String tenant = "quota-tenant-" + UUID.randomUUID();
        var firstOwner = new SqlSessionState.Owner(tenant, "owner-0");
        var first = a.open(firstOwner, Map.of(), LIFETIME);
        // Distinct active principals, same durable tenant budget.
        for (int i = 1; i < 127; i++) {
            a.open(new SqlSessionState.Owner(tenant, "owner-" + i), Map.of(), LIFETIME);
        }
        var candidateA = new SqlSessionState.Owner(tenant, "candidate-a");
        var candidateB = new SqlSessionState.Owner(tenant, "candidate-b");
        assertOneWinner(race(List.of(
                () -> result(() -> a.open(candidateA, Map.of(), LIFETIME)),
                () -> result(() -> b.open(candidateB, Map.of(), LIFETIME)))), 1);
        requireQuota(() -> a.open(new SqlSessionState.Owner(tenant, "other"), Map.of(), LIFETIME));
        a.close(firstOwner, first.selection().sessionId());
        assertThat(b.open(new SqlSessionState.Owner(tenant, "after-close"), Map.of(), LIFETIME)).isNotNull();
        // An existing repeatable-read snapshot cannot ignore a newly committed admission.
        var separate = new SqlSessionState.Owner("quota-stale-" + UUID.randomUUID(), "alice");
        try (var stale = source.getConnection()) {
            stale.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            stale.setAutoCommit(false);
            try (var statement = stale.prepareStatement("SELECT count(*) FROM sql_sessions")) {
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                }
            }
            b.open(separate, Map.of(), LIFETIME);
            try (var insert = stale.prepareStatement("""
                    INSERT INTO sql_sessions(session_id, tenant_id, principal, current_revision, opened_at, expires_at)
                    VALUES (?, ?, ?, 0, statement_timestamp(), statement_timestamp() + interval '5 minutes')
                    """)) {
                insert.setObject(1, UUID.randomUUID());
                insert.setString(2, separate.tenantId());
                insert.setString(3, "bob");
                assertThatThrownBy(insert::executeUpdate).isInstanceOfSatisfying(SQLException.class,
                        error -> assertThat(error.getSQLState()).isEqualTo("40001"));
            } finally {
                stale.rollback();
            }
        }
    }

    static void verifyHorizon(DataSource source) throws Exception {
        var store = new JdbcSqlSessionStore(source);
        var owner = new SqlSessionState.Owner("quota-horizon-" + UUID.randomUUID(), "alice");
        var request = request("marker", LIFETIME);
        var opened = store.openOrReplay(owner, request);
        try (var connection = source.getConnection();
             var statement = connection.prepareStatement("""
                     SELECT expires_at, receipt_replay_until,
                         sql_session_receipt_replay_allowed(receipt_replay_until,
                             receipt_replay_until - interval '1 microsecond') AS before,
                         sql_session_receipt_replay_allowed(receipt_replay_until, receipt_replay_until) AS at,
                         sql_session_receipt_replay_allowed(receipt_replay_until,
                             receipt_replay_until + interval '1 microsecond') AS after,
                         sql_session_receipt_replay_allowed(NULL, clock_timestamp()) AS legacy
                     FROM sql_sessions WHERE session_id = ?
                     """)) {
            statement.setObject(1, opened.selection().sessionId());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var expiry = rows.getObject("expires_at", OffsetDateTime.class).toInstant();
                var horizon = rows.getObject("receipt_replay_until", OffsetDateTime.class).toInstant();
                assertThat(horizon).isEqualTo(expiry.plus(Duration.ofDays(7)));
                assertThat(rows.getBoolean("before")).isTrue();
                assertThat(rows.getBoolean("at")).isFalse();
                assertThat(rows.getBoolean("after")).isFalse();
                assertThat(rows.getBoolean("legacy")).isTrue();
            }
            try (var update = connection.prepareStatement("""
                     UPDATE sql_sessions SET receipt_replay_until = NULL WHERE session_id = ?
                     """)) {
                update.setObject(1, opened.selection().sessionId());
                assertThatThrownBy(update::executeUpdate).isInstanceOf(SQLException.class);
            }
        }
        store.close(owner, opened.selection().sessionId());
        assertThat(store.openOrReplay(owner, request)).isEqualTo(opened);
        // Hold the actual tenant admission row and release after one requested lifespan.
        var pool = Executors.newSingleThreadExecutor();
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try (var lock = connection.prepareStatement("""
                    SELECT tenant_scope FROM sql_session_tenant_admission WHERE tenant_id = ? FOR UPDATE
                    """)) {
                lock.setString(1, owner.tenantId());
                try (var rows = lock.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                }
            }
            var blocked = new CountDownLatch(1);
            var waiting = pool.submit(() -> {
                blocked.countDown();
                return store.open(owner, Map.of(), Duration.ofSeconds(1));
            });
            assertThat(blocked.await(5, TimeUnit.SECONDS)).isTrue();
            await().during(Duration.ofMillis(1200)).atMost(Duration.ofSeconds(4))
                    .until(() -> !waiting.isDone());
            connection.commit();
            var openedAfterWait = waiting.get(5, TimeUnit.SECONDS);
            assertThat(store.current(owner, openedAfterWait.selection())).isEqualTo(openedAfterWait);
        } finally {
            pool.shutdownNow();
            assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static List<Object> race(List<Callable<Object>> actions) throws Exception {
        var pool = Executors.newFixedThreadPool(actions.size());
        var ready = new CountDownLatch(actions.size());
        var go = new CountDownLatch(1);
        try {
            var futures = new ArrayList<java.util.concurrent.Future<Object>>();
            for (var action : actions) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    if (!go.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Fixture gate timed out");
                    return action.call();
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            var results = new ArrayList<>();
            for (var future : futures) results.add(future.get(15, TimeUnit.SECONDS));
            return results;
        } finally {
            go.countDown();
            pool.shutdownNow();
            assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static Object result(Callable<SqlSessionState> action) throws Exception {
        try {
            return action.call();
        } catch (SqlSessionException failure) {
            return failure.reason();
        }
    }

    private static void assertOneWinner(List<Object> results, int blocked) {
        assertThat(results).filteredOn(SqlSessionState.class::isInstance).hasSize(1);
        assertThat(results).filteredOn(SqlSessionFailureReason.ACTIVE_QUOTA::equals).hasSize(blocked);
    }

    private static void requireQuota(Callable<SqlSessionState> action) {
        assertThatThrownBy(action::call).isInstanceOfSatisfying(SqlSessionException.class,
                error -> assertThat(error.reason()).isEqualTo(SqlSessionFailureReason.ACTIVE_QUOTA));
    }

    private static SqlSessionState.Open request(String name, Duration lifetime) {
        var digest = Sha256Digests.sha256().digest(name.getBytes(StandardCharsets.UTF_8));
        return new SqlSessionState.Open(HexFormat.of().formatHex(digest), Map.of("schema", "initial"),
                lifetime.toMillis());
    }
}
