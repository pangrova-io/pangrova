package org.pangrova.persistence.query.postgresql.session;

import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.junit.jupiter.api.Test;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class JdbcSqlSessionStoreIntegrationTest extends ContainerTestBase {
    private static final SqlSessionState.Owner ALICE = new SqlSessionState.Owner("tenant-1", "alice");
    private static final SqlSessionState.Owner OTHER_TENANT = new SqlSessionState.Owner("tenant-2", "alice");
    private static final SqlSessionState.Owner BOB = new SqlSessionState.Owner("tenant-1", "bob");
    private static final Duration LIFETIME = Duration.ofMinutes(5);

    @Test
    void revisionsAndReceiptsSurviveCoordinatorReplacementAndClosure() throws Exception {
        verifyDurability(MigratedPostgres.create());
    }

    @Test
    void concurrentWritersAndDatabaseFences() throws Exception {
        verifyCompetition(MigratedPostgres.create());
    }

    @Test
    void databaseClockExpiresSessionsAndKeepsAcceptedReceipts() throws Exception {
        verifyExpiry(MigratedPostgres.create());
    }

    static void verifyDurability(DataSource dataSource) {
        var first = new JdbcSqlSessionStore(dataSource);
        var second = new JdbcSqlSessionStore(dataSource);
        var opened = first.open(ALICE, Map.of("catalog", "warehouse", "schema", "sales"), LIFETIME);
        var another = first.open(ALICE, Map.of("catalog", "independent"), LIFETIME);
        assertThat(another.selection().sessionId()).isNotEqualTo(opened.selection().sessionId());
        assertThatThrownBy(() -> second.current(BOB, opened.selection()))
                .isInstanceOfSatisfying(SqlSessionException.class,
                        error -> assertThat(error.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE));
        assertThatThrownBy(() -> second.current(OTHER_TENANT, opened.selection()))
                .isInstanceOfSatisfying(SqlSessionException.class,
                        error -> assertThat(error.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE));
        assertThatThrownBy(() -> first.open(ALICE, Map.of("tenant_id", "tenant-2"), LIFETIME))
                .isInstanceOf(IllegalArgumentException.class);

        var change = new SqlSessionState.Mutation("accepted-q1", opened.selection(), "SCHEMA", "analytics");
        var accepted = first.set(ALICE, change);
        assertThat(accepted.selection().revision()).isEqualTo(1);
        assertThat(accepted.properties()).containsEntry("schema", "analytics");
        assertThat(second.current(ALICE, accepted.selection())).isEqualTo(accepted);
        assertThat(second.current(ALICE, another.selection())).isEqualTo(another);
        assertThatThrownBy(() -> second.current(ALICE, opened.selection()))
                .isInstanceOfSatisfying(SqlSessionException.class,
                        error -> assertThat(error.reason()).isEqualTo(SqlSessionFailureReason.REVISION_CONFLICT));
        var next = second.set(ALICE, new SqlSessionState.Mutation(
                "accepted-q2", accepted.selection(), "timezone", "UTC"));
        assertThat(next.selection().revision()).isEqualTo(2);
        assertThat(second.set(ALICE, change)).isEqualTo(accepted);
        assertThatThrownBy(() -> second.set(ALICE,
                new SqlSessionState.Mutation("accepted-q1", opened.selection(), "schema", "wrong")))
                .isInstanceOfSatisfying(SqlSessionException.class,
                        error -> assertThat(error.reason()).isEqualTo(SqlSessionFailureReason.MUTATION_CONFLICT));
        first.close(ALICE, opened.selection().sessionId());
        second.close(ALICE, opened.selection().sessionId());
        assertThat(second.set(ALICE, change)).isEqualTo(accepted);
        assertThatThrownBy(() -> second.current(ALICE, next.selection()))
                .isInstanceOfSatisfying(SqlSessionException.class,
                        error -> assertThat(error.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE));
        assertThatThrownBy(() -> second.set(ALICE,
                new SqlSessionState.Mutation("post-close", next.selection(), "schema", "closed")))
                .isInstanceOfSatisfying(SqlSessionException.class,
                        error -> assertThat(error.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE));
        assertThat(opened.properties()).containsEntry("schema", "sales");
    }

    static void verifyCompetition(DataSource source) throws Exception {
        var store = new JdbcSqlSessionStore(source);
        var opened = store.open(ALICE, Map.of("schema", "before"), LIFETIME);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var gate = new CyclicBarrier(2);
            var left = new SqlSessionState.Mutation("left", opened.selection(), "schema", "left");
            var right = new SqlSessionState.Mutation("right", opened.selection(), "schema", "right");
            var a = executor.submit(attempt(source, gate, left));
            var b = executor.submit(attempt(source, gate, right));
            var results = java.util.List.of(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
            assertThat(results).filteredOn(SqlSessionState.class::isInstance).hasSize(1);
            assertThat(results).filteredOn(SqlSessionFailureReason.REVISION_CONFLICT::equals).hasSize(1);
            var committed = (SqlSessionState) results.stream().filter(SqlSessionState.class::isInstance)
                    .findFirst().orElseThrow();
            assertThat(committed.selection().revision()).isEqualTo(1);
            var winner = committed.properties().get("schema").equals("left") ? left : right;
            assertThat(new JdbcSqlSessionStore(source).set(ALICE, winner)).isEqualTo(committed);
            assertThat(new JdbcSqlSessionStore(source).current(ALICE, committed.selection())).isEqualTo(committed);

            try (var connection = source.getConnection();
                 var bad = connection.prepareStatement(
                         "UPDATE sql_session_revisions SET properties='{}'::jsonb WHERE session_id=? AND revision=1");
                 var count = connection.prepareStatement(
                         "SELECT count(*) FROM sql_session_revisions WHERE session_id=?")) {
                bad.setObject(1, opened.selection().sessionId());
                assertThatThrownBy(bad::executeUpdate).isInstanceOf(SQLException.class);
                count.setObject(1, opened.selection().sessionId());
                try (var rows = count.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isEqualTo(2);
                }
            }
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static Callable<Object> attempt(DataSource source, CyclicBarrier gate, SqlSessionState.Mutation mutation) {
        return () -> {
            gate.await(10, TimeUnit.SECONDS);
            try {
                return new JdbcSqlSessionStore(source).set(ALICE, mutation);
            } catch (SqlSessionException conflict) {
                return conflict.reason();
            }
        };
    }

    static void verifyExpiry(DataSource source) {
        var store = new JdbcSqlSessionStore(source);
        var opened = store.open(ALICE, Map.of("locale", "en"), Duration.ofSeconds(1));
        var mutation = new SqlSessionState.Mutation("before-expiry", opened.selection(), "locale", "zh-CN");
        var accepted = store.set(ALICE, mutation);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThatThrownBy(() -> store.current(ALICE, accepted.selection()))
                        .isInstanceOfSatisfying(SqlSessionException.class, error ->
                                assertThat(error.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE)));
        var replacement = new JdbcSqlSessionStore(source);
        var expiredMutation = new SqlSessionState.Mutation(
                "after-expiry", accepted.selection(), "locale", "en-US");
        assertThatThrownBy(() -> replacement.set(ALICE, expiredMutation))
                .isInstanceOfSatisfying(SqlSessionException.class, error ->
                        assertThat(error.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE));
        assertThat(replacement.mutationReceipt(ALICE, new SqlSessionState.ReceiptKey(
                opened.selection().sessionId(), expiredMutation.operationId()))).isEmpty();
        assertThat(replacement.set(ALICE, mutation)).isEqualTo(accepted);
        replacement.close(ALICE, opened.selection().sessionId());
        replacement.close(ALICE, opened.selection().sessionId());
        assertThat(replacement.set(ALICE, mutation)).isEqualTo(accepted);
    }
}
