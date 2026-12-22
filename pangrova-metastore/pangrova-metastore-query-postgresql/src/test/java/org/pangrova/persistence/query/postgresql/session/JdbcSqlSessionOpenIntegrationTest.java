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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class JdbcSqlSessionOpenIntegrationTest extends ContainerTestBase {
    private static final SqlSessionState.Owner ALICE = new SqlSessionState.Owner("tenant-a", "alice");
    private static final SqlSessionState.Owner BOB = new SqlSessionState.Owner("tenant-a", "bob");
    private static final SqlSessionState.Owner OTHER_TENANT = new SqlSessionState.Owner("tenant-b", "alice");

    @Test
    void exactOpenAndMutationReceiptsSurviveTerminalHead() throws Exception {
        verifyLifecycle(MigratedPostgres.create());
    }

    @Test
    void concurrentSameAndConflictingOpenRequestsHaveOneWinner() throws Exception {
        verifyConcurrency(MigratedPostgres.create());
    }

    @Test
    void keyedExpiryAndUnkeyedCompatibilityDoNotReissueSessions() throws Exception {
        verifyExpiry(MigratedPostgres.create());
    }

    @Test
    void fullSizeOwnerIdentitiesAndImmutableDatabaseReceipt() throws Exception {
        verifyOwnerAndDatabase(MigratedPostgres.create());
    }

    static void verifyLifecycle(DataSource source) {
        var first = new JdbcSqlSessionStore(source);
        var second = new JdbcSqlSessionStore(source);
        var request = new SqlSessionState.Open("a".repeat(64), Map.of("catalog", "warehouse", "schema", "old"), 300_000);
        var opened = first.openOrReplay(ALICE, request);
        assertThat(opened.selection().revision()).isZero();
        assertThat(second.openOrReplay(ALICE, request)).isEqualTo(opened);
        assertThat(second.activeHead(ALICE, opened.selection().sessionId())).isEqualTo(opened);
        assertThat(second.openOrReplay(BOB, request).selection().sessionId()).isNotEqualTo(opened.selection().sessionId());
        assertThat(second.openOrReplay(OTHER_TENANT, request).selection().sessionId())
                .isNotEqualTo(opened.selection().sessionId());
        assertThatThrownBy(() -> second.activeHead(BOB, opened.selection().sessionId()))
                .isInstanceOfSatisfying(SqlSessionException.class, failure ->
                        assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE));
        assertThatThrownBy(() -> second.openOrReplay(ALICE,
                new SqlSessionState.Open(request.keyDigest(), Map.of("schema", "changed"), request.lifetimeMillis())))
                .isInstanceOfSatisfying(SqlSessionException.class, failure ->
                        assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.OPEN_CONFLICT));
        assertThatThrownBy(() -> second.openOrReplay(ALICE,
                new SqlSessionState.Open(request.keyDigest(), request.properties(), request.lifetimeMillis() + 1)))
                .isInstanceOfSatisfying(SqlSessionException.class, failure ->
                        assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.OPEN_CONFLICT));

        var mutation = new SqlSessionState.Mutation("q-1", opened.selection(), "schema", "new");
        var accepted = first.set(ALICE, mutation);
        var newer = second.set(ALICE, new SqlSessionState.Mutation("q-2", accepted.selection(), "timezone", "UTC"));
        var receiptKey = new SqlSessionState.ReceiptKey(opened.selection().sessionId(), "q-1");
        assertThat(second.mutationReceipt(ALICE, receiptKey)).hasValue(accepted);
        assertThat(second.mutationReceipt(BOB, receiptKey)).isEmpty();
        assertThat(second.mutationReceipt(OTHER_TENANT, receiptKey)).isEmpty();
        assertThat(second.mutationReceipt(ALICE, new SqlSessionState.ReceiptKey(UUID.randomUUID(), "q-1"))).isEmpty();
        assertThat(second.mutationReceipt(ALICE,
                new SqlSessionState.ReceiptKey(opened.selection().sessionId(), "unknown"))).isEmpty();
        assertThat(second.activeHead(ALICE, opened.selection().sessionId())).isEqualTo(newer);
        assertThat(second.openOrReplay(ALICE, request)).isEqualTo(opened);
        assertThatThrownBy(() -> second.current(ALICE, opened.selection()))
                .isInstanceOfSatisfying(SqlSessionException.class, failure ->
                        assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.REVISION_CONFLICT));
        first.close(ALICE, opened.selection().sessionId());
        second.close(ALICE, opened.selection().sessionId());
        assertThat(second.openOrReplay(ALICE, request)).isEqualTo(opened);
        assertThat(second.mutationReceipt(ALICE, receiptKey)).hasValue(accepted);
        assertThat(second.set(ALICE, mutation)).isEqualTo(accepted);
        assertThatThrownBy(() -> second.activeHead(ALICE, opened.selection().sessionId()))
                .isInstanceOfSatisfying(SqlSessionException.class, failure ->
                        assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE));
    }

    static void verifyConcurrency(DataSource source) throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        try {
            var same = new SqlSessionState.Open("b".repeat(64), Map.of("locale", "en"), 300_000);
            var gate = new CyclicBarrier(2);
            var a = executor.submit(attempt(source, gate, same));
            var b = executor.submit(attempt(source, gate, same));
            var left = a.get(10, TimeUnit.SECONDS);
            var right = b.get(10, TimeUnit.SECONDS);
            assertThat(left).isInstanceOf(SqlSessionState.class).isEqualTo(right);
            var opened = (SqlSessionState) left;
            assertThat(new JdbcSqlSessionStore(source).activeHead(ALICE, opened.selection().sessionId()))
                    .isEqualTo(opened);
            assertHeadCount(source, same, 1);
            var one = new SqlSessionState.Open("c".repeat(64), Map.of("schema", "one"), 300_000);
            var two = new SqlSessionState.Open("c".repeat(64), Map.of("schema", "two"), 300_001);
            var conflictGate = new CyclicBarrier(2);
            var first = executor.submit(attempt(source, conflictGate, one));
            var second = executor.submit(attempt(source, conflictGate, two));
            var competing = List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
            assertThat(competing).filteredOn(SqlSessionState.class::isInstance).hasSize(1);
            assertThat(competing).filteredOn(SqlSessionFailureReason.OPEN_CONFLICT::equals).hasSize(1);
            var winner = (SqlSessionState) competing.stream().filter(SqlSessionState.class::isInstance)
                    .findFirst().orElseThrow();
            var acceptedRequest = winner.properties().equals(one.properties()) ? one : two;
            assertThat(new JdbcSqlSessionStore(source).openOrReplay(ALICE, acceptedRequest)).isEqualTo(winner);
            assertHeadCount(source, acceptedRequest, 1);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static Callable<Object> attempt(DataSource source, CyclicBarrier gate, SqlSessionState.Open request) {
        return () -> {
            gate.await(10, TimeUnit.SECONDS);
            try {
                return new JdbcSqlSessionStore(source).openOrReplay(ALICE, request);
            } catch (SqlSessionException conflict) {
                return conflict.reason();
            }
        };
    }

    private static void assertHeadCount(DataSource source, SqlSessionState.Open request, long count) throws SQLException {
        try (var connection = source.getConnection();
             var statement = connection.prepareStatement(
                     "SELECT count(*) FROM sql_sessions WHERE tenant_id=? AND principal=? AND open_key_sha256=?")) {
            statement.setString(1, ALICE.tenantId());
            statement.setString(2, ALICE.principal());
            statement.setString(3, request.keyDigest());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(count);
            }
        }
    }

    static void verifyExpiry(DataSource source) {
        var store = new JdbcSqlSessionStore(source);
        var request = new SqlSessionState.Open("d".repeat(64), Map.of("timezone", "UTC"), 2_000);
        var initial = store.openOrReplay(ALICE, request);
        var accepted = store.set(ALICE, new SqlSessionState.Mutation(
                "before-expiry", initial.selection(), "timezone", "Asia/Shanghai"));
        var receiptKey = new SqlSessionState.ReceiptKey(initial.selection().sessionId(), "before-expiry");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThatThrownBy(() -> store.activeHead(ALICE, initial.selection().sessionId()))
                        .isInstanceOfSatisfying(SqlSessionException.class, failure ->
                                assertThat(failure.reason()).isEqualTo(SqlSessionFailureReason.UNAVAILABLE)));
        var replacement = new JdbcSqlSessionStore(source);
        assertThat(replacement.openOrReplay(ALICE, request)).isEqualTo(initial);
        assertThat(replacement.mutationReceipt(ALICE, receiptKey)).hasValue(accepted);

        var unkeyed = replacement.open(ALICE, Map.of("schema", "legacy"), Duration.ofMinutes(5));
        var unkeyedAgain = replacement.open(ALICE, Map.of("schema", "legacy"), Duration.ofMinutes(5));
        assertThat(unkeyedAgain.selection().sessionId()).isNotEqualTo(unkeyed.selection().sessionId());
        assertThat(replacement.activeHead(ALICE, unkeyed.selection().sessionId())).isEqualTo(unkeyed);
        assertThatThrownBy(() -> new SqlSessionState.Open("D".repeat(64), Map.of(), 1000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SqlSessionState.Open("e".repeat(64), Map.of(), 999))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SqlSessionState.Open("e".repeat(64), Map.of("tenant_id", "unknown"), 1000))
                .isInstanceOf(IllegalArgumentException.class);
    }

    static void verifyOwnerAndDatabase(DataSource source) throws SQLException {
        String tenant = IntStream.range(0x4e00, 0x4e00 + 512)
                .mapToObj(Character::toString).collect(Collectors.joining());
        String principal = IntStream.range(0x5400, 0x5400 + 512)
                .mapToObj(Character::toString).collect(Collectors.joining());
        var owner = new SqlSessionState.Owner(tenant, principal);
        var store = new JdbcSqlSessionStore(source);
        var request = new SqlSessionState.Open("f".repeat(64), Map.of("catalog", "warehouse"), 300_000);
        var initial = store.openOrReplay(owner, request);
        assertThat(new JdbcSqlSessionStore(source).openOrReplay(owner, request)).isEqualTo(initial);
        var differentKey = store.openOrReplay(owner,
                new SqlSessionState.Open("0".repeat(64), request.properties(), request.lifetimeMillis()));
        assertThat(differentKey.selection().sessionId()).isNotEqualTo(initial.selection().sessionId());
        try (var connection = source.getConnection();
             var statement = connection.prepareStatement(
                     "UPDATE sql_sessions SET open_key_sha256=? WHERE session_id=?")) {
            statement.setString(1, "1".repeat(64));
            statement.setObject(2, initial.selection().sessionId());
            assertThatThrownBy(statement::executeUpdate).isInstanceOf(SQLException.class)
                    .hasMessageContaining("identity");
        }
        assertThat(new JdbcSqlSessionStore(source).openOrReplay(owner, request)).isEqualTo(initial);
        assertThat(store.activeHead(owner, initial.selection().sessionId())).isEqualTo(initial);
    }
}
