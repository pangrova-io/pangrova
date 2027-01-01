package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.server.coordinator.http.endpoint.LiveReceiptRecovery;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Two independently enrolled Meta QUERY hosts sharing the original SQL session and journal authorities. */
public final class LiveSqlSessionHosts {
    private static final String AUDIENCE = "pangrova";
    private static final String PRINCIPAL = "lake-owner";
    private static final String OPEN_KEY = "bootstrap-session-open";
    private static final String SET_KEY = "bootstrap-session-set";
    private static final String SET_SQL = "SET 'schema' = 'team''s_sales'";
    private static final String SET_VALUE = "team's_sales";

    private LiveSqlSessionHosts() {}

    private record Assignment(SqlSessionOpenRequest request, SqlSessionRevisionResponse opened,
            SubmitQueryResponse accepted, SqlSessionRevisionResponse mutation, long commits, long starts) {}

    public static void verify(LiveMetaQueryHost.Configuration writer, LiveMetaQueryHost.Configuration router,
            LiveQueryPeers.Calls calls, BiConsumer<QueryOwnerEndpoint, QueryOwnerEndpoint> check) throws Exception {
        var workerKey = UUID.randomUUID().toString();
        var receipts = new LiveReceiptRecovery(UUID.randomUUID().toString());
        try (var issuer = new SignedOidcIssuer()) {
            LiveMetaQueryHost.withHost("query-ingress", router, receipts, 0, workerKey, List.of(),
                    issuer, (second, ingressId, ingressIssuer) -> {
                        var saved = LiveMetaQueryHost.withHost("query-owner", writer, receipts, 0, workerKey,
                                List.of(), issuer, (first, ownerId, ownerIssuer) -> {
                                    check.accept(first.queryOwnerEndpoint(first.getHttpPort()),
                                            second.queryOwnerEndpoint(second.getHttpPort()));
                                    return exercise(first, second, issuer, calls);
                                });
                        recover(second, issuer, calls, saved);
                        return saved;
                    });
        }
    }

    private static Assignment exercise(CoordinatorBootstrap first, CoordinatorBootstrap second,
            SignedOidcIssuer issuer, LiveQueryPeers.Calls calls) throws Exception {
        var request = new SqlSessionOpenRequest(Map.of("catalog", "warehouse", "schema", "initial"), 300_000);
        SubmitQueryResponse accepted;
        SqlSessionRevisionResponse original;
        SqlSessionRevisionResponse mutation;
        try (var user = client(first, issuer); var other = client(second, issuer)) {
            var stateless = user.beginQuery(SET_SQL, Map.of()).awaitStatus(
                    QueryWaitTarget.TERMINAL, System.currentTimeMillis() + 15_000);
            assertThat(stateless.state()).isEqualTo("FAILED");
            assertThat(stateless.error().errorCode()).isEqualTo(PangrovaErrorCode.PARSER_UNSUPPORTED_FEATURE.getCode());
            original = user.openSqlSession(request, OPEN_KEY);
            assertThat(other.openSqlSession(request, OPEN_KEY)).isEqualTo(original);
            var extras = new ArrayList<UUID>();
            for (int i = 0; i < 7; i++) {
                extras.add(user.openSqlSession(request, "bootstrap-extra-" + i).sessionId());
            }
            assertThatThrownBy(() -> other.openSqlSession(request, "bootstrap-at-limit"))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("SESSION_ACTIVE_QUOTA"));
            assertThat(other.openSqlSession(request, OPEN_KEY)).isEqualTo(original);
            other.closeSqlSession(extras.remove(0));
            extras.add(other.openSqlSession(request, "bootstrap-at-limit").sessionId());
            for (UUID extra : extras) user.closeSqlSession(extra);

            for (String literal : List.of("NULL", "TRUE", "42", "DATE '2026-12-01'")) {
                var invalid = user.beginSessionQuery("SET schema = " + literal, Map.of(),
                        original.selection(), "invalid-set-" + UUID.randomUUID());
                var terminal = invalid.awaitStatus(QueryWaitTarget.TERMINAL, System.currentTimeMillis() + 15_000);
                assertThat(terminal.state()).isEqualTo("FAILED");
                assertThat(terminal.error().errorCode())
                        .isEqualTo(PangrovaErrorCode.VALIDATION_INVALID_ARGUMENT.getCode());
                assertThat(other.getSqlSession(original.sessionId())).isEqualTo(original);
                assertThatThrownBy(() -> other.getSqlSessionReceipt(
                        original.sessionId(), UUID.fromString(invalid.submission().queryId())))
                        .isInstanceOf(PangrovaClientException.class);
            }

            var query = user.beginSessionQuery(SET_SQL, Map.of(), original.selection(), SET_KEY);
            accepted = query.submission();
            assertThat(accepted.ownerEndpoint()).isNotNull();
            assertThat(accepted.ownerEndpoint().routeTicket()).isNotBlank();
            var status = ready(query);
            assertThat(status.resultDisposition()).isEqualTo(ResultDisposition.STREAM);
            // Actual CoordinatorResultService and Arrow writer, not a fixture result endpoint.
            try (var rows = user.openResult(status.resultEndpoint(), System.currentTimeMillis() + 15_000)) {
                assertThat(rows.columns()).extracting(column -> column.name()).containsExactly("session_id", "revision");
                assertThat(rows.next()).isTrue();
                assertThat(rows.value(0).toString()).isEqualTo(original.sessionId().toString());
                assertThat(((Number) rows.value(1)).longValue()).isEqualTo(1);
                assertThat(rows.next()).isFalse();
            }
            await().atMost(Duration.ofSeconds(15)).until(() ->
                    first.getQueryManager().getStateMachine(accepted.queryId()).status().drained());
            var commits = calls.admissions();
            var starts = calls.statementStarts();
            mutation = other.getSqlSessionReceipt(original.sessionId(), UUID.fromString(accepted.queryId()));
            assertThat(mutation.revision()).isEqualTo(1);
            assertThat(mutation.properties()).containsEntry("schema", SET_VALUE);
            assertThat(other.getSqlSession(original.sessionId())).isEqualTo(mutation);
            assertThat(other.submitSessionQuery(SET_SQL, Map.of(), original.selection(), SET_KEY)).isEqualTo(accepted);
            assertThatThrownBy(() -> other.submitSessionQuery(SET_SQL, Map.of(), original.selection(), "stale-set"))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("SESSION_REVISION_CONFLICT"));
            assertThat(calls.admissions()).isEqualTo(commits);
            assertThat(calls.statementStarts()).isEqualTo(starts);
            return new Assignment(request, original, accepted, mutation, commits, starts);
        }
    }

    private static void recover(CoordinatorBootstrap second, SignedOidcIssuer issuer,
            LiveQueryPeers.Calls calls, Assignment saved) throws Exception {
        var original = saved.opened();
        var accepted = saved.accepted();
        var mutation = saved.mutation();
        try (var other = client(second, issuer)) {
            var recovered = other.resumeQuery(accepted).awaitStatus(
                    QueryWaitTarget.TERMINAL, System.currentTimeMillis() + 15_000);
            assertThat(recovered.recovered()).isTrue();
            assertThat(recovered.state()).isEqualTo("FINISHED");
            assertThat(recovered.resultDisposition()).isEqualTo(ResultDisposition.UNAVAILABLE);
            assertThat(recovered.resultEndpoint()).isNull();
            // The original ticket recovers the terminal even though a new submission cannot bind a retired owner.
            assertThatThrownBy(() -> other.submitSessionQuery(SET_SQL, Map.of(), original.selection(), SET_KEY))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("SESSION_UNAVAILABLE"));
            assertThat(other.getSqlSession(original.sessionId())).isEqualTo(mutation);
            other.closeSqlSession(original.sessionId());
            assertThat(other.getSqlSessionReceipt(original.sessionId(), UUID.fromString(accepted.queryId())))
                    .isEqualTo(mutation);
            assertThat(other.openSqlSession(saved.request(), OPEN_KEY)).isEqualTo(original);
            assertThatThrownBy(() -> other.getSqlSession(original.sessionId()))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("SESSION_UNAVAILABLE"));
            assertThat(calls.admissions()).isEqualTo(saved.commits());
            assertThat(calls.statementStarts()).isEqualTo(saved.starts());
            assertThat(second.getQueryManager().getStateMachine(accepted.queryId())).isNull();
            System.out.println("PASS Meta SQL sessions quota, SET validation, Flight drain and original owner recovery");
        }
    }

    private static org.pangrova.common.client.query.QueryStatusResponse ready(QueryExecution query) {
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            var status = query.awaitStatus(QueryWaitTarget.RESULT_OR_TERMINAL, deadline);
            if (status.resultDisposition() != ResultDisposition.PENDING) return status;
        }
    }

    private static PangrovaRestClient client(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer)
            throws Exception {
        return PangrovaRestClient.builder().coordinatorHost("127.0.0.1").coordinatorPort(coordinator.getHttpPort())
                .authentication(ClientAuthentication.bearer(issuer.token(AUDIENCE, true, PRINCIPAL))).build();
    }
}
