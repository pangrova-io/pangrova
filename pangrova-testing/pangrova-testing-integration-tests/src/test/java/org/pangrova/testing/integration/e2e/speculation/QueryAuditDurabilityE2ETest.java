package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.client.http.QueryProfileSnapshot;
import org.pangrova.client.http.enums.QueryProfileSource;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import static org.assertj.core.api.Assertions.assertThat;

/** Reopen exact query identities on a different Coordinator process with no in-process audit cache. */
@E2ETest
class QueryAuditDurabilityE2ETest extends ContainerTestBase {
    @Test
    void separateExecutionsRetainTheirOwnTerminalFactsAfterRestart() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            processes.startCoordinatorAndFirstWorker();
            var first = execute(processes, "SELECT 1 AS audit_marker");
            var second = execute(processes, "SELECT 2 AS audit_marker_multi");
            var third = execute(processes, "SELECT 3 AS audit_marker_multi");
            assertThat(java.util.List.of(first.queryId(), second.queryId(), third.queryId())).doesNotHaveDuplicates();

            processes.restartQueryCoordinator();
            try (var client = processes.coordinatorClientBuilder().build()) {
                for (var original : java.util.List.of(first, second, third)) {
                    var restored = client.queryDiagnostics().profile(original.queryId(),
                            QueryProfileSource.DURABLE_HISTORY);
                    assertThat(restored.queryId()).isEqualTo(original.queryId());
                    assertThat(restored.success()).isTrue();
                    assertThat(restored.document().get("sql")).isEqualTo(original.document().get("sql"));
                    assertThat(restored.totals()).isEqualTo(original.totals());
                }
            }
        }
    }

    private static QueryProfileSnapshot execute(IndependentLocalProcesses processes, String sql) throws Exception {
        var query = processes.query(sql, ResultProtocol.GRPC_TLS);
        try (var client = processes.coordinatorClientBuilder().build()) {
            var profile = client.queryDiagnostics().profile(query.queryId(), QueryProfileSource.DURABLE_HISTORY);
            assertThat(profile.source()).isEqualTo(QueryProfileSource.DURABLE_HISTORY);
            assertThat(profile.queryId()).isEqualTo(query.queryId());
            assertThat(profile.document().get("sql")).isEqualTo(sql);
            assertThat(profile.success()).isTrue();
            assertThat(profile.totals().wallTimeMs()).isNotNegative();
            assertThat(profile.totals().outputRows()).isNull();
            return profile;
        }
    }
}
