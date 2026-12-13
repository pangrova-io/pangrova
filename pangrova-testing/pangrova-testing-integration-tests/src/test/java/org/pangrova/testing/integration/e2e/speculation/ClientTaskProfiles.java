package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import org.awaitility.Awaitility;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.enums.QueryProfileSource;
import org.pangrova.client.jdbc.PangrovaConnection;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Compare the public profile with terminal reports observed independently on the Worker relay. */
final class ClientTaskProfiles {
    private ClientTaskProfiles() {}

    static void verify(IndependentLocalProcesses processes, PangrovaRestClient http, Connection connection,
            String queryId) throws Exception {
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() ->
                Boolean.TRUE.equals(processes.status(queryId).drained()));
        var expected = terminalAttempts(processes, queryId);
        assertThat(expected).isNotEmpty();
        var source = QueryProfileSource.CURRENT_COORDINATOR;
        var jdbc = connection.unwrap(PangrovaConnection.class).queryDiagnostics().profile(queryId, source);
        assertThat(jdbc.success()).isTrue();
        assertThat(jdbc.telemetryAvailable()).isTrue();
        assertThat(jdbc.taskAttempts()).hasSize(expected.size());
        assertThat(jdbc.taskAttempts()).extracting(row -> (String) row.get("taskId"))
                .containsExactlyInAnyOrderElementsOf(expected.keySet());
        for (var attempt : jdbc.taskAttempts()) {
            assertThat(attempt).containsAllEntriesOf(expected.get(attempt.get("taskId")));
        }
        var api = http.queryDiagnostics().profile(queryId, source);
        assertThat(api.taskAttempts()).isEqualTo(jdbc.taskAttempts());
        var cli = processes.cliReceipt(List.of("--query-diagnostics-action", "profile", "--query-id", queryId,
                "--query-profile-source", "current"), false);
        assertThat(cli.path("queryId").asText()).isEqualTo(queryId);
        assertThat(cli.has("sql")).isFalse();
        var mapper = JsonMapperFactory.shared();
        JsonNode attempts = mapper.readTree(mapper.writeValueAsBytes(jdbc.taskAttempts()));
        assertThat(cli.path("attempts")).isEqualTo(attempts);
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) {
            processes.verifyInstalledTaskProfile(Path.of(python), queryId, mapper.writeValueAsString(expected));
        }
        org.slf4j.LoggerFactory.getLogger(ClientTaskProfiles.class)
                .info("Task profile query={} verifiedAttempts={}", queryId, expected.size());
    }

    private static Map<String, Map<String, Object>> terminalAttempts(IndependentLocalProcesses processes,
            String queryId) throws Exception {
        var expected = new HashMap<String, Map<String, Object>>();
        for (var delivery : processes.reports().deliveries()) {
            var wire = delivery.report();
            if (!queryId.equals(wire.queryId()) || wire.canonicalTaskReport() == null
                    || delivery.response().get() == null || delivery.response().get().statusCode() != 200) continue;
            var report = TaskReport.parseFrom(wire.canonicalTaskReport());
            if (report.getState() != TaskState.TASK_STATE_FINISHED) continue;
            var id = report.getAttempt();
            assertThat(id.getQueryOrJobId()).isEqualTo(queryId);
            Map<String, Object> facts = Map.of("taskId", id.getTaskId(), "workerId", wire.workerId(),
                    "stageId", (long) id.getStageId(), "partitionId", (long) id.getPartitionId(),
                    "planEpoch", id.getPlanEpoch(), "attemptId", (long) id.getAttemptId(),
                    "reportState", wire.state(), "reportSequence", wire.reportSequence());
            expected.merge(id.getTaskId(), facts, (left, right) ->
                    (long) left.get("reportSequence") > (long) right.get("reportSequence") ? left : right);
        }
        return expected;
    }
}
