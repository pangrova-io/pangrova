package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Waits for real Native results and the query owner's physical release. */
final class ProcessQueryResults {
    private ProcessQueryResults() { }

    static void assertBothWorkersFinishedAndDrained(IndependentLocalProcesses processes, String queryId) {
        Awaitility.await("two Native Worker releases and the coordinator drain for " + queryId)
                .pollInterval(Duration.ofMillis(200)).atMost(Duration.ofSeconds(60))
                .until(() -> {
                    Set<String> workers = new HashSet<>();
                    Set<Integer> stages = new HashSet<>();
                    for (var delivery : processes.reports().deliveries()) {
                        var report = delivery.report();
                        if (!queryId.equals(report.queryId())
                                || !"FINISHED".equals(report.state())
                                || report.canonicalTaskReport() == null
                                || delivery.response().get() == null
                                || delivery.response().get().statusCode() != 200) continue;
                        TaskReport canonical = TaskReport.parseFrom(report.canonicalTaskReport());
                        if (!canonical.getAttempt().getTaskId().equals(report.taskId())
                                || !canonical.getAttempt().getQueryOrJobId().equals(queryId)
                                || canonical.getAttempt().getStageId() != report.stageId()
                                || canonical.getAttempt().getPartitionId() != report.partitionId()
                                || canonical.getState() != TaskState.TASK_STATE_FINISHED
                                || canonical.getExecutionDrainState()
                                        != ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                            continue;
                        }
                        workers.add(report.workerId());
                        stages.add(report.stageId());
                    }
                    if (!workers.containsAll(Set.of("local-worker-1", "local-worker-2"))
                            || stages.size() < 2) {
                        return false;
                    }
                    var status = processes.status(queryId);
                    assertThat(status.queryId()).isEqualTo(queryId);
                    assertThat(status.state()).isEqualTo("FINISHED");
                    return Boolean.TRUE.equals(status.drained());
                });
    }

    static ResultEndpoint awaitResult(QueryExecution query, long deadline) {
        var endpoint = query.submission().resultEndpoint();
        while (endpoint == null) {
            var status = query.awaitStatus(QueryWaitTarget.RESULT_OR_TERMINAL, deadline);
            assertThat(status.state()).as("Query %s error %s", status.queryId(), status.error())
                    .isNotIn("FAILED", "CANCELLED");
            assertThat(status.resultDisposition()).isIn(ResultDisposition.PENDING, ResultDisposition.STREAM);
            endpoint = status.resultEndpoint();
            if ("FINISHED".equals(status.state())) assertThat(endpoint).isNotNull();
        }
        assertThat(endpoint.protocol()).isEqualTo(ResultProtocol.GRPC_TLS.value());
        return endpoint;
    }

    static ResultTiming consumeAndDrain(PangrovaRestClient client, QueryExecution query, ResultEndpoint endpoint,
                                       List<Long> expected, long deadline) {
        var values = new ArrayList<Long>();
        long firstRow;
        long lastRow;
        try (var cursor = client.openResult(endpoint, deadline)) {
            assertThat(cursor.next()).isTrue();
            firstRow = System.nanoTime();
            do {
                values.add(((Number) cursor.value(0)).longValue());
                lastRow = System.nanoTime();
            } while (cursor.next());
        }
        long eof = System.nanoTime();
        assertThat(values).containsExactlyElementsOf(expected);
        var status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        while (!Boolean.TRUE.equals(status.drained())) {
            assertThat(status.state()).as("Query %s error %s", status.queryId(), status.error())
                    .isNotIn("FAILED", "CANCELLED");
            status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        }
        assertThat(status.state()).isEqualTo("FINISHED");
        long drained = System.nanoTime();
        return new ResultTiming(firstRow, lastRow, eof, drained);
    }

    record ResultTiming(long firstRow, long lastRow, long eof, long drained) { }
}
