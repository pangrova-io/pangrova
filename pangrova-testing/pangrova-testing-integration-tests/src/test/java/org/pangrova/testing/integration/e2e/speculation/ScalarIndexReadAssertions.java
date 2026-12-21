package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.util.HashMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Count the Native decisions on accepted terminal reports once per task attempt. */
final class ScalarIndexReadAssertions {
    private ScalarIndexReadAssertions() {}

    static void requireCounts(IndependentLocalProcesses processes, String queryId, long files, long skipped) {
        await("original S3 scalar index read " + queryId).atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            var tasks = new HashMap<TaskAttemptId, TaskReport>();
            for (var delivery : processes.reports().deliveries()) {
                if (!queryId.equals(delivery.report().queryId())) continue;
                var response = delivery.response().get();
                var evidence = delivery.report().terminalEvidence();
                if (response == null || response.statusCode() != 200 || evidence == null) continue;
                var report = evidence.report();
                if (report.getState() == TaskState.TASK_STATE_FINISHED) {
                    tasks.put(report.getAttempt(), report);
                }
            }
            assertThat(tasks.values().stream().mapToLong(task -> task.getNativeTaskStats()
                    .getIndexSplitsEvaluated()).sum()).isEqualTo(files);
            assertThat(tasks.values().stream().mapToLong(task -> task.getNativeTaskStats()
                    .getIndexSplitsSkipped()).sum()).isEqualTo(skipped);
        });
    }
}
