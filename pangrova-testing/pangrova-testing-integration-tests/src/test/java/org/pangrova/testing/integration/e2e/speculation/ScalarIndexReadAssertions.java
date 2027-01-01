package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.client.jdbc.PangrovaStatement;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Count the Native decisions on accepted terminal reports once per task attempt. */
final class ScalarIndexReadAssertions {
    private static final Logger LOG = LoggerFactory.getLogger(ScalarIndexReadAssertions.class);

    private ScalarIndexReadAssertions() {}

    static void replaceIndexHeads(OssObjectStoreAccessorProvider stores, ObjectLocation root,
            List<ExactObjectRevision> artifacts) throws IOException {
        var objects = stores.accessor(root.profile());
        for (var revision : artifacts) {
            var path = root.requireRevisionPath(StorageType.OSS, revision);
            var replacement = objects.put(root, path, new ByteArrayInputStream(new byte[]{1}), 1, null);
            assertThat(replacement.immutableVersionId()).isNotBlank().isNotEqualTo(revision.versionId());
        }
    }

    static void requireOssRead(IndependentLocalProcesses processes, Statement sql, OssVersionedObjectFixture wire,
            List<ExactObjectRevision> indexes, String dataKey, String dataVersion, String projection,
            long key, long expected) throws Exception {
        assertThat(indexes).hasSizeGreaterThan(1).doesNotHaveDuplicates();
        // Exclude the SDK oracle, publication and deliberate overwrites from the transport evidence.
        wire.clearRequests();
        try (var rows = sql.executeQuery("SELECT " + projection + " FROM lake.db.docs WHERE id=" + key)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(expected);
            assertThat(rows.wasNull()).isFalse();
            assertThat(rows.next()).isFalse();
        }
        var query = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
        // The independent SDK found exactly one matching file and one matching row.
        requireCounts(processes, query, indexes.size(), indexes.size() - 1L);
        var reads = wire.requests();
        for (var index : indexes) {
            requireNativeVersion(reads, index.objectKey(), index.versionId());
        }
        requireNativeVersion(reads, dataKey, dataVersion);
        assertThat(reads).filteredOn(request -> "NATIVE_OSS_PRESIGNED".equals(request.authorization())
                && "GET".equals(request.method()) && request.path().endsWith(".parquet"))
                .extracting(OssVersionedObjectFixture.Request::path).containsOnly("/fixture-bucket/" + dataKey);
        LOG.info("event=oss_scalar_read_verified queryId={} key={} result={} evaluated={} skipped={} dataVersion={}",
                query, key, expected, indexes.size(), indexes.size() - 1, dataVersion);
    }

    private static void requireNativeVersion(List<OssVersionedObjectFixture.Request> reads, String key,
            String version) {
        assertThat(reads).filteredOn(request -> request.path().equals("/fixture-bucket/" + key))
                .isNotEmpty().allSatisfy(request -> {
                    assertThat(request.method()).isIn("HEAD", "GET");
                    assertThat(request.query()).isEqualTo("versionId=" + version);
                }).anyMatch(request -> "GET".equals(request.method())
                        && "NATIVE_OSS_PRESIGNED".equals(request.authorization()));
    }

    static void requireCounts(IndependentLocalProcesses processes, String queryId, long files, long skipped) {
        await("original scalar index read " + queryId).atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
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
            assertThat(tasks.values()).as("actual completed Native attempts for " + queryId).isNotEmpty().allSatisfy(task -> {
                assertThat(task.getReportOrigin()).isEqualTo(org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE);
                assertThat(task.hasNativeTaskStats()).isTrue();
                assertThat(task.getExecutionDrainState()).isEqualTo(
                        org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED);
            });
            assertThat(tasks.values().stream().mapToLong(task -> task.getNativeTaskStats()
                    .getIndexSplitsEvaluated()).sum()).isEqualTo(files);
            assertThat(tasks.values().stream().mapToLong(task -> task.getNativeTaskStats()
                    .getIndexSplitsSkipped()).sum()).isEqualTo(skipped);
        });
    }
}
