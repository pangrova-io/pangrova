package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;

import static org.assertj.core.api.Assertions.assertThat;

/** Shared test report reader; every original report assertion remains identical. */
final class OriginalNativeReportFixture {
    private OriginalNativeReportFixture() {}

    static TaskReport nativeReport(ProcessMetaAuthority.NativeCompletion receipt, String job) throws Exception {
        var report = TaskReport.parseFrom(receipt.report());
        assertThat(report.getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE);
        var attempt = report.getAttempt();
        assertThat(attempt.toByteArray()).containsExactly(receipt.attempt());
        assertThat(attempt.getStageId()).isEqualTo(receipt.stage());
        assertThat(attempt.getPartitionId()).isEqualTo(receipt.partition());
        assertThat(attempt.hasWorkerExecutionIdentity()).isTrue();
        assertThat(attempt.getFencingToken()).isPositive();
        assertThat(report.hasArtifactWork()).isTrue();
        // Metadata addresses the original tenant + job; Native signs its derived execution routing ID.
        String execution = new org.pangrova.generation.api.identity.GenerationJobKey(
                ProcessSecurityAuthority.TENANT, job).executionId();
        assertThat(report.getArtifactWork().getJobId()).isEqualTo(execution);
        assertThat(report.getArtifactWork().getFencingToken()).isEqualTo(attempt.getFencingToken());
        return report;
    }
}
