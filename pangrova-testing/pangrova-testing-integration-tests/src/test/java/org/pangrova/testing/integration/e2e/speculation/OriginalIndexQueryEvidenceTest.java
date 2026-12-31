package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class OriginalIndexQueryEvidenceTest {
    @Test
    void distinguishesInterleavedSqlMaintenanceAndSeveralTasksForOneSubmission() {
        var accepted = new SubmitQueryResponse("foreground-select", "RUNNING", ResultDisposition.PENDING, null, List.of());
        var query = new OriginalIndexQueryEvidence(100, accepted);
        var first = TaskAttemptId.newBuilder().setQueryOrJobId(accepted.queryId()).setTaskId("scan-1").build();
        var second = first.toBuilder().setTaskId("scan-2").build();
        assertThat(query.includes(99, first)).isFalse();
        assertThat(query.includes(100, first)).isTrue();
        assertThat(query.includes(104, second)).isTrue();
        assertThat(query.includes(101, first.toBuilder().setQueryOrJobId("rebuild-job").build())).isFalse();
        assertThat(query.includes(103, first.toBuilder().setQueryOrJobId("another-select").build())).isFalse();
    }
}
