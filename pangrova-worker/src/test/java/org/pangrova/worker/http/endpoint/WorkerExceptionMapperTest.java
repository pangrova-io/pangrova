package org.pangrova.worker.http.endpoint;

import jakarta.ws.rs.NotAllowedException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.error.ErrorDetail;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerExceptionMapperTest {

    @Test
    void redactsOnlyTheExactPrivateSubmissionEndpointsRegardlessOfOuterSlashes() {
        for (String target : new String[]{"v1/task", "v1/task/copy-stage", "v1/task/copy-stage/managed-file"}) {
            for (String start : new String[]{"", "/"}) {
                for (String end : new String[]{"", "/"}) {
                    assertThat(WorkerExceptionMapper.privateTaskEndpoint(start + target + end)).isTrue();
                }
            }
        }
        for (String other : new String[]{null, "", "/", "/v1/tasks", "v1/task/status",
                "v1/task/copy-stage/managed-files", "v1/task/copy-stage//"}) {
            assertThat(WorkerExceptionMapper.privateTaskEndpoint(other)).isFalse();
        }
    }

    @Test
    void preservesMethodNotAllowedStatusAndAllowHeader() {
        var response = new WorkerExceptionMapper().toResponse(new NotAllowedException("POST"));

        assertThat(response.getStatus()).isEqualTo(405);
        assertThat(response.getHeaderString("Allow")).contains("POST");
        assertThat(response.getEntity()).isInstanceOf(ErrorDetail.class);
        assertThat(((ErrorDetail) response.getEntity()).errorCode()).isEqualTo("METHOD_NOT_ALLOWED");
    }
}
