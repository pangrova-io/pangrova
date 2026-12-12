package org.pangrova.transport.client;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DetachedResultTest {

    private static final ResultEndpoint ENDPOINT =
            new ResultEndpoint("127.0.0.1", 1, "ticket", ResultProtocol.GRPC.value());

    @Test
    void requiresItsEndpointAndResumeToken() {
        assertThatThrownBy(() -> new DetachedResult(null, "token", 1L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DetachedResult(ENDPOINT, null, 1L))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DetachedResult(ENDPOINT, "", 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new DetachedResult(ENDPOINT, "token", 7L).token()).isEqualTo("token");
        assertThat(new DetachedResult(ENDPOINT, "token", 7L).deadlineEpochMs()).isEqualTo(7L);
    }
}
