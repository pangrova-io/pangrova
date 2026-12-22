package org.pangrova.client.http;

import java.time.Duration;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ClientFailureCode;

import static org.assertj.core.api.Assertions.assertThat;

class QueryObservationDeadlineTest {
    private static final Duration REQUEST = Duration.ofSeconds(3);
    private static final Duration CONNECT = Duration.ofSeconds(5);

    @Test
    void queryBudgetOwnsBothRequestAndConnectTimeouts() {
        for (ClientFailureCode code : new ClientFailureCode[]{ClientFailureCode.REQUEST_TIMEOUT,
                ClientFailureCode.CONNECTION_TIMEOUT}) {
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(Optional.of(code), 1, REQUEST,
                    Optional.of(CONNECT))).isTrue();
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(Optional.of(code), 3_000, REQUEST,
                    Optional.of(CONNECT))).isTrue();
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(Optional.of(code), 3_001, REQUEST,
                    Optional.of(CONNECT))).isFalse();
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(Optional.of(code), Long.MAX_VALUE,
                    REQUEST, Optional.of(CONNECT))).isFalse();
        }
    }

    @Test
    void independentConnectionBudgetAndOtherFailuresRetainTheirOwnMeaning() {
        var shortConnect = Optional.of(Duration.ofMillis(50));
        assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(
                Optional.of(ClientFailureCode.CONNECTION_TIMEOUT), 51, REQUEST, shortConnect)).isFalse();
        assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(
                Optional.of(ClientFailureCode.CONNECTION_TIMEOUT), 50, REQUEST, shortConnect)).isTrue();
        assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(
                Optional.of(ClientFailureCode.CONNECTION_TIMEOUT), 1, REQUEST, Optional.empty())).isTrue();
        for (ClientFailureCode code : new ClientFailureCode[]{ClientFailureCode.CONNECTION_FAILED,
                ClientFailureCode.CONNECTION_REFUSED, ClientFailureCode.CONNECTION_INTERRUPTED,
                ClientFailureCode.INTERRUPTED}) {
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(Optional.of(code), 1, REQUEST,
                    Optional.of(CONNECT))).isFalse();
        }
        assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(Optional.empty(), 1, REQUEST,
                Optional.of(CONNECT))).isFalse();
    }
}
