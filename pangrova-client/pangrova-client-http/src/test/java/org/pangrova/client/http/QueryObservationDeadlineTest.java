package org.pangrova.client.http;

import java.time.Duration;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class QueryObservationDeadlineTest {
    private static final Duration REQUEST = Duration.ofSeconds(3);
    private static final Duration CONNECT = Duration.ofSeconds(5);

    @Test
    void queryBudgetOwnsBothRequestAndConnectTimeouts() {
        for (String code : new String[]{"REQUEST_TIMEOUT", "CONNECTION_TIMEOUT"}) {
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(code, 1, REQUEST, Optional.of(CONNECT))).isTrue();
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(code, 3_000, REQUEST, Optional.of(CONNECT))).isTrue();
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(code, 3_001, REQUEST, Optional.of(CONNECT))).isFalse();
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(code, Long.MAX_VALUE,
                    REQUEST, Optional.of(CONNECT))).isFalse();
        }
    }

    @Test
    void independentConnectionBudgetAndOtherFailuresRetainTheirOwnMeaning() {
        var shortConnect = Optional.of(Duration.ofMillis(50));
        assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout("CONNECTION_TIMEOUT", 51, REQUEST, shortConnect))
                .isFalse();
        assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout("CONNECTION_TIMEOUT", 50, REQUEST, shortConnect))
                .isTrue();
        assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout("CONNECTION_TIMEOUT", 1, REQUEST, Optional.empty()))
                .isTrue();
        for (String code : new String[]{"CONNECTION_FAILED", "CONNECTION_REFUSED", "CONNECTION_INTERRUPTED"}) {
            assertThat(PangrovaRestClient.queryDeadlineOwnsTimeout(code, 1, REQUEST, Optional.of(CONNECT))).isFalse();
        }
    }
}
