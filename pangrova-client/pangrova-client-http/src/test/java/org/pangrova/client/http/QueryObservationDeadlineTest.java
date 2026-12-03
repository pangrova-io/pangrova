package org.pangrova.client.http;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class QueryObservationDeadlineTest {
    private static final Duration REQUEST = Duration.ofSeconds(2);
    private static final Duration CONNECT = Duration.ofSeconds(1);

    @Test
    void queryDeadlineBoundsRequestAndConnectionSetup() {
        assertThat(PangrovaRestClient.deadlineLimitedObservationTimeout(
                "REQUEST_TIMEOUT", 1500, REQUEST, CONNECT)).isTrue();
        assertThat(PangrovaRestClient.deadlineLimitedObservationTimeout(
                "CONNECTION_TIMEOUT", 500, REQUEST, CONNECT)).isTrue();
        assertThat(PangrovaRestClient.deadlineLimitedObservationTimeout(
                "CONNECTION_TIMEOUT", 1000, REQUEST, CONNECT)).isTrue();
    }

    @Test
    void shorterTransportDeadlineAndOtherTransportFailuresRemainDistinct() {
        assertThat(PangrovaRestClient.deadlineLimitedObservationTimeout(
                "CONNECTION_TIMEOUT", 1500, REQUEST, CONNECT)).isFalse();
        assertThat(PangrovaRestClient.deadlineLimitedObservationTimeout(
                "REQUEST_TIMEOUT", 2500, REQUEST, CONNECT)).isFalse();
        assertThat(PangrovaRestClient.deadlineLimitedObservationTimeout(
                "CONNECTION_TIMEOUT", Long.MAX_VALUE, REQUEST, CONNECT)).isFalse();
        assertThat(PangrovaRestClient.deadlineLimitedObservationTimeout(
                "CONNECTION_REFUSED", 500, REQUEST, CONNECT)).isFalse();
    }
}
