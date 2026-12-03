package org.pangrova.config;

import org.pangrova.config.constants.AiFileFunctionOptions;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class AiFileFunctionOptionsTest {
    @Test
    void mediaLimitsRemainIndependentOfStorageDefaults() {
        assertThat(AiFileFunctionOptions.MAX_BYTES.defaultValue()).isEqualTo(64L * 1024 * 1024);
        assertThat(AiFileFunctionOptions.URL_MAX_CONNECTIONS.defaultValue()).isEqualTo(256);
        assertThat(AiFileFunctionOptions.URL_MAX_CONNECTIONS_PER_ROUTE.defaultValue()).isEqualTo(32);
        assertThat(AiFileFunctionOptions.URL_CONNECTION_TTL_MS.defaultValue()).isEqualTo(60_000L);
        assertThat(AiFileFunctionOptions.URL_IDLE_EVICTION_MS.defaultValue()).isEqualTo(30_000L);
    }
}
