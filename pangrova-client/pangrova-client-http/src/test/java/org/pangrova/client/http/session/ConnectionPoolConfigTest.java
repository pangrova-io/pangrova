package org.pangrova.client.http.session;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConnectionPoolConfigTest {
    @Test
    void singleEndpointUsesTheDocumentedDefaults() {
        var config = ConnectionPoolConfig.singleEndpoint("localhost", 8080);
        assertThat(config.primaryEndpoint()).isEqualTo("localhost:8080");
        assertThat(config.alternateEndpoints()).isEmpty();
        assertThat(config.healthCheckInterval()).isEqualTo(Duration.ofSeconds(30));
        assertThat(config.connectionIdleTimeout()).isEqualTo(Duration.ofMinutes(5));
        assertThat(config.maxConnectionsPerEndpoint()).isEqualTo(10);
        assertThat(config.failoverEnabled()).isFalse();
    }

    @Test
    void failoverConfigurationSnapshotsEndpointOrderAndDoesNotExposeMutableLists() {
        var endpoints = new ArrayList<>(List.of("first:8080", "second:8081", "third:8082"));
        var config = ConnectionPoolConfig.withFailover(endpoints);
        endpoints.clear();
        assertThat(config.primaryEndpoint()).isEqualTo("first:8080");
        assertThat(config.alternateEndpoints()).containsExactly("second:8081", "third:8082");
        assertThat(config.failoverEnabled()).isTrue();
        assertThatThrownBy(() -> config.endpoints().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> config.alternateEndpoints().clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void explicitlyConfiguredLimitsArePreserved() {
        var config = new ConnectionPoolConfig(List.of("localhost:8080"),
                Duration.ofSeconds(4), Duration.ofSeconds(60), 3, false);
        assertThat(config.healthCheckInterval()).isEqualTo(Duration.ofSeconds(4));
        assertThat(config.connectionIdleTimeout()).isEqualTo(Duration.ofSeconds(60));
        assertThat(config.maxConnectionsPerEndpoint()).isEqualTo(3);
        assertThat(config.failoverEnabled()).isFalse();
    }
}
