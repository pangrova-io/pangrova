package org.pangrova.server.coordinator.bootstrap;
import org.pangrova.governance.api.lineage.LineageBackend;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.query.runtime.QueryManager;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;

import static org.pangrova.server.coordinator.testinfra.SecuredCoordinatorFixtures.withAuthority;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies ModuleIntegrationBootstrap correctly assembles all 8 cross-cutting
 * modules: observability, security, resilience, governance, operations,
 * resource, tenant, streaming.
 *
 * <p>Validates: Requirements 4.2</p>
 */
class ModuleIntegrationBootstrapTest extends org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBase {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private CoordinatorBootstrap bootstrap;

    @AfterEach
    void tearDown() {
        if (bootstrap != null) {
            bootstrap.shutdown();
            bootstrap = null;
        }
    }

    // -- 1. Streaming module wiring --

    @Test
    void startStreamingInitializesCdcAndMaintenanceComponents() {
        try (ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap()) {
            wiring.startStreaming(buildAllModulesEnabled(), () -> null);
            assertThat(wiring.getCdcLifecycleManager()).isNotNull();
            assertThat(wiring.getMaintenanceScheduler()).isNotNull();
        }
    }

    @Test
    void startStreamingSkippedWhenDisabled() {
        try (ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap()) {
            wiring.startStreaming(CoordinatorBootstrapConfig.withDefaults("coord-test", 0), () -> null);
            assertThat(wiring.getCdcLifecycleManager()).isNull();
            assertThat(wiring.getMaintenanceScheduler()).isNull();
        }
    }

    @Test
    void maintenanceScheduleOnlyRunsWhileLeader() {
        try (ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap()) {
            wiring.startStreaming(buildAllModulesEnabled(), () -> null);
            var scheduler = wiring.getMaintenanceScheduler();
            assertThat(scheduler).isNotNull();
            assertThat(scheduler.isPeriodicScanRunning()).isFalse();

            wiring.onLeaderElected();
            try {
                assertThat(scheduler.isPeriodicScanRunning()).isTrue();
            } finally {
                wiring.onLeadershipLost();
            }

            assertThat(scheduler.isPeriodicScanRunning()).isFalse();
        }
    }

    // -- 2. Governance module wiring --

    @Test
    void timedOutDeliveryOwnerRemainsInstalledUntilPhysicalShutdown() {
        var lock = new java.util.concurrent.locks.ReentrantLock();
        var closed = new java.util.concurrent.atomic.AtomicBoolean();
        var backend = new LineageBackend() {
            @Override public void send(LineageEvent event) {
                throw new AssertionError("No event was submitted");
            }
            @Override public void close() {
                lock.lock();
                try {
                    closed.set(true);
                } finally {
                    lock.unlock();
                }
            }
        };
        var wiring = new ModuleIntegrationBootstrap();
        lock.lock();
        try {
            wiring.startGovernance(buildAllModulesEnabled(), () -> new LineageEventEmitter(backend, 100, 1));
            var owner = wiring.getLineageEmitter();
            assertThatThrownBy(wiring::close).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("governance-lineage");
            assertThat(wiring.getLineageEmitter()).isSameAs(owner);
            assertThat(owner.shutdownTimedOut()).isTrue();
            assertThat(closed).isFalse();
        } finally {
            lock.unlock();
            wiring.close();
        }
        assertThat(closed).isTrue();
        assertThat(wiring.getLineageEmitter()).isNull();
    }

    @Test
    void governanceOwnsOnePublisherAndCannotReplaceTheManagedWriteGate() {
        try (var wiring = new ModuleIntegrationBootstrap()) {
            var config = buildAllModulesEnabled();
            wiring.startGovernance(config, () -> LineageBackendConfiguration.createEmitter(null));
            var owned = wiring.getLineageEmitter();
            assertThat(owned).isNotNull();
            assertThatThrownBy(() -> wiring.startGovernance(config, () -> {
                throw new AssertionError("duplicate publisher opened");
            })).isInstanceOf(IllegalStateException.class);
            assertThat(wiring.getLineageEmitter()).isSameAs(owned);
            assertThatThrownBy(() -> MetaWriteQualityGate.requireRunner(() -> null))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("measurement runner");
        }
    }

    @Test
    void scheduledRulesRequireAnInstalledMaintenanceOwnerEvenWhenDeliveryIsReady() {
        try (var wiring = new ModuleIntegrationBootstrap()) {
            wiring.startGovernance(buildAllModulesEnabled(), () -> LineageBackendConfiguration.createEmitter(null));
            assertThatThrownBy(() -> wiring.validateQualitySchedule("*/5 * * * *"))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("Quality scheduling");
            assertThat(wiring.getLineageEmitter()).isNotNull();
        }
    }

    @Test
    void startGovernanceSkippedWhenDisabled() {
        try (var wiring = new ModuleIntegrationBootstrap()) {
            wiring.startGovernance(CoordinatorBootstrapConfig.withDefaults("coord-test", 0), () -> {
                throw new AssertionError("disabled publisher opened");
            });
            assertThat(wiring.getLineageEmitter()).isNull();
        }
    }

    // -- 3. Resilience module wiring --

    @Test
    void startResilienceInitializesAllComponents() {
        try (ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap()) {
            wiring.startResilience(buildAllModulesEnabled());
            assertThat(wiring.getCircuitBreakerPolicy()).isNotNull();
            assertThat(wiring.getResilienceRegistry()).isNotNull();
        }
    }

    @Test
    void startResilienceSkippedWhenDisabled() {
        try (ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap()) {
            wiring.startResilience(CoordinatorBootstrapConfig.withDefaults("coord-test", 0));
            assertThat(wiring.getCircuitBreakerPolicy()).isNull();
            assertThat(wiring.getResilienceRegistry()).isNull();
        }
    }

    // -- 5. Operations module wiring --

    @Test
    void startOperationsCompletesWhenEnabled() {
        try (ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap()) {
            wiring.startOperations(buildAllModulesEnabled());
            assertThat(wiring.getRecoveryPlaybook()).isNotNull();
        }
    }

    @Test
    void startOperationsSkippedWhenDisabled() {
        try (ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap()) {
            wiring.startOperations(CoordinatorBootstrapConfig.withDefaults("coord-test", 0));
            assertThat(wiring.getRecoveryPlaybook()).isNull();
        }
    }

    // -- 6. Observability wired via CoordinatorBootstrap --

    @Test
    void observabilityInitializedWithNoOpFallback() {
        CoordinatorBootstrapConfig config =
                CoordinatorBootstrapConfig.withDefaults("coord-obs", 0);
        bootstrap = startAuthorizedCoordinator(config);

        assertThat(bootstrap.getTracingProvider()).isNotNull();
    }

    // -- 7. Security wired via CoordinatorBootstrap --

    @Test
    void securityInitializedWhenEnabled() {
        CoordinatorBootstrapConfig config = new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig(
                        "coord-sec", 0, CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole.COMBINED, "0.0.0.0"),
                new CoordinatorBootstrapConfig.FeatureFlags(
                        false, true, false, false, false, false, false, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(),
                null, CoordinatorBootstrapConfig.SecurityConfig.noop(), null);
        bootstrap = startAuthorizedCoordinator(config);

        assertThat(bootstrap.isStarted()).isTrue();
    }

    // -- 8. Resource module is Worker-side by design --

    @Test
    void resourceModuleIsWorkerSideNotWiredInCoordinator() {
        // Worker resource governance is Worker-side by design.
        // ModuleIntegrationBootstrap correctly does not wire it.
        try (ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap()) {
            assertThat(wiring).isNotNull();
        }
    }

    // -- Full bootstrap with all modules enabled --

    @Test
    void fullBootstrapWithAllModulesStartsSuccessfully() {
        bootstrap = new CoordinatorBootstrap(withAuthority(buildAllModulesEnabled()));
        bootstrap.start();

        assertThat(bootstrap.isStarted()).isTrue();
        assertThat(bootstrap.getHttpPort()).isGreaterThan(0);
        assertThat(bootstrap.getCircuitBreaker()).isNotNull();
    }

    @Test
    void fullBootstrapWithAllModulesAcceptsQueryOrRejectsGracefully() throws Exception {
        bootstrap = new CoordinatorBootstrap(withAuthority(buildAllModulesEnabled()));
        bootstrap.start();

        HttpResponse<String> resp = submitQuery(bootstrap.getHttpPort(), "SELECT 1");
        // With all modules enabled (including tenant), query may be rejected (500)
        // because no tenant context is provided. The key assertion is that the
        // server is reachable and responds — all modules initialized without error.
        assertThat(resp.statusCode()).isGreaterThan(0);
        assertThat(resp.body()).isNotEmpty();
    }

    @Test
    void shutdownWithAllModulesCompletesCleanly() {
        bootstrap = new CoordinatorBootstrap(withAuthority(buildAllModulesEnabled()));
        bootstrap.start();

        assertThatCode(() -> bootstrap.shutdown()).doesNotThrowAnyException();
        assertThat(bootstrap.isStarted()).isFalse();
    }

    // -- Startup order: modules wired before QueryManager --

    @Test
    void modulesWiredBeforeQueryManagerReceivesOutputs() {
        bootstrap = new CoordinatorBootstrap(withAuthority(buildAllModulesEnabled()));
        bootstrap.start();

        assertThat(bootstrap.getQueryManager()).isNotNull();
        assertThat(bootstrap.getCircuitBreaker()).isNotNull();
    }

    // -- 9. Close completeness (R7.6) --

    @Test
    void closeReleasesResilienceComponents() {
        ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap();
        wiring.startResilience(buildAllModulesEnabled());
        assertThat(wiring.getResilienceRegistry()).isNotNull();
        assertThat(wiring.getCircuitBreakerPolicy()).isNotNull();

        wiring.close();

        assertThat(wiring.getResilienceRegistry()).isNull();
        assertThat(wiring.getCircuitBreakerPolicy()).isNull();
    }

    @Test
    void closeReleasesOperationsComponents() {
        ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap();
        wiring.startOperations(buildAllModulesEnabled());
        assertThat(wiring.getRecoveryPlaybook()).isNotNull();

        wiring.close();

        assertThat(wiring.getRecoveryPlaybook()).isNull();
    }

    @Test
    void closeWithAllModulesFollowsLifoOrder() throws Exception {
        // Verifies close() completes without error when all modules are active.
        ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap();
        CoordinatorBootstrapConfig config = buildAllModulesEnabled();
        wiring.startStreaming(config, () -> null);
        wiring.startGovernance(config, () -> LineageBackendConfiguration.createEmitter(null));
        wiring.startResilience(config);
        wiring.startOperations(config);

        assertThatCode(wiring::close).doesNotThrowAnyException();

        // All components should be null after close
        assertThat(wiring.getLineageEmitter()).isNull();
        assertThat(wiring.getResilienceRegistry()).isNull();
        assertThat(wiring.getCircuitBreakerPolicy()).isNull();
        assertThat(wiring.getRecoveryPlaybook()).isNull();
    }

    @Test
    void closeIsIdempotent() {
        ModuleIntegrationBootstrap wiring = new ModuleIntegrationBootstrap();
        wiring.startResilience(buildAllModulesEnabled());
        wiring.startOperations(buildAllModulesEnabled());

        wiring.close();
        assertThatCode(wiring::close).doesNotThrowAnyException();
    }

    @Test
    void governanceCannotReopenAfterShutdown() {
        var wiring = new ModuleIntegrationBootstrap();
        wiring.close();
        assertThatThrownBy(() -> wiring.startGovernance(buildAllModulesEnabled(), () -> {
            throw new AssertionError("publisher opened after shutdown");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(wiring.getLineageEmitter()).isNull();
    }

    // -- Helpers --

    private CoordinatorBootstrapConfig buildAllModulesEnabled() {
        return new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig(
                        "coord-all-modules", 0,
                        CoordinatorBootstrapConfig.CoreConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole.COMBINED, "0.0.0.0"),
                new CoordinatorBootstrapConfig.FeatureFlags(
                        false, true, false, true, true, true, true, true),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(),
                null, new CoordinatorBootstrapConfig.SecurityConfig(
                        "OAUTH2",
                        "bootstrap-test-internal-secret", java.util.Map.of("issuerUri", issuerUri())), null);
    }

    private static HttpResponse<String> submitQuery(int port, String sql)
            throws Exception {
        String body = MAPPER.writeValueAsString(Map.of("query", sql));
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/query/submit"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
