package org.pangrova.server.coordinator.bootstrap;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tag;
import net.jqwik.api.lifecycle.AfterProperty;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.common.enums.BootstrapPhase;
import org.pangrova.common.lifecycle.SystemBootstrapSequence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.pangrova.server.coordinator.testinfra.QuerySubmissionTestSupport.assertAdmissionThenWorkerFailure;
import static org.assertj.core.api.Assertions.assertThat;

/** Acceptance test for Coordinator bootstrap, HA coordination and bootstrap-phase ordering. */
class OperationsChainTest extends org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBase {

    private static final String TAG = "operations-control-plane-component";
    private CoordinatorBootstrap coordinatorBootstrap;

    @AfterEach
    void tearDownJUnit() {
        shutdownAll();
    }

    @AfterProperty
    void tearDownJqwik() {
        shutdownAll();
    }

    @Provide
    Arbitrary<String> coordinatorIds() {
        return Arbitraries.strings().alpha().ofMinLength(3).ofMaxLength(8)
                .map(s -> "ops-" + s);
    }

    @Property(tries = 5)
    @Tag(TAG)
    void haServiceActiveAfterBootstrap(@ForAll("coordinatorIds") String coordinatorId) throws Exception {
        startCoordinator(coordinatorId);
        int port = coordinatorBootstrap.getHttpPort();
        java.net.http.HttpResponse<String> resp = submitQuery(port, "SELECT 1");
        assertAdmissionThenWorkerFailure(coordinatorBootstrap.getQueryManager(), resp);
    }

    @Test
    void haCoordinationServiceLeaderElectionAndOwnership() {
        InMemoryDistributedLease sharedLease = new InMemoryDistributedLease();
        HighAvailabilityCoordinationService haService1 = new HighAvailabilityCoordinationService(
                sharedLease, new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        HighAvailabilityCoordinationService haService2 = new HighAvailabilityCoordinationService(
                sharedLease, new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());

        assertThat(haService1.tryBecomeLeader("coord-1")).isTrue();
        assertThat(haService2.tryBecomeLeader("coord-2")).isFalse();
        assertThat(haService1.hasActiveLeader()).isTrue();
        assertThat(haService1.acquireQueryOwnership("q-1", "coord-1")).isTrue();
        assertThat(haService1.acquireQueryOwnership("q-1", "coord-2")).isFalse();
        assertThat(haService1.releaseQueryOwnership("q-1", "coord-1")).isTrue();
        assertThat(haService1.releaseQueryOwnership("q-1", "coord-2")).isFalse();
    }

    @Test
    void systemBootstrapSequenceExecutesPhasesInOrder() {
        List<BootstrapPhase> executedPhases = new CopyOnWriteArrayList<>();
        SystemBootstrapSequence.PhaseExecutor recorder = executedPhases::add;
        new SystemBootstrapSequence(List.of(recorder)).run();
        assertThat(executedPhases).containsExactly(
                BootstrapPhase.INFRASTRUCTURE,
                BootstrapPhase.COORDINATORS,
                BootstrapPhase.WORKERS,
                BootstrapPhase.READINESS);
    }

    private void startCoordinator(String coordinatorId) {
        shutdownCoordinator();
        CoordinatorBootstrapConfig config = CoordinatorBootstrapConfig.withDefaults(coordinatorId, 0);
        coordinatorBootstrap = startAuthorizedCoordinator(config);
        assertThat(coordinatorBootstrap.isStarted()).isTrue();
        assertThat(coordinatorBootstrap.getHttpPort()).isGreaterThan(0);
    }

    private void shutdownAll() {
        shutdownCoordinator();
    }

    private void shutdownCoordinator() {
        if (coordinatorBootstrap != null) {
            coordinatorBootstrap.shutdown();
            coordinatorBootstrap = null;
        }
    }

    private java.net.http.HttpResponse<String> submitQuery(int port, String sql) throws Exception {
        String body = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(Map.of("query", sql));
        java.net.http.HttpRequest request = java.net.http.HttpRequest.newBuilder()
                .uri(java.net.URI.create("http://localhost:" + port + "/v1/query/submit"))
                .header("Content-Type", "application/json")
                .header("Authorization", authorizationHeader())
                .POST(java.net.http.HttpRequest.BodyPublishers.ofString(body))
                .build();
        return java.net.http.HttpClient.newHttpClient()
                .send(request, java.net.http.HttpResponse.BodyHandlers.ofString());
    }
}
