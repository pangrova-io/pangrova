package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.transport.http.client.HttpClientFactory;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.coordinator.http.request.RequestLimitConfig;
import org.pangrova.security.authentication.AuthenticationManager;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.rest.worker.WorkerControlResponse;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies R10.4: WorkerResource rejects workers with incompatible protocol versions.
 */
class WorkerResourceVersionCheckTest {

    private static final String INTERNAL_SECRET = "worker-version-test-internal-secret";
    private WorkerResource resource;
    private WorkerManager workerManager;

    @BeforeEach
    void setUp() {
        workerManager = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
        resource = new WorkerResource(workerManager);
    }

    @Test
    void registrationEnvelopeRejectsLegacyVersion1() {
        assertThatThrownBy(() -> new WorkerRegistrationRequest(
                "worker-1", "host-1", 8080, 9090, 0,
                1, null, List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-1")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("canonical v2");
    }

    @Test
    void register_compatibleVersion2_succeeds() throws Exception {
        WorkerRegistrationRequest request = new WorkerRegistrationRequest(
                "worker-2", "host-2", 8080, 9090, 0,
                2, null, List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-2"));

        HttpResponse<String> response = registerOverHttp(request, INTERNAL_SECRET);

        assertThat(response.statusCode()).isEqualTo(200);
        WorkerControlResponse body = JsonMapperFactory.reader()
                .forType(WorkerControlResponse.class).readValue(response.body());
        assertThat(body.status()).isEqualTo("registered");
        assertThat(body.requireCoordinatorEpoch()).isEqualTo(1L);
    }

    @Test
    void remoteRegistrationChecksBothRoleFactoriesBeforeChangingTheWorkerRegistry() throws Exception {
        workerManager = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry(),
                new org.pangrova.coordination.api.membership.WorkerShuffleDeployment("REMOTE", "pangrova"));
        resource = new WorkerResource(workerManager, () -> 3L);
        String worker = "worker-remote";
        var identity = TestWorkerInfoBuilder.executionIdentity(worker);
        for (String provider : new String[] {"different", null, "pangrova"}) {
            var request = new WorkerRegistrationRequest(worker, "host-2", 8080, 9090, 0,
                    2, null, List.of(), "REMOTE", canonicalInventory(), 0, identity, provider);
            var response = registerOverHttp(request, INTERNAL_SECRET);
            if ("pangrova".equals(provider)) {
                assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
                assertThat(workerManager.getWorker(worker)).isNotNull();
            } else {
                assertThat(response.statusCode()).as(response.body()).isEqualTo(409);
                assertThat(workerManager.getWorker(worker)).isNull();
            }
        }
    }

    @Test
    void registeredWorkerAcceptsValidInventoryLargerThanGenericHttpLimit() throws Exception {
        var inventory = TestWorkerInfoBuilder.canonicalInventory().toBuilder()
                .addSupportedRelationTypeUrls("x".repeat(1024 * 1024)).build();
        var request = new WorkerRegistrationRequest("worker-large-inventory", "host-2", 8080,
                9090, 0, 2, null, List.of(), null, CapabilityInventoryCodec.encode(inventory),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-large-inventory"));
        assertThat(JsonMapperFactory.writer().writeValueAsBytes(request).length)
                .isGreaterThan(RequestLimitConfig.DEFAULT_MAX_REQUEST_SIZE_BYTES);
        assertThat(registerOverHttp(request, INTERNAL_SECRET).statusCode()).isEqualTo(200);
    }

    @Test
    void registeredWorkerRejectsOversizedMetadataEvenWhenInventoryIsSmall() throws Exception {
        var request = new WorkerRegistrationRequest("worker-large-metadata", "host-2", 8080,
                9090, 0, 2, "x".repeat(WorkerRegistrationRequest.MAX_METADATA_JSON_BYTES),
                List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-large-metadata"));
        assertThat(registerOverHttp(request, INTERNAL_SECRET).statusCode()).isEqualTo(400);
    }

    @Test
    void compatibleInventoryCannotReplaceInternalServiceAuthentication() throws Exception {
        var request = new WorkerRegistrationRequest(
                "worker-unauthenticated", "host-2", 8080, 9090, 0,
                2, null, List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-unauthenticated"));
        assertThat(registerOverHttp(request, "wrong-secret").statusCode()).isEqualTo(401);
    }

    private HttpResponse<String> registerOverHttp(
            WorkerRegistrationRequest request, String secret) throws Exception {
        return requestOverHttp("POST", "/v1/workers/register", request, secret);
    }

    private HttpResponse<String> requestOverHttp(String method, String path, Object request, String secret) throws Exception {
        try (var authentication = new AuthenticationManager(List.of());
                var client = HttpClientFactory.createDefault()) {
            var config = new ResourceConfig().register(resource).register(JacksonFeature.class)
                    .register(CoordinatorExceptionMapper.class)
                    .register(new RequestLimitFilter(RequestLimitConfig.defaults()))
                    .register(new AuthenticationFilter(authentication, INTERNAL_SECRET));
            var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            handler.setContextPath("/");
            handler.addServlet(new ServletHolder(new ServletContainer(config)), "/*");
            var server = EmbeddedHttpServerFactory.create(0, handler);
            try {
                server.start();
                var httpRequest = HttpRequest.newBuilder(URI.create("http://localhost:"
                        + EmbeddedHttpServerFactory.getPort(server) + path))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + secret)
                        .method(method, HttpRequest.BodyPublishers.ofString(
                                JsonMapperFactory.writer().writeValueAsString(request))).build();
                return client.httpClient().send(httpRequest, HttpResponse.BodyHandlers.ofString());
            } finally {
                server.stop();
            }
        }
    }

    @Test
    void register_missingCanonicalInventory_isRejected() {
        assertThatThrownBy(() -> new WorkerRegistrationRequest(
                "worker-no-inventory", "host-2", 8080, 9090, 0,
                2, null, List.of(), null, null,
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-no-inventory")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("capabilityInventory");
    }

    @Test
    void register_invalidVersion0_failsBeforeTransport() {
        assertThatThrownBy(() ->
                new WorkerRegistrationRequest(
                        "worker-3", "host-3", 8080, 9090, 0,
                        0, null, List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-3")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("protocolVersion");
    }

    @Test
    void registrationEnvelopeRejectsFutureVersion() {
        assertThatThrownBy(() -> new WorkerRegistrationRequest(
                "worker-4", "host-4", 8080, 9090, 0,
                99, null, List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-4")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("canonical v2");
    }

    @Test
    void canonicalProtocolVersionAcceptsOnlyV2() {
        assertThat(WorkerResource.isCanonicalProtocolVersion(2)).isTrue();
    }

    @Test
    void nonCanonicalProtocolVersionsAreRejected() {
        assertThat(WorkerResource.isCanonicalProtocolVersion(0)).isFalse();
        assertThat(WorkerResource.isCanonicalProtocolVersion(-1)).isFalse();
        assertThat(WorkerResource.isCanonicalProtocolVersion(1)).isFalse();
        assertThat(WorkerResource.isCanonicalProtocolVersion(3)).isFalse();
        assertThat(WorkerResource.isCanonicalProtocolVersion(99)).isFalse();
    }

    @Test
    void authenticatedStaleProcessWithdrawalCannotDeleteReplacement() throws Exception {
        var old = TestWorkerInfoBuilder.active("withdrawal", "localhost", 8080, 9090);
        workerManager.registerWorker(old);
        var replacement = TestWorkerInfoBuilder.active(old.workerId(), "localhost", 8181, 9191,
                new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        old.workerExecutionIdentity().admissionDomainId(),
                        "00000000-0000-0000-0000-0000000000e2"));
        workerManager.registerWorker(replacement);
        String path = "/v1/workers/" + old.workerId();
        assertThat(requestOverHttp("DELETE", path, old.workerExecutionIdentity(), INTERNAL_SECRET).statusCode()).isEqualTo(200);
        assertThat(workerManager.getWorker(old.workerId()).workerExecutionIdentity()).isEqualTo(replacement.workerExecutionIdentity());
        var missingIdentity = requestOverHttp("DELETE", path, null, INTERNAL_SECRET);
        assertThat(missingIdentity.statusCode()).isEqualTo(400);
        assertThat(JsonMapperFactory.reader().readTree(missingIdentity.body()).get("error_code").textValue())
                .isEqualTo("REST_BAD_REQUEST");
        assertThat(requestOverHttp("DELETE", path, replacement.workerExecutionIdentity(), "wrong-secret").statusCode()).isEqualTo(401);
        assertThat(workerManager.getWorker(old.workerId())).isNotNull();
        assertThat(requestOverHttp("DELETE", path, replacement.workerExecutionIdentity(), INTERNAL_SECRET).statusCode()).isEqualTo(200);
        assertThat(workerManager.getWorker(old.workerId())).isNull();
        assertThat(requestOverHttp("DELETE", path, replacement.workerExecutionIdentity(), INTERNAL_SECRET).statusCode()).isEqualTo(200);
    }

    @Test
    void exactWithdrawalAfterCoordinatorFailoverDoesNotRequireALocalCacheEntry() throws Exception {
        var registry = new InMemoryWorkerRegistry();
        var previous = new WorkerManager(20_000, 60_000, registry);
        var worker = TestWorkerInfoBuilder.active("withdrawal-failover", "localhost", 8080, 9090);
        previous.registerWorker(worker);
        workerManager = new WorkerManager(20_000, 60_000, registry);
        resource = new WorkerResource(workerManager);
        assertThat(workerManager.getWorker(worker.workerId())).isNull();
        assertThat(requestOverHttp("DELETE", "/v1/workers/" + worker.workerId(),
                worker.workerExecutionIdentity(), INTERNAL_SECRET).statusCode()).isEqualTo(200);
        assertThat(registry.getWorker(worker.workerId())).isEmpty();
    }

    @Test
    void metaModeRejectsHttpRegistrationAndHeartbeatWithoutWritingRegistry() throws Exception {
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        var delegate = new InMemoryWorkerRegistry();
        WorkerRegistry registry = new WorkerManager.ExternalWorkerRegistry() {
            @Override public void register(org.pangrova.coordination.api.membership.WorkerSnapshot worker) {
                writes.incrementAndGet();
                throw new AssertionError("HTTP registration must not write Meta registry");
            }
            @Override public boolean refreshRegistration(
                    org.pangrova.coordination.api.membership.WorkerSnapshot worker) {
                writes.incrementAndGet();
                throw new AssertionError("HTTP refresh must not write Meta registry");
            }
            @Override public java.util.Optional<org.pangrova.coordination.api.membership.WorkerSnapshot> heartbeat(
                    org.pangrova.coordination.api.membership.WorkerRegistrationIdentity expected,
                    org.pangrova.coordination.api.heartbeat.HeartbeatSnapshot snapshot) {
                writes.incrementAndGet();
                throw new AssertionError("HTTP heartbeat must not write Meta registry");
            }
            @Override public boolean unregister(
                    org.pangrova.coordination.api.membership.WorkerRegistrationIdentity expected) {
                writes.incrementAndGet();
                throw new AssertionError("HTTP withdrawal must not write Meta registry");
            }
            @Override public java.util.List<org.pangrova.coordination.api.membership.WorkerSnapshot> getActiveWorkers(
                    Duration staleThreshold) {
                return delegate.getActiveWorkers(staleThreshold);
            }
            @Override public java.util.Optional<org.pangrova.coordination.api.membership.WorkerSnapshot> getWorker(
                    String workerId) {
                return delegate.getWorker(workerId);
            }
            @Override public int expireStale(Duration threshold) {
                return delegate.expireStale(threshold);
            }
        };
        workerManager = new WorkerManager(20_000, 60_000, registry);
        resource = new WorkerResource(workerManager);
        var request = new WorkerRegistrationRequest(
                "worker-meta", "host-2", 8080, 9090, 0,
                2, null, List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-meta"));
        assertThat(registerOverHttp(request, INTERNAL_SECRET).statusCode()).isEqualTo(409);
        var heartbeat = new org.pangrova.protocol.rest.worker.HeartbeatRequest(
                "worker-meta", "LOW", 0.1, 0, 1024L, request.workerExecutionIdentity());
        assertThat(requestOverHttp("POST", "/v1/worker/heartbeat", heartbeat, INTERNAL_SECRET).statusCode())
                .isEqualTo(409);
        assertThat(requestOverHttp("DELETE", "/v1/workers/worker-meta", request.workerExecutionIdentity(),
                INTERNAL_SECRET).statusCode()).isEqualTo(409);
        assertThat(writes).hasValue(0);
    }

    @Test
    void heartbeatRejectsUnknownMemoryPressureInsteadOfReportingHealthy() throws Exception {
        var worker = TestWorkerInfoBuilder.active("worker-pressure", "localhost", 8080, 9090);
        workerManager.registerWorker(worker);
        var heartbeat = new org.pangrova.protocol.rest.worker.HeartbeatRequest(
                worker.workerId(), "BOGUS_PRESSURE", 0.1, 0, 1024L, worker.workerExecutionIdentity());

        var response = requestOverHttp("POST", "/v1/worker/heartbeat", heartbeat, INTERNAL_SECRET);

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(workerManager.getWorker(worker.workerId()).memoryPressure())
                .isEqualTo(org.pangrova.common.enums.MemoryPressure.NONE);
    }

    private static String canonicalInventory() {
        return CapabilityInventoryCodec.encode(TestWorkerInfoBuilder.canonicalInventory());
    }
}
