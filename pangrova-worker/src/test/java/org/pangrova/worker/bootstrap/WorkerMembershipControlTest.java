package org.pangrova.worker.bootstrap;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.bootstrap.phase.WorkerHeartbeatBootstrap;
import org.pangrova.worker.exception.ControlEpochFenceException;
import org.pangrova.worker.exception.WorkerMembershipFencedException;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.transport.WorkerMembershipControlExchange;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Actual local HTTP control replies and original Worker task admission owner. No Native/provider execution. */
class WorkerMembershipControlTest {
    private record Reply(int status, String body) {}
    private static final Reply REGISTERED = new Reply(200, "{\"status\":\"registered\",\"coordinator_epoch\":5}");
    private static final Reply HEARTBEAT = new Reply(200, "{\"status\":\"ok\",\"coordinator_epoch\":5}");
    private static final Reply STALE = new Reply(200, "{\"status\":\"ok\",\"coordinator_epoch\":4}");
    private static final Reply MISSING = new Reply(409, "{\"status\":\"error\",\"action\":\"re-register\"}");
    private static final Reply FENCED = new Reply(409, "{\"status\":\"error\",\"action\":\"fenced\"}");
    private static final Reply UNKNOWN = new Reply(503, "{\"status\":\"error\"}");

    @Test
    void actualBootstrapMembershipPausesOnUnknownAndAbsenceAndCannotResumeAfterFencing() throws Exception {
        var first = new AtomicReference<>(REGISTERED);
        var refresh = new AtomicReference<>(UNKNOWN);
        var heartbeat = new AtomicReference<>(HEARTBEAT);
        var calls = new AtomicInteger();
        var repairs = new AtomicInteger();
        var server = controlServer(first, refresh, heartbeat, new AtomicInteger(), repairs, calls);
        try (var taskManager = TaskManager.forHttpWiringOnly()) {
            taskManager.requireControlEpochHandshake();
            var refs = refs(taskManager);
            var config = config(server, 1);
            try {
                WorkerHeartbeatBootstrap.register(config, refs);
                taskManager.verifyControlEpochForAdmission(5L);
                WorkerHeartbeatBootstrap.startHeartbeat(config, refs);
                await().atMost(Duration.ofSeconds(5)).until(() -> calls.get() > 0);

                heartbeat.set(UNKNOWN);
                await().atMost(Duration.ofSeconds(8)).until(() -> refs.heartbeatSender().isDegraded());
                assertThatThrownBy(() -> taskManager.verifyControlEpochForAdmission(5L))
                        .isInstanceOf(ControlEpochFenceException.class);
                assertThat(repairs.get()).isZero(); // UNKNOWN is not a known missing registration.

                heartbeat.set(STALE);
                int beforeStale = calls.get();
                await().atMost(Duration.ofSeconds(5)).until(() -> calls.get() > beforeStale + 1);
                assertThat(refs.heartbeatSender().isDegraded()).isTrue();
                assertThatThrownBy(() -> taskManager.verifyControlEpochForAdmission(5L))
                        .isInstanceOf(ControlEpochFenceException.class);
                heartbeat.set(HEARTBEAT);
                await().atMost(Duration.ofSeconds(5)).until(() -> !refs.heartbeatSender().isDegraded());
                taskManager.verifyControlEpochForAdmission(5L);
                assertThat(repairs.get()).isZero();

                heartbeat.set(MISSING);
                await().atMost(Duration.ofSeconds(5)).until(() -> refs.heartbeatSender().isDegraded()
                        && repairs.get() > 0);
                assertThatThrownBy(() -> taskManager.verifyControlEpochForAdmission(5L))
                        .isInstanceOf(ControlEpochFenceException.class);
                refresh.set(REGISTERED);
                int prior = repairs.get();
                await().atMost(Duration.ofSeconds(5)).until(() -> repairs.get() > prior + 1);
                assertThat(refs.heartbeatSender().isDegraded()).isTrue(); // repair ACK is not heartbeat ACK.
                heartbeat.set(HEARTBEAT);
                await().atMost(Duration.ofSeconds(5)).until(() -> !refs.heartbeatSender().isDegraded());
                taskManager.verifyControlEpochForAdmission(5L);

                refresh.set(FENCED);
                heartbeat.set(MISSING);
                await().atMost(Duration.ofSeconds(5)).until(() -> refs.heartbeatSender().isFenced());
                assertThat(refs.heartbeatSender().isDegraded()).isTrue();
                assertThatThrownBy(taskManager::resumeMembershipAdmission).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> taskManager.verifyControlEpochForAdmission(5L))
                        .isInstanceOf(ControlEpochFenceException.class);
                heartbeat.set(HEARTBEAT);
                assertThat(refs.heartbeatSender().isFenced()).isTrue();
            } finally {
                WorkerHeartbeatBootstrap.stopHeartbeat(refs);
                if (refs.registrationClient() != null) refs.registrationClient().close();
            }
        } finally { server.stop(0); }
    }

    @Test
    void unknownStartupKeepsOriginalClientAndConditionallyRepairsWithoutSecondInitialPost() throws Exception {
        var first = new AtomicReference<>(UNKNOWN);
        var refresh = new AtomicReference<>(REGISTERED);
        var initialCalls = new AtomicInteger();
        var repairs = new AtomicInteger();
        var server = controlServer(first, refresh, new AtomicReference<>(HEARTBEAT), initialCalls,
                repairs, new AtomicInteger());
        try (var taskManager = TaskManager.forHttpWiringOnly()) {
            taskManager.requireControlEpochHandshake();
            var refs = refs(taskManager);
            try {
                assertThatThrownBy(() -> WorkerHeartbeatBootstrap.register(config(server, 1), refs))
                        .isInstanceOf(org.pangrova.common.exception.BootstrapFailedException.class);
                var originalClient = refs.registrationClient();
                assertThat(originalClient).isNotNull();
                assertThat(originalClient.hasAttemptedRegistration()).isTrue();
                assertThatThrownBy(() -> taskManager.verifyControlEpochForAdmission(5L))
                        .isInstanceOf(ControlEpochFenceException.class);
                WorkerHeartbeatBootstrap.register(config(server, 1), refs);
                assertThat(refs.registrationClient()).isSameAs(originalClient);
                assertThat(initialCalls.get()).isEqualTo(1);
                assertThat(repairs.get()).isEqualTo(1);
                taskManager.verifyControlEpochForAdmission(5L);
                refresh.set(FENCED);
                assertThatThrownBy(() -> WorkerHeartbeatBootstrap.register(config(server, 3), refs))
                        .isInstanceOf(WorkerMembershipFencedException.class);
                assertThat(repairs.get()).isEqualTo(2); // terminal conflict is never a generic retry.
            } finally {
                if (refs.registrationClient() != null) refs.registrationClient().close();
            }
        } finally { server.stop(0); }
    }

    @Test
    void slowControlReplyCannotOutliveCompleteBodyDeadline() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var release = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        server.setExecutor(executor);
        server.createContext("/slow", exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(200, 2);
            try (var out = exchange.getResponseBody()) {
                out.write('x');
                out.flush();
                release.await(5, TimeUnit.SECONDS);
                out.write('y');
            } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        });
        server.start();
        try {
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.getAddress().getPort()
                    + "/slow")).POST(HttpRequest.BodyPublishers.noBody()).build();
            long started = System.nanoTime();
            assertThatThrownBy(() -> WorkerMembershipControlExchange.send(
                    HttpClient.newHttpClient(), request, Duration.ofMillis(350)))
                    .isInstanceOf(HttpTimeoutException.class);
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(3));
        } finally {
            release.countDown();
            server.stop(0);
            executor.shutdownNow();
        }
    }

    private static WorkerComponentRefs refs(TaskManager taskManager) {
        var refs = new WorkerComponentRefs();
        refs.setTaskManager(taskManager);
        refs.setNativeCapabilityInventory(CapabilityInventoryCodec.encode(ActualNativeCatalogue.inventory()));
        return refs;
    }

    private static WorkerBootstrapConfig config(HttpServer server, int attempts) {
        var d = WorkerBootstrapConfig.withDefaults("membership-test");
        return new WorkerBootstrapConfig(d.workerId(), 0, 0,
                "http://127.0.0.1:" + server.getAddress().getPort(), 30, false,
                d.observabilityBootstrapConfig(), d.resourceConfig(), d.resultRetentionSeconds(), false,
                new WorkerBootstrapConfig.RegistrationRetryConfig(attempts, 1, 1), "localhost", "fixture-secret",
                d.shuffleMode(), d.cacheConfig(), "localhost", d.shuffleAdvertisedHost(),
                d.nativeFunctionConfig(), d.transportSecurityConfig(), d.admissionStateDirectory(),
                d.fileStorageConfig());
    }

    private static HttpServer controlServer(AtomicReference<Reply> first, AtomicReference<Reply> refresh,
            AtomicReference<Reply> heartbeat, AtomicInteger initial, AtomicInteger repairs, AtomicInteger calls)
            throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/workers/register", exchange -> {
            initial.incrementAndGet();
            send(exchange, first.get());
        });
        server.createContext("/v1/workers/refresh", exchange -> {
            repairs.incrementAndGet();
            send(exchange, refresh.get());
        });
        server.createContext("/v1/worker/heartbeat", exchange -> {
            calls.incrementAndGet();
            send(exchange, heartbeat.get());
        });
        server.start();
        return server;
    }

    private static void send(HttpExchange exchange, Reply reply) throws IOException {
        exchange.getRequestBody().readAllBytes();
        if (!"Bearer fixture-secret".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
            exchange.sendResponseHeaders(401, -1);
            exchange.close();
            return;
        }
        byte[] bytes = reply.body().getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(reply.status(), bytes.length);
        try (var output = exchange.getResponseBody()) { output.write(bytes); }
    }
}
