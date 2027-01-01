package org.pangrova.coordinator.scheduler;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.http.TaskAdmitted;
import org.pangrova.protocol.http.TaskResultEndpoint;
import org.pangrova.protocol.http.TaskSubmitAck;
import org.pangrova.protocol.rest.task.ExecutionOwnerIdentity;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.scheduler.api.enums.ErrorCategory;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.scheduler.api.exception.TaskDispatchException;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RemoteTaskDispatcherMetaSelectionTest {
    private static final ExecutionOwnerIdentity OWNER =
            new ExecutionOwnerIdentity("coordinator-1", "incarnation-1", 7);

    @Test
    void emitsExactCanonicalSealBeforeFirstSubmissionOnlyOnce() throws Exception {
        var requests = new AtomicInteger();
        var received = new AtomicReference<SubmitTaskRequest>();
        var server = startServer(body -> {
            requests.incrementAndGet();
            received.set(SubmitTaskRequest.decode(body));
            return admitted();
        });
        var emitted = new AtomicInteger();
        var emittedRequest = new AtomicReference<SubmitTaskRequest>();
        try (var dispatcher = dispatcher(emitted, emittedRequest, null)) {
            var worker = worker(server.getAddress().getPort());
            var result = dispatcher.dispatch(request(), worker);
            assertThat(result.taskId()).isEqualTo("task-meta");
            assertThat(emitted).hasValue(1);
            var sent = received.get();
            assertThat(sent).isEqualTo(emittedRequest.get());
            assertThat(emittedRequest.get().taskRequest().getAttempt().hasWorkerExecutionIdentity()).isTrue();
            assertThat(emittedRequest.get().taskRequest().getAttempt().getControlEpoch()).isEqualTo(2);
            var seal = CanonicalTaskAdmissionSeals.create(sent.taskRequest());
            assertThat(seal.getAttempt()).isEqualTo(sent.taskRequest().getAttempt());
            assertThat(seal.getCanonicalRequestChecksum().getDigest())
                    .isEqualTo(CanonicalTaskAdmissionSeals.create(
                            emittedRequest.get().taskRequest()).getCanonicalRequestChecksum().getDigest());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void failedTaskSelectionEmissionBlocksSyncAndAsyncHttpSubmission() throws Exception {
        var requests = new AtomicInteger();
        var server = startServer(body -> {
            requests.incrementAndGet();
            return admitted();
        });
        try (var dispatcher = dispatcher(new AtomicInteger(), new AtomicReference<>(),
                new IllegalStateException("original source task selection unavailable"))) {
            var worker = worker(server.getAddress().getPort());
            assertThatThrownBy(() -> dispatcher.dispatch(request(), worker))
                    .isInstanceOf(TaskDispatchException.class)
                    .hasRootCauseMessage("original source task selection unavailable")
                    .satisfies(failure -> assertThat(((TaskDispatchException) failure).getCategory())
                            .isEqualTo(ErrorCategory.WORKER_FATAL));
            assertThatThrownBy(() -> dispatcher.dispatchAsync(request(), worker).get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TaskDispatchException.class)
                    .satisfies(failure -> assertThat(((TaskDispatchException) failure.getCause()).getCategory())
                            .isEqualTo(ErrorCategory.WORKER_FATAL));
            assertThat(requests).hasValue(0);
        } finally {
            server.stop(0);
        }
    }

    private static RemoteTaskDispatcher dispatcher(AtomicInteger emitted,
            AtomicReference<SubmitTaskRequest> emittedRequest, RuntimeException failure) {
        var dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider());
        dispatcher.setControlEpochSupplier(() -> 2L);
        dispatcher.setExecutionOwnerResolver(ignored -> OWNER);
        dispatcher.setMetaTaskSelectionEmitter((request, worker) -> {
            emitted.incrementAndGet();
            emittedRequest.set(request);
            if (failure != null) throw failure;
            return com.google.protobuf.ByteString.EMPTY;
        });
        return dispatcher;
    }

    private static SubmitTaskRequest request() {
        SubmitTaskRequest fixture = org.pangrova.coordinator.CanonicalTaskRequestTestFixture.request(
                "task-meta", "q-meta", 0, 0,
                org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ,
                "plan".getBytes(StandardCharsets.UTF_8));
        var canonical = fixture.taskRequest();
        return SubmitTaskRequest.from(canonical.toBuilder()
                .setAttempt(canonical.getAttempt().toBuilder()
                        .setControlEpoch(0).clearExecutionOwner())
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId("meta-selection-grant").setCpuSlots(1).setNativeMemoryBytes(1024)
                        .setShuffleBufferBytes(1024).build())
                .setExecutionOptions(canonical.getExecutionOptions().toBuilder().setDirectResultOutput(true))
                .build());
    }

    private static WorkerInfo worker(int port) {
        return new WorkerInfo("worker-meta", "127.0.0.1", port, 0, 0, HealthState.ACTIVE, MemoryPressure.NONE,
                0.1, 0, 4L * 1024 * 1024 * 1024, Instant.now(), 0.9, null, 2, null, List.of(), null,
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.canonicalInventory(), 0,
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-meta"));
    }

    private static TaskSubmitAck admitted() {
        var endpoint = TaskResultEndpoint.newBuilder().setHost("127.0.0.1").setPort(1)
                .setTicket("ticket").setProtocol(org.pangrova.common.client.enums.ResultProtocol.GRPC.value());
        return TaskSubmitAck.newBuilder().setAdmitted(
                TaskAdmitted.newBuilder().setTaskId("task-meta").setResultEndpoint(endpoint)).build();
    }

    private static HttpServer startServer(Responder responder) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/task", exchange -> {
            try {
                byte[] body = exchange.getRequestBody().readAllBytes();
                byte[] bytes = responder.reply(body).toByteArray();
                exchange.getResponseHeaders().set("Content-Type", SubmitTaskRequest.MEDIA_TYPE);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            } finally {
                exchange.close();
            }
        });
        server.start();
        return server;
    }

    @FunctionalInterface
    private interface Responder {
        TaskSubmitAck reply(byte[] body) throws IOException;
    }
}
