package org.pangrova.coordinator.scheduler;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.enums.SchedulerCancellationStatus;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.task.TaskManager;

import static org.assertj.core.api.Assertions.assertThat;

class RemoteTaskDispatcherRecoveryTest {
    @Test
    void durableSealsProveCurrentAndExpiredOldEpochClosureButRejectMismatchedIssuance() throws Exception {
        try (var worker = TaskManager.forHttpWiringOnly();
                var dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider())) {
            worker.requireControlEpochHandshake();
            worker.observeControlEpoch(1);
            var config = new WorkerHttpServer.WorkerHttpConfig(0, "localhost", 0);
            var server = new WorkerHttpServer(config, worker, TestExchangeTransport.INSTANCE);
            server.start();
            try {
                var request = request(worker, "issued");
                var original = issuance(request, server.getPort(), "execution");
                var drained = dispatcher.recoverTaskDrain(original).get(5, TimeUnit.SECONDS);
                assertThat(drained.status()).isEqualTo(SchedulerCancellationStatus.DRAINED);
                assertThat(drained.executionDrainReceipt().getAttempt()).isEqualTo(request.getAttempt());
                assertThat(drained.executionDrainReceipt().getExecutionDrainState())
                        .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);

                worker.observeControlEpoch(2);
                var expired = request(worker, "expired").toBuilder().setDeadlineEpochMs(1).build();
                var recovered = dispatcher.recoverTaskDrain(issuance(expired,
                        server.getPort(), "execution")).get(5, TimeUnit.SECONDS);
                assertThat(recovered.status()).isEqualTo(SchedulerCancellationStatus.DRAINED);
                assertThat(recovered.executionDrainReceipt().getAttempt()).isEqualTo(expired.getAttempt());
                assertThat(recovered.executionDrainReceipt().getError().getCode())
                        .isEqualTo("TASK_ADMISSION_EXPIRED_WITHOUT_LIVE_OWNER");

                var mismatched = dispatcher.recoverTaskDrain(issuance(request, server.getPort(), "other"))
                        .get(5, TimeUnit.SECONDS);
                assertThat(mismatched.status()).isEqualTo(SchedulerCancellationStatus.FAILED);
                assertThat(mismatched.errorMessage()).contains("changed its execution identity");
                assertThat(mismatched.executionDrainReceipt()).isNull();
            } finally {
                server.stop();
            }
        }
    }

    @Test
    void boundedCancellationRetainsTheSameCanonicalAdmissionAuthority() throws Exception {
        try (var worker = TaskManager.forHttpWiringOnly();
                var dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider())) {
            worker.requireControlEpochHandshake();
            worker.observeControlEpoch(1);
            var server = new WorkerHttpServer(new WorkerHttpServer.WorkerHttpConfig(0, "localhost", 0),
                    worker, TestExchangeTransport.INSTANCE);
            server.start();
            try {
                var request = request(worker, "bounded");
                var actual = dispatcher.cancelTask(SubmitTaskRequest.from(request), "localhost", server.getPort(),
                        Duration.ofSeconds(2));
                assertThat(actual.isSuccess()).isTrue();
                assertThat(actual.executionDrainReceipt().getAttempt()).isEqualTo(request.getAttempt());
                assertThat(actual.executionDrainReceipt().getExecutionDrainState())
                        .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);
            } finally {
                server.stop();
            }
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(8)
    void boundedCancellationDoesNotWaitForAnUnfinishedResponseBody() throws Exception {
        try (var worker = TaskManager.forHttpWiringOnly();
                var dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider())) {
            var request = request(worker, "bounded-response");
            var observed = new AtomicReference<TaskAdmissionSealRequest>();
            var responseStarted = new CountDownLatch(1);
            var finish = new CountDownLatch(1);
            var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/v1/task/bounded-response", exchange -> {
                try {
                    observed.set(TaskAdmissionSealRequest.parseFrom(exchange.getRequestBody().readAllBytes()));
                    exchange.getResponseHeaders().set("Content-Type", "application/x-protobuf");
                    exchange.sendResponseHeaders(200, 0);
                    exchange.getResponseBody().write(0);
                    exchange.getResponseBody().flush();
                    responseStarted.countDown();
                    finish.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    exchange.close();
                }
            });
            server.start();
            try {
                var actual = dispatcher.cancelTask(SubmitTaskRequest.from(request), "localhost",
                        server.getAddress().getPort(), Duration.ofSeconds(2));
                assertThat(responseStarted.await(1, TimeUnit.SECONDS)).isTrue();
                assertThat(observed.get()).isEqualTo(CanonicalTaskAdmissionSeals.create(request));
                assertThat(actual.status()).isEqualTo(SchedulerCancellationStatus.FAILED);
                assertThat(actual.retryable()).isTrue();
                assertThat(actual.executionDrainReceipt()).isNull();
            } finally {
                finish.countDown();
                server.stop(0);
            }
        }
    }

    private static TaskStateEvent issuance(TaskRequest request, int port, String queryId) {
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var owner = seal.getAttempt().getExecutionOwner();
        var issuance = new TaskIssuance("localhost", port, owner.getOwnerIncarnation(),
                owner.getFencingToken(), seal.toByteArray());
        return new TaskStateEvent(JournalEventContext.create(1, owner.getOwnerId()),
                queryId, seal.getAttempt().getTaskId(), "worker", "SCHEDULED", 0, 0, issuance);
    }

    private static TaskRequest request(TaskManager worker, String taskId) {
        var request = CanonicalTaskRequestTestFixture.builder(taskId, "execution", 0, 0,
                TaskKind.TASK_KIND_READ, new byte[] {1});
        return request.setAttempt(request.getAttempt().toBuilder()
                .setWorkerExecutionIdentity(worker.workerExecutionIdentity().toProto())).build();
    }
}
