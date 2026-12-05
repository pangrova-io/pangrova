package org.pangrova.worker.task;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.protocol.http.TaskStatusAck;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.memory.MemoryRefs;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** A real Native owner and HTTP report transport must not wait for a progress ACK to retire. */
@Tag("native-required")
@ResourceLock(ActualNativeTaskFixture.RUNTIME_LOCK)
class TaskProgressDeliveryTest {
    @Test
    void nativeCompletionPublishesWhileRunningAcknowledgementIsPending() throws Exception {
        var progress = new AtomicReference<TaskStatusReport>();
        var terminal = new AtomicReference<TaskStatusReport>();
        var proceed = new CountDownLatch(1);
        var progressArrived = new CountDownLatch(1);
        var terminalArrived = new CountDownLatch(1);
        var progressRequests = new AtomicInteger();
        var endpoint = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var handlers = Executors.newFixedThreadPool(2);
        endpoint.setExecutor(handlers);
        endpoint.createContext("/v1/task/status-report", exchange -> {
            try (exchange) {
                var report = TaskStatusWire.decode(exchange.getRequestBody().readAllBytes());
                var directive = TaskStatusAck.Directive.CONTINUE;
                if ("RUNNING".equals(report.state())) {
                    progressRequests.incrementAndGet();
                    progress.set(report);
                    progressArrived.countDown();
                    if (!proceed.await(20, TimeUnit.SECONDS)) {
                        exchange.sendResponseHeaders(504, -1);
                        return;
                    }
                    // A newer FINISHED is authoritative; the late progress must not be retried.
                    directive = TaskStatusAck.Directive.STALE_REJECTED;
                } else if ("FINISHED".equals(report.state())) {
                    terminal.set(report);
                    terminalArrived.countDown();
                }
                byte[] ack = TaskStatusAck.newBuilder().setTaskId(report.taskId())
                        .setSequence(report.reportSequence()).setDirective(directive).build().toByteArray();
                exchange.getResponseHeaders().set("Content-Type", TaskStatusWire.MEDIA_TYPE);
                exchange.sendResponseHeaders(200, ack.length);
                exchange.getResponseBody().write(ack);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        endpoint.start();
        var submitter = Executors.newSingleThreadExecutor();
        try (var runtime = new ActualNativeTaskFixture();
                var reporter = new RemoteTaskStatusReporter("http://127.0.0.1:" + endpoint.getAddress().getPort(),
                        TestObservability.TRACING, TestObservability.METRICS, null)) {
            var resources = new ResourceManager(runtime.arbitrator(), new ThreadBudgetTracker(8, 4, 2),
                    new SpillManager());
            var monitor = Executors.newSingleThreadExecutor();
            long available = runtime.arbitrator().getAvailableMemory();
            try (var manager = new TaskManager(new TaskManagerContext(reporter, runtime.executor(),
                    new MemoryRefs(resources, runtime.nodePool(), null), runtime.transports(), monitor),
                    "progress-independent-worker", 0.0, runtime.admissionIncarnation(),
                    TaskLifecycleMetrics.disabled())) {
                var request = runtime.valuesRequest(false);
                var submission = CompletableFuture.supplyAsync(
                        () -> manager.submitTask(SubmitTaskRequest.from(request)), submitter);
                try {
                    assertThat(progressArrived.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(terminalArrived.await(5, TimeUnit.SECONDS))
                            .as("Native terminal report must not wait for RUNNING ACK").isTrue();
                    var completed = terminal.get();
                    assertThat(completed.reportSequence()).isGreaterThan(progress.get().reportSequence());
                    assertThat(completed.canonicalStatus().getAttempt()).isEqualTo(request.getAttempt());
                    assertThat(completed.canonicalStatus().getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
                    assertThat(completed.canonicalStatus().getExecutionDrainState())
                            .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED);
                    String id = submission.get(5, TimeUnit.SECONDS);
                    var info = manager.tasks.get(id);
                    await().atMost(Duration.ofSeconds(5)).until(info::resourcesReleased);
                    assertThat(info.executorHandle()).isZero();
                    assertThat(runtime.arbitrator().getAvailableMemory()).isEqualTo(available);
                    assertThat(progressRequests).hasValue(1);
                } finally {
                    proceed.countDown();
                    submission.get(10, TimeUnit.SECONDS);
                }
            }
        } finally {
            proceed.countDown();
            endpoint.stop(0);
            org.pangrova.common.concurrency.ExecutorDrain.shutdownAndAwait(handlers, 3_000);
            org.pangrova.common.concurrency.ExecutorDrain.shutdownAndAwait(submitter, 3_000);
        }
    }
}
