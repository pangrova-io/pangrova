package org.pangrova.worker.task;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.observability.api.metrics.DoubleHistogram;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.LongUpDownCounter;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.api.metrics.ObservableDoubleGauge;
import org.pangrova.observability.sdk.metrics.WorkerMetrics;
import org.pangrova.worker.enums.TaskState;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The task lifecycle instruments must move exactly once per real task record, on every path that
 * arms or releases one, and terminal observations must follow the real terminal transition.
 */
class TaskLifecycleMetricsTest {

    private static final String RECEIVED = "pangrova.worker.tasks.received";
    private static final String RUNNING = "pangrova.worker.tasks.running";
    private static final String COMPLETED = "pangrova.worker.tasks.completed";
    private static final String FAILED = "pangrova.worker.tasks.failed";
    private static final String DURATION = "pangrova.worker.task.duration";

    @TempDir
    private Path directory;

    @Test
    void registrationRecordsOneReceivedAndRetentionRecordsNone() {
        var recorder = new RecordingMetricsProvider();
        var tasks = new WorkerTaskRegistry(8, metrics(recorder));

        tasks.register(running("registered", "query"));
        tasks.retainForCleanup(running("retained", "query"));

        assertThat(recorder.deltas(RECEIVED)).containsExactly(1L);
    }

    @Test
    void runningMovesOncePerTaskRecordAcrossEveryReleasePath() {
        var recorder = new RecordingMetricsProvider();
        var tasks = new WorkerTaskRegistry(8, metrics(recorder));
        var removed = running("removed", "query");
        var released = running("released", "query");
        var owner = running("shared", "query");
        var impostor = running("shared", "query");
        var alreadyTerminal = running("already-terminal", "query");
        finish(alreadyTerminal);

        tasks.register(removed);
        tasks.register(released);
        tasks.register(owner);
        assertThatThrownBy(() -> tasks.register(impostor))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Task resource owner already exists: shared");
        tasks.register(alreadyTerminal);

        assertThat(tasks.remove(removed)).isTrue();
        tasks.releaseLiveTask(released);
        tasks.releaseLiveTask(released);
        tasks.releaseLiveTask(impostor);
        tasks.releaseLiveTask(alreadyTerminal);
        tasks.releaseLiveTask(owner);

        assertThat(recorder.deltas(RUNNING)).containsExactly(1L, 1L, 1L, -1L, -1L, -1L);
    }

    @Test
    void aRearmedTaskRecordPairsItsOwnSecondObservation() {
        var recorder = new RecordingMetricsProvider();
        var tasks = new WorkerTaskRegistry(8, metrics(recorder));
        var info = running("rearmed", "query");

        tasks.register(info);
        assertThat(tasks.remove(info)).isTrue();
        tasks.retainForCleanup(info);
        tasks.releaseLiveTask(info);

        assertThat(recorder.deltas(RUNNING)).containsExactly(1L, -1L, 1L, -1L);
    }

    @Test
    void everyTerminalStateRecordsItsOwnOutcomeAndExactlyOneDuration() {
        var recorder = new RecordingMetricsProvider();
        try (var manager = new TaskManager(ProcessIncarnationStore.open(directory), metrics(recorder))) {
            register(manager, "finished");
            register(manager, "failed");
            register(manager, "cancelled");

            assertThat(manager.transition("finished", TaskState.INITIALIZING)).isTrue();
            assertThat(manager.transition("finished", TaskState.RUNNING)).isTrue();
            assertThat(manager.transition("finished", TaskState.FINISHING)).isTrue();
            assertThat(manager.transition("finished", TaskState.FINISHED)).isTrue();

            assertThat(manager.transition("failed", TaskState.INITIALIZING)).isTrue();
            assertThat(manager.transition("failed", TaskState.FAILED)).isTrue();

            assertThat(manager.transition("cancelled", TaskState.INITIALIZING)).isTrue();
            assertThat(manager.transition("cancelled", TaskState.CANCELLING)).isTrue();
            assertThat(manager.transition("cancelled", TaskState.CANCELLED)).isTrue();

            assertThat(recorder.deltas(RECEIVED)).containsExactly(1L, 1L, 1L);
            assertThat(recorder.deltas(RUNNING)).containsExactly(1L, 1L, 1L, -1L, -1L, -1L);
            assertThat(recorder.deltas(COMPLETED)).containsExactly(1L);
            assertThat(recorder.deltas(FAILED)).containsExactly(1L);
            assertThat(recorder.samples(DURATION)).hasSize(3).allSatisfy(
                    seconds -> assertThat(seconds).isNotNegative());
        }
    }

    @Test
    void aRepeatedTerminalTransitionRequestRecordsNothingFurther() {
        var recorder = new RecordingMetricsProvider();
        try (var manager = new TaskManager(ProcessIncarnationStore.open(directory), metrics(recorder))) {
            register(manager, "failed");
            assertThat(manager.transition("failed", TaskState.INITIALIZING)).isTrue();
            assertThat(manager.transition("failed", TaskState.FAILED)).isTrue();

            assertThat(manager.transition("failed", TaskState.FAILED)).isFalse();
            assertThat(manager.transition("failed", TaskState.FINISHED)).isFalse();

            assertThat(recorder.deltas(FAILED)).containsExactly(1L);
            assertThat(recorder.samples(DURATION)).hasSize(1);
            assertThat(recorder.deltas(RUNNING)).containsExactly(1L, -1L);
        }
    }

    @Test
    void aTerminalObservationWithoutATerminalInstantMovesNothing() {
        var recorder = new RecordingMetricsProvider();
        var info = running("still-running", "query");

        assertThatThrownBy(() -> metrics(recorder).observeTerminal(info, TaskState.FINISHED))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("still-running");

        assertThat(recorder.deltas(COMPLETED)).isEmpty();
        assertThat(recorder.samples(DURATION)).isEmpty();
    }

    @Test
    void theRecordingProviderSeesEveryInstrumentWorkerMetricsRegisters() {
        var recorder = new RecordingMetricsProvider();

        metrics(recorder);

        assertThat(recorder.gauges).containsExactlyInAnyOrder(
                "pangrova.worker.memory.used", "pangrova.worker.memory.reserved");
    }

    private static TaskLifecycleMetrics metrics(RecordingMetricsProvider recorder) {
        return new TaskLifecycleMetrics(new WorkerMetrics(recorder, () -> 0.0, () -> 0.0));
    }

    private static void register(TaskManager manager, String taskId) {
        manager.tasks.register(new TaskInfo(taskId, org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.request(taskId, "query-" + taskId, 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8)), Instant.now()));
    }

    private static TaskInfo running(String taskId, String queryId) {
        var info = new TaskInfo(taskId, org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.request(taskId, queryId, 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8)), Instant.now());
        assertThat(info.compareAndSetState(TaskState.RECEIVED, TaskState.INITIALIZING)).isTrue();
        assertThat(info.compareAndSetState(TaskState.INITIALIZING, TaskState.RUNNING)).isTrue();
        return info;
    }

    private static void finish(TaskInfo info) {
        assertThat(info.compareAndSetState(TaskState.RUNNING, TaskState.FINISHED)).isTrue();
    }

    private static final class RecordingMetricsProvider implements MetricsProvider {
        private final Map<String, List<Long>> deltas = new ConcurrentHashMap<>();
        private final Map<String, List<Double>> samples = new ConcurrentHashMap<>();
        private final List<String> gauges = new CopyOnWriteArrayList<>();

        @Override
        public LongCounter createCounter(String name, String description, String unit) {
            return value -> deltas.computeIfAbsent(name, key -> new CopyOnWriteArrayList<>()).add(value);
        }

        @Override
        public LongUpDownCounter createUpDownCounter(String name, String description, String unit) {
            return value -> deltas.computeIfAbsent(name, key -> new CopyOnWriteArrayList<>()).add(value);
        }

        @Override
        public DoubleHistogram createHistogram(String name, String description, String unit,
                                               List<Double> boundaries) {
            return value -> samples.computeIfAbsent(name, key -> new CopyOnWriteArrayList<>()).add(value);
        }

        @Override
        public ObservableDoubleGauge createGauge(String name, String description, String unit,
                                                 Supplier<Double> supplier) {
            gauges.add(name);
            return () -> { };
        }

        List<Long> deltas(String name) {
            return List.copyOf(deltas.getOrDefault(name, List.of()));
        }

        List<Double> samples(String name) {
            return List.copyOf(samples.getOrDefault(name, List.of()));
        }
    }
}
