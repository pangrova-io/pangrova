package org.pangrova.worker.execution;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.ValidatedTaskSubmission;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompositeTaskExecutorTest {

    @Test
    void routesCdcTasksToTheWorkerBackendAndNativeTasksToNative() {
        RecordingNative nativeExecutor = new RecordingNative();
        RecordingBackend backend = new RecordingBackend();
        CompositeTaskExecutor executor = new CompositeTaskExecutor(nativeExecutor, java.util.List.of(backend));

        long workerHandle = executor.createTask(cdcRequest());
        assertThat(executor.isWorkerExecuted(workerHandle)).isTrue();
        assertThat(nativeExecutor.created).isZero();
        assertThat(backend.created).isEqualTo(1);

        executor.startTask(workerHandle);
        assertThat(backend.started).isEqualTo(1);
        assertThat(executor.isFinished(workerHandle)).isTrue();
        assertThat(executor.getTaskStatus(workerHandle)).containsExactly((byte) 7);
        assertThatThrownBy(() -> executor.executeCommand(workerHandle, new byte[]{1}))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(executor.releaseTask(workerHandle)).contains(new byte[]{7});

        long nativeHandle = executor.createTask(nativeRequest());
        assertThat(executor.isWorkerExecuted(nativeHandle)).isFalse();
        assertThat(nativeExecutor.created).isEqualTo(1);
        executor.close();
        assertThat(backend.closed).isTrue();
    }

    @Test
    void distinctWorkerBackendsRouteToTheirOwnHandlesAndCloseExactlyOnce() {
        var nativeExecutor = new RecordingNative();
        var cdc = new RecordingBackend();
        var validation = new RecordingBackend(TaskKind.TASK_KIND_BACKGROUND_VALIDATE);
        var executor = new CompositeTaskExecutor(nativeExecutor, java.util.List.of(cdc, validation));

        long cdcHandle = executor.createTask(cdcRequest());
        long validationHandle = executor.createTask(TaskRequest.newBuilder()
                .setAttempt(attempt())
                .setTaskKind(TaskKind.TASK_KIND_BACKGROUND_VALIDATE)
                .build());

        assertThat(validationHandle).isNotEqualTo(cdcHandle);
        assertThat(cdc.created).isEqualTo(1);
        assertThat(validation.created).isEqualTo(1);
        assertThat(nativeExecutor.created).isZero();
        executor.startTask(cdcHandle);
        executor.startTask(validationHandle);
        assertThat(cdc.started).isEqualTo(1);
        assertThat(validation.started).isEqualTo(1);
        assertThat(executor.releaseTask(cdcHandle)).contains(new byte[]{7});
        assertThat(executor.releaseTask(validationHandle)).contains(new byte[]{7});

        cdc.failClose = true;
        assertThatThrownBy(executor::close).hasMessageContaining("backend has not drained");
        assertThat(cdc.closeCalls).isEqualTo(1);
        assertThat(validation.closeCalls).isEqualTo(1);
        cdc.failClose = false;
        executor.close();
        executor.close();
        assertThat(cdc.closeCalls).isEqualTo(2);
        assertThat(validation.closeCalls).isEqualTo(1);
    }

    @Test
    void duplicateKindRegistrationIsRejectedAtConstruction() {
        assertThatThrownBy(() -> new CompositeTaskExecutor(new RecordingNative(),
                java.util.List.of(new RecordingBackend(), new RecordingBackend())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Multiple Worker backends claim task kind");
    }

    @Test
    void forwardsTheSameAdmissionToTheNativeOwner() {
        var nativeExecutor = new RecordingNative();
        var admission = new ValidatedTaskSubmission(
                SubmitTaskRequest.from(ActualNativeTaskFixture.valuesTaskRequest(false)));
        try (var executor = new CompositeTaskExecutor(nativeExecutor, java.util.List.of(new RecordingBackend()))) {
            assertThat(executor.createAdmittedTask(admission)).isEqualTo(11);
            assertThat(nativeExecutor.admission).isSameAs(admission);
            assertThat(nativeExecutor.created).isZero();
        }
    }

    @Test
    void copyUsesTheSameNativeOwnerWithOrWithoutCdc() {
        try (var nativeExecutor = new NativeTaskExecutor();
                var composite = new CompositeTaskExecutor(nativeExecutor, java.util.List.of(new RecordingBackend()))) {
            assertThat(NativeTaskExecutor.ownerOf(nativeExecutor)).containsSame(nativeExecutor);
            assertThat(NativeTaskExecutor.ownerOf(composite)).containsSame(nativeExecutor);
            assertThat(NativeTaskExecutor.ownerOf(new RecordingNative())).isEmpty();
        }
    }

    private static TaskRequest cdcRequest() {
        return TaskRequest.newBuilder()
                .setAttempt(attempt())
                .setTaskKind(TaskKind.TASK_KIND_CDC_INGEST)
                .build();
    }

    private static TaskRequest nativeRequest() {
        return TaskRequest.newBuilder()
                .setAttempt(attempt())
                .setTaskKind(TaskKind.TASK_KIND_READ)
                .build();
    }

    private static TaskAttemptId attempt() {
        return TaskAttemptId.newBuilder().setQueryOrJobId("query").setTaskId("task")
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1).build();
    }

    private static final class RecordingBackend implements WorkerExecutedTaskBackend {
        private int created;
        private int started;
        private boolean closed;
        private boolean failClose;
        private int closeCalls;
        private final TaskKind kind;

        private RecordingBackend() {
            this(TaskKind.TASK_KIND_CDC_INGEST);
        }

        private RecordingBackend(TaskKind kind) {
            this.kind = kind;
        }

        @Override
        public boolean supports(TaskKind taskKind) {
            return taskKind == kind;
        }

        @Override
        public long create(TaskRequest request) {
            created++;
            return 41;
        }

        @Override
        public void start(long handle) {
            started++;
        }

        @Override
        public boolean isFinished(long handle) {
            return true;
        }

        @Override
        public boolean awaitFinished(long handle, int waitMillis) {
            return isFinished(handle);
        }

        @Override
        public byte[] getTaskStatus(long handle) {
            return new byte[]{7};
        }

        @Override
        public void cancel(long handle) {
        }

        @Override
        public java.util.List<byte[]> getCommitFragments(long handle) {
            return java.util.List.of(new byte[]{8});
        }

        @Override
        public Optional<byte[]> release(long handle) {
            return Optional.of(new byte[]{7});
        }

        @Override
        public void close() {
            closeCalls++;
            if (failClose) {
                throw new IllegalStateException("backend has not drained");
            }
            closed = true;
        }
    }

    private static final class RecordingNative implements TaskExecutor {
        private int created;
        private ValidatedTaskSubmission admission;

        @Override
        public long createAdmittedTask(ValidatedTaskSubmission value) {
            admission = value;
            return 11;
        }

        @Override
        public long createTask(TaskRequest request) {
            created++;
            return 11;
        }

        @Override
        public void startTask(long executorHandle) {
        }

        @Override
        public void startResultTask(long executorHandle, Runnable onReady) {
            onReady.run();
        }

        @Override
        public Optional<byte[]> releaseTask(long executorHandle) {
            return Optional.empty();
        }

        @Override
        public void cancelTask(long executorHandle) {
        }

        @Override
        public byte[] executeCommand(long executorHandle, byte[] commandProto) {
            return new byte[0];
        }

        @Override
        public byte[] pushExchangeChunk(long executorHandle, byte[] metadata, byte[] data) {
            return new byte[0];
        }

        @Override
        public boolean isFinished(long executorHandle) {
            return true;
        }

        @Override
        public boolean awaitFinished(long executorHandle, int waitMillis) {
            return isFinished(executorHandle);
        }

        @Override
        public byte[] getTaskStatus(long executorHandle) {
            return new byte[0];
        }

        @Override
        public byte[] getTaskStats(long executorHandle) {
            return new byte[0];
        }
    }
}
