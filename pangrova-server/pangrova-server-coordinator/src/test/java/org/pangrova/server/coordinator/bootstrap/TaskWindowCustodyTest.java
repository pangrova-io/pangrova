package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.protocol.meta.v1.TaskWindowDispatchAction;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TaskWindowCustodyTest {
    @TempDir Path root;

    @Test
    void oneExecutionOneOriginalEvenAcrossRestartOrDifferentTaskId() throws Exception {
        TaskWindowCustody custody;
        var process = ProcessIncarnationStore.open(root);
        try (AutoCloseable release = () -> process.closeAfterDrain(() -> {})) {
            var identity = process.identity().incarnationId();
            assertThatThrownBy(() -> TaskWindowCustody.begin(root, "other", "q")).isInstanceOf(IOException.class);
            custody = TaskWindowCustody.begin(root, identity, "q");
            assertThatThrownBy(() -> TaskWindowCustody.begin(root, identity, "q"))
                    .isInstanceOf(FileAlreadyExistsException.class);
            var request = TaskWindowMutationRequest.newBuilder().setExecutionId("q")
                    .setDispatch(TaskWindowDispatchAction.newBuilder().setTaskId("task-a"))
                    .setOperationId(ByteString.copyFromUtf8("operation")).build();
            var action = TaskWindowCustody.action(request);
            assertThatThrownBy(() -> custody.original(request)).isInstanceOf(IOException.class);
            custody.save(action, request.toByteArray());
            assertThatThrownBy(() -> custody.save(action, request.toByteArray()))
                    .isInstanceOf(FileAlreadyExistsException.class);
            assertThat(custody.original(request)).isEqualTo(request);
            var changed = request.toBuilder().setDispatch(request.getDispatch().toBuilder().setTaskId("task-b"));
            assertThatThrownBy(() -> custody.original(changed.build())).isInstanceOf(IOException.class);
            Files.write(custody.directory().resolve(action), new byte[] {1});
            assertThatThrownBy(() -> custody.original(request)).isInstanceOf(IOException.class);
        }
        var successor = ProcessIncarnationStore.open(root);
        try (AutoCloseable release = () -> successor.closeAfterDrain(() -> {})) {
            assertThatThrownBy(custody::requireCurrent).isInstanceOf(IOException.class);
            assertThatThrownBy(() -> TaskWindowCustody.begin(root, successor.identity().incarnationId(), "q"))
                    .isInstanceOf(FileAlreadyExistsException.class);
        }
    }


    @Test
    void concurrentDispatchersPublishOneCompleteOriginalAndOnlyOneMaySend() throws Exception {
        var process = ProcessIncarnationStore.open(root);
        try (AutoCloseable release = () -> process.closeAfterDrain(() -> {})) {
            String incarnation = process.identity().incarnationId();
            var first = TaskWindowCustody.begin(root, incarnation, "q");
            var second = TaskWindowCustody.current(root, incarnation, "q", ByteString.EMPTY);
            byte[] original = new byte[256 * 1024];
            original[original.length - 1] = 1;
            var barrier = new CyclicBarrier(2);
            var pool = Executors.newFixedThreadPool(2);
            try {
                Callable<Boolean> writer = () -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return first.saveOnce("task-request", original);
                };
                var result = pool.submit(writer);
                var other = pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return second.saveOnce("task-request", original);
                });
                assertThat(result.get(10, TimeUnit.SECONDS)).isNotEqualTo(other.get(10, TimeUnit.SECONDS));
            } finally {
                pool.shutdownNow();
            }
            assertThat(second.originalBytes("task-request", original.length).orElseThrow()).isEqualTo(original);
            assertThat(second.saveOnce("task-request", original)).isFalse();
            assertThatThrownBy(() -> first.saveOnce("task-request", new byte[] {2}))
                    .isInstanceOf(IOException.class).hasMessageContaining("Changed original");
        }
    }

    @Test
    void successorReadsExactOriginalForResolutionButCannotAdoptOrRewrite() throws Exception {
        TaskWindowMutationRequest request = TaskWindowMutationRequest.newBuilder().setExecutionId("q")
                .setDispatch(TaskWindowDispatchAction.newBuilder().setTaskId("task-a"))
                .setOperationId(ByteString.copyFromUtf8("operation")).build();
        var action = TaskWindowCustody.action(request);
        var process = ProcessIncarnationStore.open(root);
        try (AutoCloseable release = () -> process.closeAfterDrain(() -> {})) {
            var custody = TaskWindowCustody.begin(root, process.identity().incarnationId(), "q");
            custody.save(action, request.toByteArray());
        }
        var successor = ProcessIncarnationStore.open(root);
        try (AutoCloseable release = () -> successor.closeAfterDrain(() -> {})) {
            var recovered = TaskWindowCustody.recover(root, "q", ByteString.EMPTY).orElseThrow();
            assertThat(recovered.originalBytes(action, 64 * 1024)).isPresent();
            assertThat(recovered.originalBytes(action, 64 * 1024).orElseThrow())
                    .isEqualTo(request.toByteArray());
            assertThatThrownBy(() -> recovered.save(action, request.toByteArray()))
                    .isInstanceOf(IOException.class);
            assertThatThrownBy(() -> recovered.saveOnce(action, request.toByteArray()))
                    .isInstanceOf(IOException.class);
            assertThat(TaskWindowCustody.recover(root, "other", ByteString.EMPTY)).isEmpty();
        }
    }

    @Test
    void wrongPermissionsReplacementOrAliasedDirectoryNeverRecoverAnIntent() throws Exception {
        var process = ProcessIncarnationStore.open(root);
        try (AutoCloseable release = () -> process.closeAfterDrain(() -> {})) {
            var identity = process.identity().incarnationId();
            var custody = TaskWindowCustody.begin(root, identity, "q");
            Files.setPosixFilePermissions(custody.directory(), PosixFilePermissions.fromString("rwxr-x---"));
            assertThatThrownBy(custody::requireCurrent).isInstanceOf(IOException.class);
            Files.setPosixFilePermissions(custody.directory(), PosixFilePermissions.fromString("rwx------"));
            Path moved = Files.move(custody.directory(), root.resolve("moved"));
            Files.createSymbolicLink(custody.directory(), moved);
            assertThatThrownBy(() -> custody.save("dispatch", new byte[] {1})).isInstanceOf(IOException.class);
            Files.delete(custody.directory());
            Files.createDirectory(custody.directory(),
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
            assertThatThrownBy(custody::requireCurrent).isInstanceOf(IOException.class);
        }
    }
}
