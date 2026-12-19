package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationSpillTest {
    @TempDir Path root;

    @Test
    void holdsTheOriginalBytesUntilNativeFilesActuallyRetire() throws IOException {
        var allocator = new LanceFinalizationSpill(root, 10);
        var first = allocator.reserve(producer(6));
        var second = allocator.reserve(producer(4));
        assertThat(first.path()).isNotEqualTo(second.path()).startsWith(root);
        assertThat(first.bytes()).isEqualTo(6);
        var nativeFile = Files.createFile(first.path().resolve("out.lance"));
        assertThatThrownBy(first::close).isInstanceOf(DirectoryNotEmptyException.class);
        assertThatThrownBy(() -> allocator.reserve(producer(1))).isInstanceOf(IOException.class);
        Files.delete(nativeFile);
        first.close();
        first.close();
        try (var reused = allocator.reserve(producer(6))) {
            assertThat(reused.path()).isNotEqualTo(first.path());
            assertThat(Files.isDirectory(reused.path())).isTrue();
        }
        second.close();
        assertThat(Files.exists(second.path())).isFalse();
    }

    @Test
    void rejectsUnsignedAndOversizedSpillWithoutCreatingAnyDirectory() throws IOException {
        var allocator = new LanceFinalizationSpill(root, 10);
        assertThatThrownBy(() -> allocator.reserve(producer(0))).hasMessageContaining("original producer spill grant");
        assertThatThrownBy(() -> allocator.reserve(producer(11))).isInstanceOf(IOException.class);
        try (var children = Files.list(root)) {
            assertThat(children).isEmpty();
        }
    }

    @Test
    void concurrentOriginalProducersDoNotOverbookTheWorkerVolume() throws Exception {
        var allocator = new LanceFinalizationSpill(root, 10);
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(compete(allocator, producer(6, 1), ready, start));
            var second = executor.submit(compete(allocator, producer(6, 2), ready, start));
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            try (var left = first.get(5, TimeUnit.SECONDS).orElse(null);
                    var right = second.get(5, TimeUnit.SECONDS).orElse(null)) {
                assertThat((left == null) != (right == null)).isTrue();
                try (var children = Files.list(root)) {
                    assertThat(children).hasSize(1);
                }
            }
            try (var wholeVolume = allocator.reserve(producer(10, 3))) {
                assertThat(wholeVolume.bytes()).isEqualTo(10);
            }
        } finally {
            start.countDown();
            executor.shutdownNow();
        }
    }

    private static Callable<Optional<LanceFinalizationSpill.Grant>> compete(LanceFinalizationSpill allocator,
            LanceCompactionFinalWorkerLease lease, CountDownLatch ready, CountDownLatch start) {
        return () -> {
            ready.countDown();
            if (!start.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Other producer did not start");
            try {
                return Optional.of(allocator.reserve(lease));
            } catch (IOException denied) {
                assertThat(denied).hasMessage("Original indexed finalization spill capacity is unavailable");
                return Optional.empty();
            }
        };
    }

    private static LanceCompactionFinalWorkerLease producer(long bytes) {
        return producer(bytes, 1);
    }

    private static LanceCompactionFinalWorkerLease producer(long bytes, long run) {
        var owner = new ExecutionAnchor(new UUID(0, run).toString(), "coord", "inc", 1,
                Instant.EPOCH, Instant.ofEpochMilli(10));
        var original = new LanceCompactionAuthority.StageSource.BTreeContributor(new UUID(0, 7), 1, "a".repeat(64));
        return new LanceCompactionFinalWorkerLease(owner, 1, 1, target("producer", 2), target("observer", 3),
                LanceFinalizationRole.PRODUCER, 4096, 4096, original, bytes);
    }

    private static LanceCompactionFinalWorkerLease.Target target(String name, long id) {
        return new LanceCompactionFinalWorkerLease.Target(name, new WorkerExecutionIdentity(
                new UUID(1, id).toString(), new UUID(2, id).toString()));
    }
}
