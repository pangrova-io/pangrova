package org.pangrova.worker.file;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FileEndpointOperationsTest {
    @Test
    void retirementJoinsEveryEnteredOperationWithoutSerializingThem() throws Exception {
        var operations = new FileEndpointOperations();
        var entered = new CountDownLatch(2);
        var firstExit = new CountDownLatch(1);
        var secondExit = new CountDownLatch(1);
        var closing = new CountDownLatch(1);
        var completed = new AtomicInteger();
        var retired = new AtomicInteger();
        var executor = Executors.newFixedThreadPool(3);
        try {
            var first = executor.submit(() -> transfer(operations, entered, firstExit, completed));
            var second = executor.submit(() -> transfer(operations, entered, secondExit, completed));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var close = executor.submit(() -> {
                closing.countDown();
                operations.closeAfterDrain(() -> {
                    assertThat(completed).hasValue(2);
                    retired.incrementAndGet();
                });
            });
            assertThat(closing.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> close.get(150, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
            firstExit.countDown();
            first.get(5, TimeUnit.SECONDS);
            assertThatThrownBy(() -> close.get(150, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
            secondExit.countDown();
            second.get(5, TimeUnit.SECONDS);
            close.get(5, TimeUnit.SECONDS);
            assertThat(retired).hasValue(1);
            assertThatThrownBy(() -> operations.call(() -> null)).hasMessageContaining("closing");
            operations.closeAfterDrain(retired::incrementAndGet);
            assertThat(retired).hasValue(1);
        } finally {
            firstExit.countDown();
            secondExit.countDown();
            executor.shutdown();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void synchronousFileOperationsReturnValuesAndReleaseAfterCheckedFailure() throws IOException {
        var operations = new FileEndpointOperations();
        var completed = new AtomicInteger();
        var retired = new AtomicInteger();
        assertThat(operations.call(() -> "ready")).isEqualTo("ready");
        operations.run(completed::incrementAndGet);
        var failure = new IOException("file write failed");
        assertThatThrownBy(() -> operations.call(() -> { throw failure; })).isSameAs(failure);
        assertThat(operations.call(completed::incrementAndGet)).isEqualTo(2);
        operations.closeAfterDrain(retired::incrementAndGet);
        operations.closeAfterDrain(retired::incrementAndGet);
        assertThat(retired).hasValue(1);
        assertThatThrownBy(() -> operations.call(completed::incrementAndGet)).hasMessageContaining("closing");
        assertThat(completed).hasValue(2);
    }

    @Test
    void retirementCanBeRetriedAfterCleanupFailure() {
        var operations = new FileEndpointOperations();
        var retired = new AtomicInteger();
        var failure = new IllegalStateException("provider cleanup failed");
        assertThatThrownBy(() -> operations.closeAfterDrain(() -> { throw failure; })).isSameAs(failure);
        operations.closeAfterDrain(retired::incrementAndGet);
        operations.closeAfterDrain(retired::incrementAndGet);
        assertThat(retired).hasValue(1);
    }

    private static void transfer(FileEndpointOperations operations, CountDownLatch entered,
            CountDownLatch exit, AtomicInteger completed) {
        try {
            operations.call(() -> {
                entered.countDown();
                assertThat(exit.await(5, TimeUnit.SECONDS)).isTrue();
                completed.incrementAndGet();
                return null;
            });
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }
}
