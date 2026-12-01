package org.pangrova.worker.write;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.worker.write.WriteBatchFixtures.descriptor;
import static org.pangrova.worker.write.WriteBatchFixtures.executor;

class NativeWriteReceiptOwnershipTest {

    @Test
    void originalFragmentTransfersOnlyOnceAfterActualCleanupAndSurvivesTransferFailure() {
        var sink = new WriteBatchFixtures.RowSink(page -> {});
        try (var writer = executor(sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            byte[] original = writer.commitWrite(handle).commitMetadata();
            writer.publishCommitMetadataForTask("other-task", new byte[] {7});
            assertThatThrownBy(() -> writer.releaseTask("write-task", fragment -> {
                assertThat(fragment).containsExactly(original);
                throw new IllegalStateException("receipt receiver unavailable");
            })).isInstanceOf(IllegalStateException.class).hasMessage("receipt receiver unavailable");
            var retained = new AtomicReference<byte[]>();
            writer.releaseTask("write-task", retained::set);
            assertThat(retained.get()).containsExactly(original);
            writer.releaseTask("write-task", fragment -> {
                throw new AssertionError("Joined resource release transferred the fragment twice");
            });
            assertThat(writer.drainCommitMetadataForTask("write-task")).isEmpty();
            assertThat(writer.drainCommitMetadataForTask("other-task")).containsExactly(7);
            assertThat(sink.events).containsExactly("finish", "close");
        }
    }

    @Test
    void rejectedCleanupCannotTakeAnInFlightFinishReceipt() throws Exception {
        var finishing = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var sink = new WriteBatchFixtures.RowSink(page -> {}) {
            @Override public byte[] finishWithMetadata() {
                finishing.countDown();
                try {
                    if (!resume.await(10, TimeUnit.SECONDS)) throw new AssertionError("finish timeout");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(failure);
                }
                return super.finishWithMetadata();
            }
        };
        var thread = Executors.newSingleThreadExecutor();
        try (var writer = executor(sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            var completion = thread.submit(() -> writer.commitWrite(handle));
            try {
                assertThat(finishing.await(10, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> writer.releaseTask("write-task"))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("in progress");
            } finally {
                resume.countDown();
            }
            var original = completion.get(10, TimeUnit.SECONDS).commitMetadata();
            var retained = new AtomicReference<byte[]>();
            writer.releaseTask("write-task", retained::set);
            assertThat(retained.get()).containsExactly(original);
            assertThat(writer.activeSessionCount()).isZero();
        } finally {
            resume.countDown();
            thread.shutdownNow();
            assertThat(thread.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void taskCleanupWithoutACommitConsumerDiscardsOnlyItsTransientFragment() {
        var sink = new WriteBatchFixtures.RowSink(page -> {});
        try (var writer = executor(sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            assertThat(writer.commitWrite(handle).commitMetadata()).isNotEmpty();
            writer.publishCommitMetadataForTask("other-task", new byte[] {7});
            writer.releaseTask("write-task");
            assertThat(writer.drainCommitMetadataForTask("write-task")).isEmpty();
            assertThat(writer.drainCommitMetadataForTask("other-task")).containsExactly(7);
        }
    }
}
