package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;

import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonCompactionCheckpointTest {
    @Test
    void bufferedRowsStillCheckCancellationAndCannotOutliveTheirOriginalPageGrant() {
        var cancelled = new AtomicBoolean();
        var calls = new AtomicInteger();
        var owner = new PaimonCompactionCheckpoint(() -> {
            if (cancelled.get()) throw new CancellationException();
        }, calls::incrementAndGet);
        var progress = PaimonCompactionCheckpoint.progress(owner);
        owner.run();
        for (int i = 1; i < PaimonRetainedFileRead.MAX_BATCH; i++) progress.run();
        assertThat(calls.get()).isOne();
        progress.run();
        assertThat(calls.get()).isEqualTo(2);
        owner.run();
        assertThat(calls.get()).isEqualTo(3);
        cancelled.set(true);
        assertThatThrownBy(progress::run).isInstanceOf(CancellationException.class);
        assertThatThrownBy(owner::run).isInstanceOf(CancellationException.class);
    }

    @Test
    void parallelReadersDoNotResetEachOthersProgress() {
        var calls = new AtomicInteger();
        var owner = new PaimonCompactionCheckpoint(() -> {}, calls::incrementAndGet);
        var first = PaimonCompactionCheckpoint.progress(PaimonCompactionCheckpoint.forStream(owner));
        var second = PaimonCompactionCheckpoint.forStream(owner);
        for (int i = 1; i < PaimonRetainedFileRead.MAX_BATCH; i++) first.run();
        second.run();
        assertThat(calls.get()).isOne();
        first.run();
        assertThat(calls.get()).isEqualTo(2);
    }

    @Test
    void aNonRetainedCallbackIsNeverBatched() {
        Runnable original = () -> { throw new IllegalStateException("original"); };
        assertThat(PaimonCompactionCheckpoint.progress(original)).isSameAs(original);
        assertThat(PaimonCompactionCheckpoint.forStream(original)).isSameAs(original);
    }
}
