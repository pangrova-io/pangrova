package org.pangrova.testing.integration.control.file;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ExactManagedFileReader;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;

import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.security.DigestOutputStream;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the existing joined Stage selected authority without granting any new reader permission. */
final class StageExactManagedReaderProbe {
    private StageExactManagedReaderProbe() {}

    static Observation verify(ExactManagedFileReference reference, ManagedFileCapabilityKeyring keys,
            Supplier<ManagedFileRevision> authority, ObjectLocation destination, ObjectStoreAccessor accessor,
            StageExactOssFixture http) throws Exception {
        BlobObjectId content = reference.object();
        var readBytes = new AtomicLong();
        var reauthorizations = new AtomicInteger();
        long readerDeadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        Runnable checkpoint = () -> {
            if (System.nanoTime() >= readerDeadline) throw new IllegalStateException("Private reader deadline");
        };
        Supplier<ManagedFileRevision> current = () -> {
            reauthorizations.incrementAndGet();
            return authority.get();
        };
        LongConsumer reserve = size -> {
            if (readBytes.addAndGet(size) > content.size()) throw new IllegalStateException("Private read budget");
        };
        Supplier<ExactManagedFileReader> reopen = () ->
                ExactManagedFileReader.open(reference, keys, current, destination, accessor, reserve, checkpoint);
        int before = http.managedReads();
        var reader = reopen.get();
        assertThat(reader.sizeBytes()).isEqualTo(content.size());
        assertThat(http.managedReads()).isEqualTo(before + 1);
        verifyRanges(reader, content, readBytes, reauthorizations, http, before);
        if (content.size() > 0) {
            var cancelled = new AtomicBoolean();
            var charged = new AtomicLong();
            var cancelledReader = ExactManagedFileReader.open(reference, keys, current, destination, accessor,
                    charged::addAndGet, () -> {
                        checkpoint.run();
                        if (cancelled.get()) throw new IllegalStateException("Private consumer cancelled");
                    });
            verifyCancelledTransfer(cancelledReader, cancelled, charged, http);
            verifyAuthorityLostDuringBudgetAdmission(reference, keys, current, destination, accessor,
                    checkpoint, http);
        }
        return new Observation(reader, reopen, readBytes, reauthorizations.get(), http, http.requestCount());
    }

    private static void verifyRanges(ExactManagedFileReader reader, BlobObjectId content, AtomicLong readBytes,
            AtomicInteger reauthorizations, StageExactOssFixture http, int before) throws Exception {
        var digest = Sha256Digests.sha256();
        int start = 0;
        int ranges = 0;
        if (content.size() > 0) {
            ByteBuffer first = ByteBuffer.allocate(1);
            reader.readAt(0, 1, first);
            digest.update(first.flip());
            start = 1;
            ranges++;
        }
        int window = 1024 * 1024;
        long remaining = content.size() - start;
        var sink = new DigestOutputStream(OutputStream.nullOutputStream(), digest);
        assertThat(reader.copyRangeTo(start, remaining, window, sink)).isEqualTo(remaining);
        if (remaining > 0) ranges += Math.toIntExact(1 + (remaining - 1) / window);
        assertThat(java.util.HexFormat.of().formatHex(digest.digest())).isEqualTo(content.checksum());
        assertThat(readBytes).hasValue(content.size());
        assertThat(reauthorizations).hasValue(2 + 3 * ranges + 1); // final sink authority
        assertThat(http.managedReads()).isEqualTo(before + 1 + ranges);
    }

    private static void verifyAuthorityLostDuringBudgetAdmission(ExactManagedFileReference reference,
            ManagedFileCapabilityKeyring keys, Supplier<ManagedFileRevision> current, ObjectLocation destination,
            ObjectStoreAccessor accessor, Runnable checkpoint, StageExactOssFixture http) {
        var active = new AtomicBoolean(true);
        var reserved = new AtomicLong();
        var reader = ExactManagedFileReader.open(reference, keys, () -> {
            if (!active.get()) throw new IllegalStateException("Original read owner retired");
            return current.get();
        }, destination, accessor, bytes -> {
            reserved.addAndGet(bytes);
            active.set(false);
        }, checkpoint);
        int before = http.managedReads();
        var output = ByteBuffer.allocate(1);
        assertThatThrownBy(() -> reader.readAt(0, 1, output))
                .isInstanceOf(IllegalStateException.class).hasMessage("Original read owner retired");
        assertThat(reserved).hasValue(1);
        assertThat(output.position()).isZero();
        assertThat(http.managedReads()).isEqualTo(before);
    }

    private static void verifyCancelledTransfer(ExactManagedFileReader reader, AtomicBoolean cancelled,
            AtomicLong charged, StageExactOssFixture http) {
        int before = http.managedReads();
        var delivered = new AtomicLong();
        var sink = new OutputStream() {
            @Override public void write(int value) { throw new AssertionError("Expected bounded window"); }
            @Override public void write(byte[] bytes, int offset, int length) {
                delivered.addAndGet(length);
                cancelled.set(true);
            }
            @Override public void close() { throw new AssertionError("Borrowed sink must not close"); }
            @Override public void flush() { throw new AssertionError("Borrowed sink must not flush"); }
        };
        assertThatThrownBy(() -> reader.copyRangeTo(0, Math.min(reader.sizeBytes(), 2), 1, sink))
                .isInstanceOf(IllegalStateException.class).hasMessage("Private consumer cancelled");
        assertThat(delivered).hasValue(1);
        assertThat(charged).hasValue(1);
        assertThat(http.managedReads()).isEqualTo(before + 1);
    }

    static final class Observation {
        private final ExactManagedFileReader reader;
        private final Supplier<ExactManagedFileReader> reopen;
        private final AtomicLong readBytes;
        private final int reauthorizations;
        private final StageExactOssFixture http;
        private final int requests;

        private Observation(ExactManagedFileReader reader, Supplier<ExactManagedFileReader> reopen,
                AtomicLong readBytes, int reauthorizations, StageExactOssFixture http, int requests) {
            this.reader = reader;
            this.reopen = reopen;
            this.readBytes = readBytes;
            this.reauthorizations = reauthorizations;
            this.http = http;
            this.requests = requests;
        }

        int reauthorizations() { return reauthorizations; }

        void verifyOwnerLost() {
            assertThatThrownBy(reopen::get).isInstanceOf(ExecutionOwnerLostException.class);
            if (reader.sizeBytes() > 0) {
                var untouched = ByteBuffer.allocate(1);
                assertThatThrownBy(() -> reader.readAt(0, 1, untouched))
                        .isInstanceOf(ExecutionOwnerLostException.class);
                assertThat(untouched.position()).isZero();
            }
            assertThatThrownBy(() -> reader.copyRangeTo(0, 0, 1, OutputStream.nullOutputStream()))
                    .isInstanceOf(ExecutionOwnerLostException.class);
            assertThat(http.requestCount()).isEqualTo(requests);
            assertThat(readBytes).hasValue(reader.sizeBytes());
        }
    }
}
