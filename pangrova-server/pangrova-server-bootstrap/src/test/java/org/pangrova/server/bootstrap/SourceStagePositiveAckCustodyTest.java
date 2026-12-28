package org.pangrova.server.bootstrap;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import com.google.protobuf.UnsafeByteOperations;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.metastore.client.TransferTarget;
import org.pangrova.protocol.meta.v1.RaftLogId;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class SourceStagePositiveAckCustodyTest {

    @TempDir Path directory;
    private static final Instant ACK_DEADLINE = Instant.ofEpochSecond(100, 1000);

    @Test
    void persistedTargetRequiresAnExactPhysicalObjectAndCanonicalDigests() {
        String scope = "12".repeat(32);
        String content = "13".repeat(32);
        assertThatThrownBy(() -> new TransferTarget(StorageType.S3, scope, "frames/../other", 31, content))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TransferTarget(StorageType.S3, scope, "frames/item", 0, content))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TransferTarget(StorageType.S3, "ab".repeat(31), "frames/item", 31, content))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TransferTarget(StorageType.S3, scope, "frames/item", 31, "AB".repeat(32)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void startAndBothAttemptOperationsDetachCallerBuffers() {
        var original = start(7);
        byte[] started = original.operation().toByteArray();
        byte[] current = new byte[32];
        byte[] previous = new byte[32];
        previous[0] = 1;
        var expectedCurrent = ByteString.copyFrom(current);
        var expectedPrevious = ByteString.copyFrom(previous);
        var start = new SourceStagePositiveAckCustody.Start(cut(7), UnsafeByteOperations.unsafeWrap(started),
                original.digest(), original.slotSha256());
        var attempt = new SourceStagePositiveAckCustody.Attempt(UnsafeByteOperations.unsafeWrap(current),
                ACK_DEADLINE, cut(9), 2, Optional.of(UnsafeByteOperations.unsafeWrap(previous)));

        started[0] ^= 1;
        current[0] ^= 1;
        previous[0] ^= 1;

        assertThat(start).isEqualTo(original);
        assertThat(attempt.operation()).isEqualTo(expectedCurrent);
        assertThat(attempt.previousOperation()).contains(expectedPrevious);
    }

    @Test
    void raftCutsRejectFieldsMissingFromDurableIdentity() {
        var extra = UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.copyFromUtf8("extra")).build();
        var ambiguous = cut(8).toBuilder().setUnknownFields(
                UnknownFieldSet.newBuilder().addField(200, extra).build()).build();
        var start = start(7);
        assertThatThrownBy(() -> original(1, ambiguous)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SourceStagePositiveAckCustody.Start(ambiguous, start.operation(),
                start.digest(), start.slotSha256())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SourceStagePositiveAckCustody.Attempt(ByteString.copyFrom(new byte[32]),
                ACK_DEADLINE, ambiguous, 1, Optional.empty())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void unexpectedCustodyEntryPreventsReservation() throws Exception {
        var owner = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(owner);
            Files.createFile(directory.resolve("original-stage-positive-ack").resolve("foreign.ack"));
            assertThatThrownBy(() -> journal.reserve(original(1))).isInstanceOf(IOException.class)
                    .hasMessageContaining("Unrecognized");
        } finally {
            owner.closeAfterDrain(() -> {});
        }
    }

    @Test
    void exactPositiveVersionAndImmutableAttemptSurviveActualSameLocalProcessRestart() throws Exception {
        var owner = ProcessIncarnationStore.open(directory);
        var key = original(1);
        var start = start(7);
        var version = version(key);
        SourceStagePositiveAckCustody.Captured saved;
        try {
            var journal = new SourceStagePositiveAckCustody(owner);
            try (var reservation = journal.reserve(key)) {
                saved = journal.capture(reservation, key, start, version, cut(8), ACK_DEADLINE);
            }
            assertThat(journal.known(key, start)).contains(saved);
            assertThatThrownBy(() -> journal.reserve(key)).isInstanceOf(IOException.class);
        } finally {
            owner.closeAfterDrain(() -> {});
        }
        var reopened = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(reopened);
            assertThat(journal.known(key, start)).contains(saved);
            assertThatThrownBy(() -> journal.known(key, start(9))).isInstanceOf(IOException.class);
            assertThatThrownBy(() -> journal.releaseCommitted(key, cut(7), start.operation(), "ff".repeat(32), version))
                    .isInstanceOf(IOException.class);
            assertThatThrownBy(() -> journal.releaseCommitted(key, cut(7), start.operation(), null, version))
                    .isInstanceOf(IOException.class);
            assertThatThrownBy(() -> journal.releaseCommitted(key, cut(7), start.operation(), start.digest(),
                    TransferObject.recorded(key.target(), "other")))
                    .isInstanceOf(IOException.class);
            assertThat(journal.known(key, start)).contains(saved);
            journal.releaseCommitted(key, cut(7), start.operation(), start.digest(), version);
            assertThat(journal.known(key, start)).isEmpty();
        } finally {
            reopened.closeAfterDrain(() -> {});
        }
    }

    @Test
    void exactMissingSuccessorAttemptIsBoundToOldAttemptAndSelectedFullCut() throws Exception {
        var owner = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(owner);
            var key = original(1);
            var start = start(7);
            var version = version(key);
            SourceStagePositiveAckCustody.Captured first;
            try (var reservation = journal.reserve(key)) {
                first = journal.capture(reservation, key, start, version, cut(8), ACK_DEADLINE);
            }
            assertThatThrownBy(() -> journal.advance(key, start, first, cut(9), ACK_DEADLINE.minusNanos(1),
                    ACK_DEADLINE.plusSeconds(5))).isInstanceOf(IOException.class);
            assertThatThrownBy(() -> journal.advance(key, start, first, cut(6), ACK_DEADLINE.plusSeconds(1),
                    ACK_DEADLINE.plusSeconds(5))).isInstanceOf(IOException.class);
            var next = journal.advance(key, start, first, cut(9), ACK_DEADLINE.plusSeconds(1),
                    ACK_DEADLINE.plusSeconds(5));
            assertThat(next.ref()).isEqualTo(first.ref());
            assertThat(next.attempt().operation()).isNotEqualTo(first.attempt().operation());
            assertThat(next.attempt().previousOperation()).contains(first.attempt().operation());
            assertThat(next.attempt().ordinal()).isEqualTo(2);
            assertThat(journal.known(key, start)).contains(next);
            assertThatThrownBy(() -> journal.advance(key, start, first, cut(10), ACK_DEADLINE.plusSeconds(6),
                    ACK_DEADLINE.plusSeconds(10))).isInstanceOf(IOException.class);
        } finally {
            owner.closeAfterDrain(() -> {});
        }
    }

    @Test
    void interruptedReplacementAtCapacityReopensOnlyTheCommittedAttempt() throws Exception {
        var key = original(1);
        var first = captureInterruptedReplacement(256);
        var reopened = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(reopened);
            assertThat(journal.known(key, start(7))).contains(first);
            assertThat(journal.known(original(256), start(7))).isPresent();
            assertThatThrownBy(() -> journal.reserve(original(257))).isInstanceOf(IOException.class);
            var next = journal.advance(key, start(7), first, cut(10), ACK_DEADLINE.plusSeconds(2),
                    ACK_DEADLINE.plusSeconds(8));
            assertThat(next.attempt().previousOperation()).contains(first.attempt().operation());
            assertThat(next.attempt().ordinal()).isEqualTo(2);
            assertThat(journal.known(key, start(7))).contains(next);
            journal.releaseCommitted(key, cut(7), start(7).operation(), start(7).digest(), version(key));
            try (var reservation = journal.reserve(original(257))) {
                assertThat(reservation).isNotNull();
            }
        } finally {
            reopened.closeAfterDrain(() -> {});
        }
    }

    @Test
    void isolatedPendingNeverGrantsCustodyOrReleasesItsCapacity() throws Exception {
        var key = original(1);
        var owner = ProcessIncarnationStore.open(directory);
        Path pending;
        try {
            var journal = new SourceStagePositiveAckCustody(owner);
            capture(journal, key);
            Path positive = soleRecord("*.ack");
            pending = Files.move(positive, pendingOf(positive));
        } finally {
            owner.closeAfterDrain(() -> {});
        }
        var bytes = Files.readAllBytes(pending);
        var reopened = ProcessIncarnationStore.open(directory);
        var reservations = new ArrayList<SourceStagePositiveAckCustody.Reservation>();
        try {
            var journal = new SourceStagePositiveAckCustody(reopened);
            assertThat(journal.known(key, start(7))).isEmpty();
            journal.releaseCommitted(key, cut(7), start(7).operation(), start(7).digest(), version(key));
            assertThatThrownBy(() -> journal.reserve(key)).isInstanceOf(IOException.class);
            for (int i = 2; i <= 256; i++) reservations.add(journal.reserve(original(i)));
            assertThatThrownBy(() -> journal.reserve(original(257))).isInstanceOf(IOException.class);
            assertThat(Files.readAllBytes(pending)).isEqualTo(bytes);
        } finally {
            reservations.forEach(SourceStagePositiveAckCustody.Reservation::close);
            reopened.closeAfterDrain(() -> {});
        }
    }

    @Test
    void damagedOriginalCannotBeReplacedByWellFormedPending() throws Exception {
        captureInterruptedReplacement(1);
        Path positive = soleRecord("*.ack");
        Path pending = pendingOf(positive);
        byte[] bytes = Files.readAllBytes(pending);
        Files.write(positive, new byte[] {1});
        var reopened = ProcessIncarnationStore.open(directory);
        try {
            assertThatThrownBy(() -> new SourceStagePositiveAckCustody(reopened)).isInstanceOf(IOException.class);
            assertThat(Files.readAllBytes(positive)).isEqualTo(new byte[] {1});
            assertThat(Files.readAllBytes(pending)).isEqualTo(bytes);
        } finally {
            reopened.closeAfterDrain(() -> {});
        }
    }

    @Test
    void verifiedReleaseRetiresTheInterruptedReplacementWithTheCommittedOriginal() throws Exception {
        var first = captureInterruptedReplacement(1);
        var key = original(1);
        var positive = soleRecord("*.ack");
        var pending = pendingOf(positive);
        var reopened = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(reopened);
            assertThat(journal.known(key, start(7))).contains(first);
            assertThatThrownBy(() -> journal.releaseCommitted(key, cut(7), start(7).operation(),
                    "ff".repeat(32), version(key))).isInstanceOf(IOException.class);
            assertThat(positive).exists();
            assertThat(pending).exists();
            journal.releaseCommitted(key, cut(7), start(7).operation(), start(7).digest(), version(key));
            assertThat(positive).doesNotExist();
            assertThat(pending).doesNotExist();
        } finally {
            reopened.closeAfterDrain(() -> {});
        }
    }

    @Test
    void wrongPredecessorAndTornPendingNeverOverwriteOrHideAnOriginal() throws Exception {
        var first = captureInterruptedReplacement(1);
        var key = original(1);
        var positive = soleRecord("*.ack");
        var pending = pendingOf(positive);
        var originalBytes = Files.readAllBytes(positive);
        for (byte[] wrong : new byte[][] {originalBytes, new byte[] {1, 2, 3}}) {
            Files.write(pending, wrong);
            var reopened = ProcessIncarnationStore.open(directory);
            try {
                var journal = new SourceStagePositiveAckCustody(reopened);
                assertThat(journal.known(key, start(7))).contains(first);
                assertThatThrownBy(() -> journal.advance(key, start(7), first, cut(10), ACK_DEADLINE.plusSeconds(2),
                        ACK_DEADLINE.plusSeconds(8))).isInstanceOf(IOException.class);
                assertThatThrownBy(() -> journal.releaseCommitted(key, cut(7), start(7).operation(),
                        start(7).digest(), version(key))).isInstanceOf(IOException.class);
                assertThat(Files.readAllBytes(positive)).isEqualTo(originalBytes);
                assertThat(Files.readAllBytes(pending)).isEqualTo(wrong);
                try (var reservation = journal.reserve(original(2))) {
                    assertThat(reservation).isNotNull();
                }
            } finally {
                reopened.closeAfterDrain(() -> {});
            }
        }
    }

    @Test
    void sameAttemptFromAnotherProcessCannotRetireTheInterruptedOriginal() throws Exception {
        var key = original(1);
        var first = captureInterruptedReplacement(1);
        var positive = soleRecord("*.ack");
        var pending = pendingOf(positive);
        var originalBytes = Files.readAllBytes(positive);
        var other = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(other);
            journal.releaseCommitted(key, cut(7), start(7).operation(), start(7).digest(), version(key));
            var identical = capture(journal, key);
            assertThat(identical).isEqualTo(first);
            journal.advance(key, start(7), identical, cut(9), ACK_DEADLINE.plusSeconds(1),
                    ACK_DEADLINE.plusSeconds(5));
            Files.move(positive, pending);
            Files.write(positive, originalBytes, java.nio.file.StandardOpenOption.CREATE_NEW);
            Files.setPosixFilePermissions(positive, Files.getPosixFilePermissions(pending));
        } finally {
            other.closeAfterDrain(() -> {});
        }
        var pendingBytes = Files.readAllBytes(pending);
        var reopened = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(reopened);
            assertThat(journal.known(key, start(7))).contains(first);
            assertThatThrownBy(() -> journal.advance(key, start(7), first, cut(10), ACK_DEADLINE.plusSeconds(2),
                    ACK_DEADLINE.plusSeconds(8))).isInstanceOf(IOException.class);
            assertThat(Files.readAllBytes(positive)).isEqualTo(originalBytes);
            assertThat(Files.readAllBytes(pending)).isEqualTo(pendingBytes);
        } finally {
            reopened.closeAfterDrain(() -> {});
        }
    }

    @Test
    void linkedPendingAndAReplacedDirectoryPreventRelease() throws Exception {
        captureInterruptedReplacement(1);
        var positive = soleRecord("*.ack");
        var pending = pendingOf(positive);
        var key = original(1);
        var reopened = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(reopened);
            var linked = Files.createLink(directory.resolve("linked"), pending);
            assertThatThrownBy(() -> journal.releaseCommitted(key, cut(7), start(7).operation(),
                    start(7).digest(), version(key))).isInstanceOf(IOException.class);
            assertThat(pending).exists();
            assertThat(positive).exists();
            Files.delete(linked);
            var custody = java.util.Objects.requireNonNull(positive.getParent());
            var saved = Files.move(custody, directory.resolve("original-directory"));
            Files.createDirectory(custody);
            Files.setPosixFilePermissions(custody, Files.getPosixFilePermissions(saved));
            Files.copy(saved.resolve(java.util.Objects.requireNonNull(positive.getFileName())), positive,
                    StandardCopyOption.COPY_ATTRIBUTES);
            assertThatThrownBy(() -> journal.releaseCommitted(key, cut(7), start(7).operation(),
                    start(7).digest(), version(key))).isInstanceOf(IOException.class);
            assertThat(positive).exists();
        } finally {
            reopened.closeAfterDrain(() -> {});
        }
    }

    @Test
    void duplicateCaptureDoesNotLeaveAFalseReplacement() throws Exception {
        var owner = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(owner);
            var key = original(1);
            try (var reservation = journal.reserve(key)) {
                var first = journal.capture(reservation, key, start(7), version(key), cut(8), ACK_DEADLINE);
                assertThatThrownBy(() -> journal.capture(reservation, key, start(7), version(key), cut(8),
                        ACK_DEADLINE)).isInstanceOf(IOException.class);
                assertThat(journal.known(key, start(7))).contains(first);
                assertThat(pendingOf(soleRecord("*.ack"))).doesNotExist();
            }
        } finally {
            owner.closeAfterDrain(() -> {});
        }
    }

    private SourceStagePositiveAckCustody.Captured captureInterruptedReplacement(int count) throws Exception {
        var key = original(1);
        var owner = ProcessIncarnationStore.open(directory);
        try {
            var journal = new SourceStagePositiveAckCustody(owner);
            var first = capture(journal, key);
            Path positive = soleRecord("*.ack");
            byte[] originalBytes = Files.readAllBytes(positive);
            for (int i = 2; i <= count; i++) capture(journal, original(i));
            journal.advance(key, start(7), first, cut(9), ACK_DEADLINE.plusSeconds(1), ACK_DEADLINE.plusSeconds(5));
            // Restore the actual two records visible after force(true), just before atomic replacement.
            Files.copy(positive, pendingOf(positive), StandardCopyOption.COPY_ATTRIBUTES);
            Files.write(positive, originalBytes);
            return first;
        } finally {
            owner.closeAfterDrain(() -> {});
        }
    }

    private static SourceStagePositiveAckCustody.Captured capture(SourceStagePositiveAckCustody journal,
            SourceStagePositiveAckCustody.Key key) throws IOException {
        try (var reservation = journal.reserve(key)) {
            return journal.capture(reservation, key, start(7), version(key), cut(8), ACK_DEADLINE);
        }
    }

    private Path soleRecord(String glob) throws IOException {
        try (var files = Files.newDirectoryStream(directory.resolve("original-stage-positive-ack"), glob)) {
            return files.iterator().next();
        }
    }

    private static Path pendingOf(Path positive) {
        var name = java.util.Objects.requireNonNull(positive.getFileName());
        return positive.resolveSibling(name.toString().replace(".ack", ".pending"));
    }

    @Test
    void capacityBeforePhysicalStartAndUnknownAbsenceNeverManufactureVersion() throws Exception {
        var owner = ProcessIncarnationStore.open(directory);
        var reservations = new ArrayList<SourceStagePositiveAckCustody.Reservation>();
        try {
            var journal = new SourceStagePositiveAckCustody(owner);
            for (int i = 1; i <= 256; i++) reservations.add(journal.reserve(original(i)));
            assertThatThrownBy(() -> journal.reserve(original(257))).isInstanceOf(IOException.class);
            assertThat(journal.known(original(1), start(7))).isEmpty();
        } finally {
            reservations.forEach(SourceStagePositiveAckCustody.Reservation::close);
            owner.closeAfterDrain(() -> {});
        }
    }

    @Test
    void corruptedOrForeignPhysicalRecordNeverBecomesAcknowledged() throws Exception {
        Path from = directory.resolve("from");
        var owner = ProcessIncarnationStore.open(from);
        var key = original(1);
        Path positive;
        try {
            var journal = new SourceStagePositiveAckCustody(owner);
            try (var reservation = journal.reserve(key)) {
                journal.capture(reservation, key, start(7), version(key), cut(8), ACK_DEADLINE);
            }
            try (var files = Files.newDirectoryStream(from.resolve("original-stage-positive-ack"), "*.ack")) {
                positive = files.iterator().next();
            }
        } finally {
            owner.closeAfterDrain(() -> {});
        }
        Path other = directory.resolve("other");
        var foreign = ProcessIncarnationStore.open(other);
        try {
            Path destination = foreign.claimOriginalStagePositiveAckDirectory().resolve(positive.getFileName());
            Files.copy(positive, destination, StandardCopyOption.COPY_ATTRIBUTES);
        } finally {
            foreign.closeAfterDrain(() -> {});
        }
        var foreignRestart = ProcessIncarnationStore.open(other);
        try {
            assertThatThrownBy(() -> new SourceStagePositiveAckCustody(foreignRestart)).isInstanceOf(IOException.class);
        } finally {
            foreignRestart.closeAfterDrain(() -> {});
        }
        byte[] broken = Files.readAllBytes(positive);
        broken[broken.length - 1] ^= 1;
        Files.write(positive, broken);
        var corrupted = ProcessIncarnationStore.open(from);
        try {
            assertThatThrownBy(() -> new SourceStagePositiveAckCustody(corrupted)).isInstanceOf(IOException.class);
        } finally {
            corrupted.closeAfterDrain(() -> {});
        }
    }

    private static SourceStagePositiveAckCustody.Key original(int id) {
        return original(id, cut(6));
    }

    private static SourceStagePositiveAckCustody.Key original(int id, RaftLogId reserved) {

        String fp = "%064x".formatted(id);
        var target = new TransferTarget(StorageType.S3, "12".repeat(32),
                "frames/" + fp + "/response/1/" + "13".repeat(32) + ".pb", 31, "13".repeat(32));
        return new SourceStagePositiveAckCustody.Key("query", fp, "ab".repeat(16), "14".repeat(32),
                1, reserved, "15".repeat(32), 3, "http://worker:8080/v1/native-dataset/control", target);
    }

    private static SourceStagePositiveAckCustody.Start start(long index) {

        return new SourceStagePositiveAckCustody.Start(cut(index), ByteString.copyFromUtf8("original-start"),
                "16".repeat(32), "17".repeat(32));
    }

    private static TransferObject version(SourceStagePositiveAckCustody.Key key) {

        return TransferObject.recorded(key.target(), "version-one");
    }

    private static RaftLogId cut(long index) {

        return RaftLogId.newBuilder().setTerm(3).setNodeId(1).setIndex(index).build();
    }
}
