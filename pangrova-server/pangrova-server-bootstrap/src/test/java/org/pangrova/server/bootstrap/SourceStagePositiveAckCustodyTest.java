package org.pangrova.server.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.protocol.meta.v1.RaftLogId;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class SourceStagePositiveAckCustodyTest {

    @TempDir Path directory;
    private static final Instant ACK_DEADLINE = Instant.ofEpochSecond(100, 1000);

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
            assertThatThrownBy(() -> journal.releaseCommitted(key, cut(7), start.operation(), start.digest(),
                    new ObjectRef(key.target().target().acknowledged("other"), key.target().contentSha256())))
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

        String fp = "%064x".formatted(id);
        var target = new ObjectTarget(new ExactObjectRevision.Target(StorageType.S3, "12".repeat(32),
                "frames/" + fp + "/response/1/" + "13".repeat(32) + ".pb", 31), "13".repeat(32));
        return new SourceStagePositiveAckCustody.Key("query", fp, "ab".repeat(16), "14".repeat(32),
                1, cut(6), "15".repeat(32), 3, "http://worker:8080/v1/native-dataset/control", target);
    }

    private static SourceStagePositiveAckCustody.Start start(long index) {

        return new SourceStagePositiveAckCustody.Start(cut(index), ByteString.copyFromUtf8("original-start"),
                "16".repeat(32), "17".repeat(32));
    }

    private static ObjectRef version(SourceStagePositiveAckCustody.Key key) {

        return new ObjectRef(key.target().target().acknowledged("version-one"), key.target().contentSha256());
    }

    private static RaftLogId cut(long index) {

        return RaftLogId.newBuilder().setTerm(3).setNodeId(1).setIndex(index).build();
    }
}
