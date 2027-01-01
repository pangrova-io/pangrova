package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetadataPage;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RunningStream;
import org.pangrova.protocol.meta.v1.RunningStreamPage;
import org.pangrova.protocol.meta.v1.StreamCommitProgress;
import org.pangrova.protocol.meta.v1.StreamDefinitionRecord;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;
import org.pangrova.protocol.meta.v1.StreamPartitionProgress;
import org.pangrova.protocol.meta.v1.StreamWatermarkPolicy;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Optional;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamCheckpointClientTest {
    private static final StreamInitialOffset FIRST = StreamInitialOffset.newBuilder()
            .setTopic("orders").setPartition(0).setOrigin(1).setBegin(0).setEnd(3).setNext(0).build();

    private static final StreamEnrollment VALUE = StreamEnrollment.newBuilder()
            .setProvider("kafka").setIncarnation("cluster/topic").addPartitions(FIRST).build();

    @Test
    void enrollmentIsExactOnlyAndRequiresUniqueOrderedPartitionsWithQualifiedPositions() {
        assertThat(StreamCheckpointClient.enrollment(true, VALUE)).contains(VALUE);
        assertThat(StreamCheckpointClient.enrollment(false, null)).isEmpty();
        assertThatThrownBy(() -> StreamCheckpointClient.enrollment(false, VALUE)).isInstanceOf(RuntimeException.class);
        invalid(VALUE.toBuilder().clearPartitions().build());
        invalid(VALUE.toBuilder().addPartitions(FIRST).build());
        invalid(VALUE.toBuilder().setPartitions(0, FIRST.toBuilder().setPartition(1)).addPartitions(FIRST).build());
        invalid(VALUE.toBuilder().setPartitions(0, FIRST.toBuilder().setNext(1)).build());
        invalid(VALUE.toBuilder().setPartitions(0, FIRST.toBuilder().setOrigin(2)).build());
    }

    @Test
    void watermarkRequiresAnExplicitIdentityAndCompleteZeroVector() {
        var policy = StreamWatermarkPolicy.newBuilder().setSeconds(3).setNanos(123)
                .setPolicyId(ByteString.copyFromUtf8("0123456789abcdef")).build();
        var qualified = VALUE.toBuilder().setWatermark(policy).build();
        assertThat(StreamCheckpointClient.enrollment(true, qualified)).contains(qualified);
        invalid(qualified.toBuilder().setPartitions(0, FIRST.toBuilder().setOrigin(3).setNext(2)).build());
        invalid(qualified.toBuilder().setWatermark(policy.toBuilder().setNanos(1_000_000_000)).build());
        invalid(qualified.toBuilder().setWatermark(policy.toBuilder().clearPolicyId()).build());
    }

    @Test
    void aSameNameReplacementCannotTakeOverCommittedStreamOffsets() {
        var id = new java.util.UUID(42, 27);
        var bytes = ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(42).putLong(27).array());
        var progress = Optional.of(StreamCommitProgress.newBuilder().setTableUuid(bytes).build());
        StreamCheckpointClient.requireTable(Optional.empty(), id);
        StreamCheckpointClient.requireTable(progress, id);
        for (var replacement : java.util.List.of(new java.util.UUID(42, 28), new java.util.UUID(43, 27))) {
            assertThatThrownBy(() -> StreamCheckpointClient.requireTable(progress, replacement))
                    .isInstanceOf(SecurityException.class);
        }
        assertThatThrownBy(() -> StreamCheckpointClient.requireTable(
                Optional.of(progress.orElseThrow().toBuilder().clearTableUuid().build()), id))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void exactProgressCannotBeAheadOfTheReadOrItsEnrolledPartitions() {
        var uuid = ByteString.copyFromUtf8("0123456789abcdef");
        var policy = StreamWatermarkPolicy.newBuilder().setPolicyId(uuid).setSeconds(3);
        var enrolled = VALUE.toBuilder().setWatermark(policy);
        var point = StreamPartitionProgress.newBuilder().setTopic("orders").setNext(2)
                .setMaximum(AnchorInstant.newBuilder().setEpochSecond(10).setNano(0));
        var progress = StreamCommitProgress.newBuilder().setTableUuid(uuid).setAppliedRevision(7)
                .setCommitFingerprint(uuid.concat(uuid)).addPoints(point)
                .setFrontier(AnchorInstant.newBuilder().setEpochSecond(7).setNano(0));
        var record = StreamDefinitionRecord.newBuilder().setEnrollment(enrolled).setProgress(progress).build();
        assertThat(StreamCheckpointClient.progress(record, 7)).contains(progress.build());
        assertThatThrownBy(() -> StreamCheckpointClient.progress(record, 6)).isInstanceOf(RuntimeException.class);
        invalidProgress(record.toBuilder().setProgress(progress.clone().clearTableUuid()));
        invalidProgress(record.toBuilder().setProgress(progress.clone().clearFrontier()));
        invalidProgress(record.toBuilder().setProgress(progress.clone().setFrontier(
                AnchorInstant.newBuilder().setEpochSecond(8))));
        invalidProgress(record.toBuilder().setProgress(progress.clone().setPoints(0, point.clone().clearMaximum())));
        invalidProgress(record.toBuilder().setProgress(progress.clone().setPoints(0, point.clone().setPartition(2))));
        invalidProgress(record.toBuilder().setEnrollment(enrolled.addPartitions(FIRST.toBuilder().setPartition(1))));
        invalidProgress(record.toBuilder().setEnrollment(VALUE));
    }

    @Test
    void frontierUsesTheSlowestCompletePartitionAndExactSubsecondLateness() {
        var uuid = ByteString.copyFromUtf8("0123456789abcdef");
        var policy = StreamWatermarkPolicy.newBuilder().setPolicyId(uuid).setSeconds(1).setNanos(400_000_000);
        var enrolled = VALUE.toBuilder().addPartitions(FIRST.toBuilder().setPartition(1)).setWatermark(policy);
        var first = StreamPartitionProgress.newBuilder().setTopic("orders").setNext(9)
                .setMaximum(AnchorInstant.newBuilder().setEpochSecond(15));
        var slow = first.clone().setPartition(1).setNext(4)
                .setMaximum(AnchorInstant.newBuilder().setEpochSecond(10).setNano(100_000_000));
        var progress = StreamCommitProgress.newBuilder().setTableUuid(uuid).setAppliedRevision(7)
                .setCommitFingerprint(uuid.concat(uuid)).addPoints(first).addPoints(slow)
                .setFrontier(AnchorInstant.newBuilder().setEpochSecond(8).setNano(700_000_000));
        var selected = StreamDefinitionRecord.newBuilder().setEnrollment(enrolled).setProgress(progress);
        assertThat(StreamCheckpointClient.progress(selected.build(), 7)).contains(progress.build());
        var wrong = progress.clone().setFrontier(AnchorInstant.newBuilder().setEpochSecond(9));
        invalidProgress(selected.clone().setProgress(wrong));
        var blocked = progress.clone().setBlocked(true).setFrontier(AnchorInstant.newBuilder().setEpochSecond(7));
        assertThat(StreamCheckpointClient.progress(selected.clone().setProgress(blocked).build(), 7))
                .contains(blocked.build());
        progress.setPoints(1, slow.clearMaximum()).clearFrontier();
        assertThat(StreamCheckpointClient.progress(selected.setProgress(progress).build(), 7)).contains(progress.build());
    }

    @Test
    void runningPagesKeepExactRowsContinuationAndExpiryAcrossFixedPages() {
        var expires = Instant.ofEpochSecond(1000);
        var first = RunningStreamPage.newBuilder().setAuthorizationRevision(7).setNext(checkpoint(8));
        IntStream.rangeClosed(1, 8).mapToObj(StreamCheckpointClientTest::running).forEach(first::addStreams);
        MetadataPage<StreamCheckpointClient.Current, ByteString> decoded =
                StreamCheckpointClient.decode(first.build(), Optional.empty(), expires);
        assertThat(decoded.rows()).extracting(StreamCheckpointClient.Current::cursor)
                .containsExactlyElementsOf(IntStream.rangeClosed(1, 8).mapToObj(StreamCheckpointClientTest::checkpoint).toList());
        assertThat(decoded.next()).contains(checkpoint(8));
        assertThat(decoded.expiresAt()).isEqualTo(expires);
        assertThatThrownBy(() -> decoded.rows().clear()).isInstanceOf(UnsupportedOperationException.class);

        var last = RunningStreamPage.newBuilder().setAuthorizationRevision(7)
                .addStreams(running(9)).addStreams(running(10)).build();
        var finalPage = StreamCheckpointClient.decode(last, decoded.next(), expires.plusSeconds(1));
        assertThat(finalPage.rows()).extracting(StreamCheckpointClient.Current::cursor)
                .containsExactly(checkpoint(9), checkpoint(10));
        assertThat(finalPage.next()).isEmpty();
        assertThat(finalPage.expiresAt()).isEqualTo(expires.plusSeconds(1));
    }

    @Test
    void filteredRunningPagesNeverInferContinuationFromVisibleRows() {
        var expires = Instant.ofEpochSecond(1000);
        var filtered = RunningStreamPage.newBuilder().setAuthorizationRevision(7).setNext(checkpoint(8));
        var empty = StreamCheckpointClient.decode(filtered.build(), Optional.empty(), expires);
        assertThat(empty.rows()).isEmpty();
        assertThat(empty.next()).contains(checkpoint(8));
        assertThat(empty.expiresAt()).isEqualTo(expires);

        var visible = filtered.addStreams(running(1)).addStreams(running(3)).build();
        var decoded = StreamCheckpointClient.decode(visible, Optional.empty(), expires);
        assertThat(decoded.rows()).extracting(StreamCheckpointClient.Current::cursor)
                .containsExactly(checkpoint(1), checkpoint(3));
        assertThat(decoded.next()).contains(checkpoint(8));
        assertThat(decoded.expiresAt()).isEqualTo(expires);
    }

    private static RunningStream running(int id) {
        return RunningStream.newBuilder().setTenant("tenant").setPrincipal("reader")
                .setName("stream-" + id).setCheckpoint(checkpoint(id)).setEpoch(1).build();
    }

    private static ByteString checkpoint(int id) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(1).putLong(id).array());
    }

    private static void invalidProgress(StreamDefinitionRecord.Builder value) {
        assertThatThrownBy(() -> StreamCheckpointClient.progress(value.build(), 7))
                .isInstanceOf(RuntimeException.class).hasMessageContaining("Invalid stream checkpoint");
    }

    private static void invalid(StreamEnrollment enrollment) {
        assertThatThrownBy(() -> StreamCheckpointClient.enrollment(true, enrollment))
                .isInstanceOf(RuntimeException.class).hasMessageContaining("Invalid stream checkpoint");
    }
}
