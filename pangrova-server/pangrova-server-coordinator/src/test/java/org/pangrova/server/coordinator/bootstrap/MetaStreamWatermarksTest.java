package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.StreamCommitProgress;
import org.pangrova.protocol.meta.v1.StreamPartitionProgress;
import org.pangrova.protocol.meta.v1.StreamWatermarkPolicy;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.CdcWatermarkState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.coordinator.CommittedWatermarkProjection;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaStreamWatermarksTest {
    private static final UUID POLICY = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
    private static final Instant FRONTIER = Instant.parse("2026-12-31T00:00:00Z");
    private static final String TABLE = "lake.sales.orders";

    @Test
    void consumesEachExactDueSnapshotOnceAndRestoresTheProjection() {
        var original = MetaCdcHistoryTest.definition(MetaCdcHistoryTest.receipts(2, 2));
        var due = watermarked(original, FRONTIER, false, 2);
        var snapshot = MetaStreamCheckpoints.snapshot(due).orElseThrow();
        assertThat(snapshot.state()).isEqualTo(CdcWatermarkState.ACTIVE);
        var state = state(due);
        var key = MetaStreamWatermarks.projectionKey(due, state, snapshot);
        var store = new CommittedWatermarkProjection();
        var watermarks = new MetaStreamWatermarks(store);

        assertThat(watermarks.consume(due, state, snapshot, () -> {})).contains(snapshot);
        assertThat(store.load(key)).contains(FRONTIER);
        assertThat(watermarks.consume(due, state, snapshot, () -> {})).isEmpty();

        // A later progress revision that does not advance the frontier is not scheduled again.
        var sameFrontier = watermarked(original, FRONTIER, false, 3);
        assertThat(MetaStreamCheckpoints.snapshot(sameFrontier).orElseThrow()).isEqualTo(snapshot);
        assertThat(watermarks.consume(sameFrontier, state, snapshot, () -> {})).isEmpty();

        var advanced = FRONTIER.plusSeconds(10);
        var next = watermarked(original, advanced, false, 4);
        var nextSnapshot = MetaStreamCheckpoints.snapshot(next).orElseThrow();
        assertThat(watermarks.consume(next, state, nextSnapshot, () -> {})).contains(nextSnapshot);
        assertThat(store.load(key)).contains(advanced);
        assertThat(watermarks.consume(next, state, nextSnapshot, () -> {})).isEmpty();

        // A restarted maintenance owner rebuilds the same projection from the committed snapshot once.
        var restarted = new MetaStreamWatermarks(new CommittedWatermarkProjection());
        assertThat(restarted.consume(next, state, nextSnapshot, () -> {})).contains(nextSnapshot);
        assertThat(restarted.consume(next, state, nextSnapshot, () -> {})).isEmpty();
    }

    @Test
    void equallyNamedTargetsDoNotShareAFrontierAcrossTenantsOrReplacementCheckpoints() {
        var original = MetaCdcHistoryTest.definition(MetaCdcHistoryTest.receipts(2, 2));
        var due = watermarked(original, FRONTIER, false, 2);
        var earlier = watermarked(original, FRONTIER.minusSeconds(60), false, 3);
        var snapshot = MetaStreamCheckpoints.snapshot(due).orElseThrow();
        var previous = MetaStreamCheckpoints.snapshot(earlier).orElseThrow();
        var store = new CommittedWatermarkProjection();
        var watermarks = new MetaStreamWatermarks(store);
        assertThat(watermarks.consume(due, state(due), snapshot, () -> {})).contains(snapshot);
        assertThat(watermarks.consume(earlier, state(earlier), previous, () -> {})).isEmpty();
        assertThat(watermarks.consume(earlier, state(earlier, "other"), previous, () -> {})).contains(previous);
        var replaced = new Definition(earlier.name(), UUID.randomUUID(), earlier.epoch(), false, earlier.table(),
                earlier.original(), earlier.digest(), earlier.created(), earlier.updated(), earlier.enrollment(),
                earlier.progress());
        assertThat(watermarks.consume(replaced, state(replaced), previous, () -> {})).contains(previous);
        assertThatThrownBy(() -> watermarks.consume(earlier, state(earlier), snapshot, () -> {}))
                .isInstanceOf(SecurityException.class);
        watermarks.reset();
        assertThat(watermarks.consume(due, state(due), snapshot, () -> {})).contains(snapshot);
    }

    @Test
    void blockedOrRevokedSnapshotNeverAdvancesTheWatermark() {
        var original = MetaCdcHistoryTest.definition(MetaCdcHistoryTest.receipts(2, 2));
        var blocked = watermarked(original, FRONTIER, true, 2);
        var store = new CommittedWatermarkProjection();
        var watermarks = new MetaStreamWatermarks(store);
        assertThat(watermarks.consume(blocked, state(blocked),
                MetaStreamCheckpoints.snapshot(blocked).orElseThrow(), () -> {})).isEmpty();
        var key = MetaStreamWatermarks.projectionKey(blocked, state(blocked),
                MetaStreamCheckpoints.snapshot(blocked).orElseThrow());
        assertThat(store.load(key)).isEmpty();

        var due = watermarked(original, FRONTIER, false, 2);
        assertThatThrownBy(() -> watermarks.consume(due, state(due),
                MetaStreamCheckpoints.snapshot(due).orElseThrow(), () -> {
                    throw new AccessDeniedException("revoked");
                })).isInstanceOf(AccessDeniedException.class);
        assertThat(store.load(key)).isEmpty();
        assertThat(watermarks.consume(due, state(due),
                MetaStreamCheckpoints.snapshot(due).orElseThrow(), () -> {})).isPresent();
    }

    @Test
    void mismatchedIncarnationOrRevisionCannotConsumeASnapshot() {
        var original = MetaCdcHistoryTest.definition(MetaCdcHistoryTest.receipts(2, 2));
        var due = watermarked(original, FRONTIER, false, 2);
        var snapshot = MetaStreamCheckpoints.snapshot(due).orElseThrow();
        var replaced = new Definition(due.name(), UUID.randomUUID(), due.epoch(), false, due.table(),
                due.original(), due.digest(), due.created(), due.updated(), due.enrollment(), due.progress());
        var store = new CommittedWatermarkProjection();
        var watermarks = new MetaStreamWatermarks(store);
        assertThatThrownBy(() -> watermarks.consume(due, state(replaced), snapshot, () -> {}))
                .isInstanceOf(SecurityException.class);
        assertThat(store.load(MetaStreamWatermarks.projectionKey(due, state(due), snapshot))).isEmpty();
    }

    private static Definition watermarked(Definition original, Instant frontier, boolean blocked, long applied) {
        var policy = StreamWatermarkPolicy.newBuilder()
                .setPolicyId(ByteString.copyFrom(ByteBuffer.allocate(16)
                        .putLong(POLICY.getMostSignificantBits()).putLong(POLICY.getLeastSignificantBits()).array()))
                .setSeconds(5).build();
        var enrollment = original.enrollment().orElseThrow().toBuilder().setWatermark(policy).build();
        var previous = original.progress().orElseThrow();
        var point = previous.getPointsCount() > 0 ? previous.getPoints(0) : StreamPartitionProgress.getDefaultInstance();
        var progress = StreamCommitProgress.newBuilder(previous).setAppliedRevision(applied)
                .setBlocked(blocked).setFrontier(MetaWireCodec.encodeInstant(frontier))
                .clearPoints().addPoints(StreamPartitionProgress.newBuilder(point)
                        .setMaximum(MetaWireCodec.encodeInstant(frontier.plusSeconds(5))).build())
                .build();
        return new Definition(original.name(), original.checkpoint(), original.epoch(), original.suspended(),
                original.table(), original.original(), original.digest(), original.created(), original.updated(),
                Optional.of(enrollment), Optional.of(progress));
    }

    private static StreamState state(Definition definition) {
        return state(definition, "tenant");
    }

    private static StreamState state(Definition definition, String tenant) {
        return StreamState.builder().streamName(definition.name()).tenantId(tenant)
                .checkpointId("stream:" + definition.checkpoint()).lifecycleState(StreamLifecycleState.RUNNING)
                .targetTable(TABLE).sourceProvider("kafka").sourceFormat("debezium-json")
                .sourceProperties(Map.of()).streamProperties(Map.of()).creatorIdentity("alice")
                .epoch(definition.epoch()).createdAt(Instant.EPOCH).updatedAt(Instant.EPOCH).build();
    }
}
