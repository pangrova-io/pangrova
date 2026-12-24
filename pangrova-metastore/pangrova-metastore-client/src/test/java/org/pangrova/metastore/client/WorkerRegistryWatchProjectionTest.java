package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerRegistration;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Cursor;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Cut;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Event;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Fence;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Lease;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Lifecycle;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.LogId;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Member;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Position;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Route;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.StaticIdentity;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.StaticRecord;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class WorkerRegistryWatchProjectionTest {
    private static final Instant NOW = Instant.ofEpochSecond(50);
    private static final Route ROUTE = new Route(ByteString.copyFromUtf8("cluster"), ByteString.copyFromUtf8("system"),
            ByteString.copyFromUtf8("system/worker-registry/v1"), 1, 1, 1);

    private static LogId log(long index) { return new LogId(1, 1, index); }
    private static Cut cut(long index) { return new Cut(ROUTE, 1, 1, log(index), NOW, NOW.plusSeconds(20)); }
    private static Fence fence(String name, long generation, long token, int incarnation) {
        return new Fence(new WorkerRegistrationIdentity(name, "00000000-0000-0000-0000-000000000001",
                "00000000-0000-0000-0000-00000000000" + incarnation), generation, token);
    }
    private static StaticRecord record(Fence fence, long revision, String value) {
        var identity = WorkerProcessIdentity.newBuilder().setWorkerId(fence.identity().workerId())
                .setAdmissionDomainId(fence.identity().admissionDomainId())
                .setIncarnationId(fence.identity().incarnationId()).build();
        var wireFence = WorkerProcessFence.newBuilder().setIdentity(identity).setGeneration(fence.generation())
                .setFencingToken(fence.token()).build();
        var registration = WorkerRegistration.newBuilder().setIdentity(identity).setHost("worker.example")
                .setHttpPort(8090).setTransportPort(8091).setResultPort(0).setCopyTlsPort(0).setProtocolVersion(2)
                .setCdcIngestSupported(false).setCapabilityInventory(ByteString.copyFromUtf8(value)).build();
        return new StaticRecord(wireFence, revision, AnchorInstant.newBuilder().setEpochSecond(1).setNano(0).build(),
                registration, Optional.empty());
    }
    private static Lease lease(StaticRecord record, long revision, Lifecycle lifecycle) {
        return new Lease(record.fence(), revision, record.revision(), record.digest(), lifecycle, NOW.plusSeconds(30));
    }
    private static Cursor cursor(long applied, long sequence, long eventIndex) {
        return new Cursor(ROUTE, 1, 1, log(applied),
                sequence == 0 ? Optional.empty() : Optional.of(new Position(sequence, log(eventIndex))),
                ByteString.copyFromUtf8("fixture-seal"));
    }
    private static Event event(long sequence, Lease lease, boolean staticChanged) {
        return new Event(new Position(sequence, log(lease.revision())), lease, staticChanged, false);
    }
    private static WorkerRegistryWatchProjection one(StaticRecord record) {
        var projection = new WorkerRegistryWatchProjection(8, 16384, Duration.ofSeconds(30));
        projection.beginList(cut(2), NOW);
        assertTrue(projection.listPage(cut(2), List.of(new Member(record, lease(record, 2, Lifecycle.READY), false)), false,
                Optional.of(cursor(2, 1, 2)), NOW));
        return projection;
    }

    @Test
    void exactTransportFenceEventDoesNotRetireOrRenewHistoricalLease() {
        var projection = new WorkerRegistryWatchProjection(8, 4L * 1024 * 1024,
                Duration.ofSeconds(30), () -> 0L);
        var staticRecord = record(fence("worker", 1, 1, 1), 1, "inventory");
        var originalLease = lease(staticRecord, 2, Lifecycle.READY);
        var original = new Member(staticRecord, originalLease, false);
        var initialCursor = cursor(2, 1, 2);
        projection.beginList(cut(2), NOW);
        assertTrue(projection.listPage(cut(2), List.of(original), false, Optional.of(initialCursor), NOW));
        var event = new Event(new Position(2, log(3)), originalLease, false, true);
        var fenced = cursor(3, 2, 3);
        assertTrue(projection.watchPage(initialCursor, cut(3), List.of(event), fenced, false, Map.of(), NOW));
        var selected = projection.selected(NOW).orElseThrow().members().get("worker");
        assertTrue(selected.transportFenced());
        assertEquals(originalLease, selected.lease());
        assertEquals(Lifecycle.READY, selected.lease().lifecycle());
        var renewed = lease(staticRecord, 4, Lifecycle.READY);
        assertFalse(projection.watchPage(fenced, cut(4), List.of(event(3, renewed, false)),
                cursor(4, 3, 4), false, Map.of(), NOW));
    }

    @Test void immutableWireValuesCannotExposeMutableStateAndMonotonicOverflowRejects() {
        byte[] raw = {1, 2};
        var immutable = ByteString.copyFrom(raw);
        var route = new Route(immutable, immutable, ROUTE.scope(), 1, 1, 1);
        raw[0] = 9;
        route.cluster().toByteArray()[0] = 8;
        assertEquals(1, route.cluster().byteAt(0));
        assertThrows(java.nio.ReadOnlyBufferException.class, () -> route.group().asReadOnlyByteBuffer().put((byte) 8));
        var stat = record(fence("worker", 1, 1, 2), 2, "inventory");
        var old = stat.registration();
        old.toBuilder().setHost("other").build();
        stat.digest().toByteArray()[0] = 0;
        assertEquals("worker.example", stat.registration().getHost());
        assertEquals(stat.digest(), StaticIdentity.of(lease(stat, 2, Lifecycle.READY)).sha256());
        var sealed = cursor(2, 1, 2);
        sealed.sealedToken().toByteArray()[0] = 0;
        assertEquals("fixture-seal", sealed.sealedToken().toStringUtf8());
        assertThrows(IllegalArgumentException.class,
                () -> new WorkerRegistryWatchProjection(1, 1024, Duration.ofSeconds(Long.MAX_VALUE)));
        assertThrows(IllegalArgumentException.class, () -> new WorkerRegistryWatchProjection(1, 1024, Duration.ZERO));
    }

    @Test void fixedListPublishesOnlyCompleteAndRejectsMixedCutOrDuplicates() {
        var p = new WorkerRegistryWatchProjection(8, 16384, Duration.ofSeconds(30));
        var a = record(fence("a", 1, 1, 1), 1, "a");
        var b = record(fence("b", 1, 1, 2), 2, "b");
        p.beginList(cut(3), NOW);
        assertTrue(p.listPage(cut(3), List.of(new Member(a, lease(a, 1, Lifecycle.REGISTERED), false)), true, Optional.empty(), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        assertFalse(p.listPage(cut(4), List.of(new Member(b, lease(b, 2, Lifecycle.REGISTERED), false)), false,
                Optional.of(cursor(4, 2, 2)), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        p.beginList(cut(3), NOW);
        var member = new Member(a, lease(a, 1, Lifecycle.REGISTERED), false);
        assertFalse(p.listPage(cut(3), List.of(member, member), false, Optional.of(cursor(3, 1, 1)), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        p.beginList(cut(3), NOW);
        assertTrue(p.listPage(cut(3), List.of(member), true, Optional.empty(), NOW));
        assertTrue(p.listPage(cut(3), List.of(new Member(b, lease(b, 2, Lifecycle.READY), false)), false,
                Optional.of(cursor(3, 2, 2)), NOW));
        assertEquals(2, p.selected(NOW).orElseThrow().members().size());
    }

    @Test void denseWatchPrefixIsNotExposedAsCompleteAndLeaderProgressCanJump() {
        var s = record(fence("a", 1, 1, 1), 1, "static");
        var p = one(s);
        assertTrue(p.watchPage(cursor(2, 1, 2), cut(7), List.of(event(2, lease(s, 4, Lifecycle.READY), false)),
                cursor(4, 2, 4), true, Map.of(), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        assertTrue(p.watchPage(cursor(4, 2, 4), cut(7), List.of(event(3, lease(s, 6, Lifecycle.DRAINING), false)),
                cursor(7, 3, 6), false, Map.of(), NOW));
        assertEquals(Lifecycle.DRAINING, p.selected(NOW).orElseThrow().members().get("a").lease().lifecycle());
        assertTrue(p.watchPage(cursor(7, 3, 6), cut(9), List.of(), cursor(9, 3, 6), false, Map.of(), NOW));
        assertEquals(9, p.selected(NOW).orElseThrow().cursor().applied().index());
        assertTrue(p.selected(NOW.plusSeconds(20)).isEmpty());
    }

    @Test void changedStaticRequiresExactStrongPointRecordAndNoPartialMutation() {
        var old = record(fence("a", 1, 1, 1), 1, "old");
        var next = record(fence("a", 2, 2, 2), 4, "new");
        var p = one(old);
        var change = lease(next, 4, Lifecycle.REGISTERED);
        var ev = event(2, change, true);
        assertFalse(p.watchPage(cursor(2, 1, 2), cut(4), List.of(ev), cursor(4, 2, 4), false,
                Map.of(StaticIdentity.of(change), old), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        p = one(old);
        assertTrue(p.watchPage(cursor(2, 1, 2), cut(4), List.of(ev), cursor(4, 2, 4), false,
                Map.of(StaticIdentity.of(change), next), NOW));
        assertEquals(next.fence(), p.selected(NOW).orElseThrow().members().get("a").lease().fence());
        assertFalse(p.watchPage(cursor(4, 2, 4), cut(5), List.of(event(3, lease(old, 5, Lifecycle.READY), false)),
                cursor(5, 3, 5), false, Map.of(), NOW));
        assertTrue(p.selected(NOW).isEmpty());
    }

    @Test void gapWrongProgressUnknownAndTerminalReanimationRequireResync() {
        var s = record(fence("a", 1, 1, 1), 1, "static");
        var p = one(s);
        assertFalse(p.watchPage(cursor(2, 1, 2), cut(5), List.of(event(3, lease(s, 4, Lifecycle.READY), false)),
                cursor(5, 3, 4), false, Map.of(), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        p = one(s);
        assertFalse(p.watchPage(cursor(2, 1, 2), cut(5), List.of(event(2, lease(s, 4, Lifecycle.READY), false)),
                cursor(5, 2, 4), true, Map.of(), NOW));
        p = one(s);
        assertTrue(p.watchPage(cursor(2, 1, 2), cut(4), List.of(event(2, lease(s, 4, Lifecycle.RETIRED), false)),
                cursor(4, 2, 4), false, Map.of(), NOW));
        assertFalse(p.watchPage(cursor(4, 2, 4), cut(5), List.of(event(3, lease(s, 5, Lifecycle.READY), false)),
                cursor(5, 3, 5), false, Map.of(), NOW));
        p = one(s);
        p.invalidate();
        assertTrue(p.selected(NOW).isEmpty());
    }

    @Test void actualBoundsRejectOversizeAndFutureLeaseWithoutKnownEmpty() {
        var s = record(fence("a", 1, 1, 1), 1, "four");
        var p = new WorkerRegistryWatchProjection(1, s.canonicalSize() - 1, Duration.ofSeconds(30));
        p.beginList(cut(2), NOW);
        assertFalse(p.listPage(cut(2), List.of(new Member(s, lease(s, 1, Lifecycle.READY), false)), false,
                Optional.of(cursor(2, 1, 1)), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        var other = record(fence("b", 1, 1, 2), 1, "x");
        p.beginList(cut(2), NOW);
        assertFalse(p.listPage(cut(2), List.of(new Member(other, lease(other, 3, Lifecycle.READY), false)), false,
                Optional.of(cursor(2, 1, 1)), NOW));
        p.beginList(cut(2), NOW);
        assertTrue(p.listPage(cut(2), List.of(), false, Optional.of(cursor(2, 0, 0)), NOW));
        assertTrue(p.selected(NOW).orElseThrow().members().isEmpty());
    }
    @Test void partialConfirmedCutCannotRegressAndSameIndexDifferentLeaderIsNotProgress() {
        var s = record(fence("a", 1, 1, 1), 1, "static");
        var p = one(s);
        assertTrue(p.watchPage(cursor(2, 1, 2), cut(8), List.of(event(2, lease(s, 4, Lifecycle.READY), false)),
                cursor(4, 2, 4), true, Map.of(), NOW));
        assertFalse(p.watchPage(cursor(4, 2, 4), cut(7), List.of(event(3, lease(s, 6, Lifecycle.DRAINING), false)),
                cursor(7, 3, 6), false, Map.of(), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        p = one(s);
        var changed = new Cut(ROUTE, 1, 1, new LogId(2, 2, 2), NOW, NOW.plusSeconds(20));
        var next = new Cursor(ROUTE, 1, 1, changed.applied(), Optional.empty(),
                ByteString.copyFromUtf8("fixture-seal"));
        assertFalse(p.watchPage(cursor(2, 1, 2), changed, List.of(), next, false, Map.of(), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        p = one(s);
        var newLeader = new Cut(ROUTE, 1, 1, new LogId(2, 2, 3), NOW, NOW.plusSeconds(20));
        var progress = new Cursor(ROUTE, 1, 1, newLeader.applied(), Optional.of(new Position(1, log(2))),
                ByteString.copyFromUtf8("fixture-seal"));
        assertTrue(p.watchPage(cursor(2, 1, 2), newLeader, List.of(), progress, false, Map.of(), NOW));
        assertEquals(newLeader.applied(), p.selected(NOW).orElseThrow().cursor().applied());
    }

    @Test void originalMonotonicCapCannotBeExtendedByWallRollbackOrRepeatedSameCut() {
        var ticks = new AtomicLong();
        var p = new WorkerRegistryWatchProjection(8, 16384, Duration.ofSeconds(30), ticks::get);
        var s = record(fence("a", 1, 1, 1), 1, "static");
        p.beginList(cut(2), NOW);
        assertTrue(p.listPage(cut(2), List.of(new Member(s, lease(s, 2, Lifecycle.READY), false)), false,
                Optional.of(cursor(2, 1, 2)), NOW));
        ticks.set(Duration.ofSeconds(19).toNanos());
        assertTrue(p.selected(NOW.plusSeconds(10)).isPresent());
        // Actual monotonic deadline expires while wall time remains within cut.
        ticks.set(Duration.ofSeconds(20).toNanos());
        assertTrue(p.selected(NOW.plusSeconds(10)).isEmpty());
        ticks.set(Duration.ofSeconds(21).toNanos());
        var newer = new Cut(ROUTE, 1, 1, log(3), NOW.plusSeconds(10), NOW.plusSeconds(31));
        p.beginList(newer, NOW.plusSeconds(10));
        assertTrue(p.listPage(newer, List.of(new Member(s, lease(s, 2, Lifecycle.READY), false)), false,
                Optional.of(cursor(3, 1, 2)), NOW.plusSeconds(10)));
        ticks.set(Duration.ofSeconds(22).toNanos());
        assertTrue(p.selected(NOW.plusSeconds(12)).isPresent());
        ticks.set(Duration.ofSeconds(23).toNanos());
        assertTrue(p.selected(NOW.plusSeconds(11)).isEmpty()); // wall regression within live cut
    }

    @Test void incompleteListAndWatchPagesNeverResetSameCutCap() {
        var ticks = new AtomicLong();
        var p = new WorkerRegistryWatchProjection(8, 16384, Duration.ofSeconds(5), ticks::get);
        var s = record(fence("a", 1, 1, 1), 1, "static");
        p.beginList(cut(2), NOW);
        assertTrue(p.listPage(cut(2), List.of(new Member(s, lease(s, 2, Lifecycle.READY), false)), true,
                Optional.empty(), NOW));
        ticks.set(Duration.ofSeconds(5).toNanos());
        assertFalse(p.listPage(cut(2), List.of(), false, Optional.of(cursor(2, 1, 2)), NOW));
        assertTrue(p.selected(NOW).isEmpty());
        ticks.set(Duration.ofSeconds(6).toNanos());
        assertThrows(IllegalArgumentException.class, () -> p.beginList(cut(2), NOW));
        Instant later = NOW.plusSeconds(1);
        var fresh = new Cut(ROUTE, 1, 1, log(3), later, later.plusSeconds(20));
        var watchCut = new Cut(ROUTE, 1, 1, log(7), later, later.plusSeconds(20));
        p.beginList(fresh, later);
        assertTrue(p.listPage(fresh, List.of(new Member(s, lease(s, 2, Lifecycle.READY), false)), false,
                Optional.of(cursor(3, 1, 2)), later));
        assertTrue(p.watchPage(cursor(3, 1, 2), watchCut, List.of(event(2, lease(s, 4, Lifecycle.READY), false)),
                cursor(4, 2, 4), true, Map.of(), later));
        ticks.set(Duration.ofSeconds(11).toNanos());
        assertFalse(p.watchPage(cursor(4, 2, 4), watchCut, List.of(event(3, lease(s, 6, Lifecycle.DRAINING), false)),
                cursor(7, 3, 6), false, Map.of(), later));
        assertTrue(p.selected(NOW).isEmpty());
    }

}
