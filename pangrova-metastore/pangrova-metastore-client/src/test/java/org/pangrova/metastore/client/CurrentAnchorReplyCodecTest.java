package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CurrentAnchorAbsent;
import org.pangrova.protocol.meta.v1.CurrentAnchorObservation;
import org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorResponse;

import java.time.Instant;
import java.util.Arrays;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.*;

final class CurrentAnchorReplyCodecTest {
    private static MetaRoute route() {
        return new MetaRoute(new byte[] {1}, new byte[] {2}, new byte[] {3}, -2L, -3L, 4);
    }

    private static AnchorInstant at(long seconds, int nano) {
        return AnchorInstant.newBuilder().setEpochSecond(seconds).setNano(nano).build();
    }

    private static CurrentAnchorObservation.Builder observation() {
        return CurrentAnchorObservation.newBuilder()
                .setRoute(CurrentAnchorReplyCodec.encodeRoute(route()))
                .setAppliedRevision(-2L).setObservedAt(at(10, 1))
                .setExecutionId("exec-执行");
    }

    @Test
    void exactUnsignedCurrentAnchorAndAbsent() {
        var request = CurrentAnchorReplyCodec.request(route(), "exec-执行", Instant.ofEpochSecond(12),
                OptionalLong.of(-3L));
        var live = CurrentExecutionAnchor.newBuilder().setExecutionId("exec-执行").setOwnerId("owner")
                .setOwnerIncarnation("incarnation").setFencingToken(Long.MAX_VALUE)
                .setAcquiredAt(at(9, 0)).setExpiresAt(at(10, 2));
        var response = ReadCurrentExecutionAnchorResponse.newBuilder()
                .setObservation(observation().setLive(live)).build();
        var result = CurrentAnchorReplyCodec.decode(request,
                CurrentAnchorReplyCodec.parseCanonical(response.toByteArray())).orElseThrow();
        assertEquals(Long.MAX_VALUE, result.fencingToken());
        assertEquals(2, result.expiresAt().getNano());
        assertTrue(CurrentAnchorReplyCodec.decode(request, ReadCurrentExecutionAnchorResponse.newBuilder()
                .setObservation(observation().setAbsent(CurrentAnchorAbsent.getDefaultInstance())).build()).isEmpty());
    }

    @Test
    void invalidAbsenceUnavailableAndRevisionDoNotBecomeEmpty() {
        var request = CurrentAnchorReplyCodec.request(route(), "exec-执行", Instant.ofEpochSecond(12),
                OptionalLong.of(-3L));
        var value = observation().setAbsent(CurrentAnchorAbsent.getDefaultInstance());
        assertThrows(IllegalStateException.class, () -> CurrentAnchorReplyCodec.decode(request,
                ReadCurrentExecutionAnchorResponse.newBuilder().setObservation(value.setExecutionId("other")).build()));
        assertThrows(IllegalStateException.class, () -> CurrentAnchorReplyCodec.decode(request,
                ReadCurrentExecutionAnchorResponse.newBuilder().setObservation(value.setExecutionId("exec-执行")
                        .setAppliedRevision(Long.MAX_VALUE)).build()));
        assertThrows(IllegalStateException.class, () -> CurrentAnchorReplyCodec.decode(request,
                ReadCurrentExecutionAnchorResponse.newBuilder().setUnavailable(CurrentAnchorUnavailable.newBuilder()
                        .setReason(CurrentAnchorUnavailable.Reason.NO_QUORUM)).build()));
        assertThrows(IllegalArgumentException.class, () -> CurrentAnchorReplyCodec.request(route(),
                "x", Instant.ofEpochSecond(12), OptionalLong.of(0)));
    }

    @Test
    void unknownAndDuplicateRawFramesRejectedBeforeConversion() {
        byte[] canonical = ReadCurrentExecutionAnchorResponse.newBuilder()
                .setObservation(observation().setAbsent(CurrentAnchorAbsent.getDefaultInstance())).build().toByteArray();
        byte[] unknown = Arrays.copyOf(canonical, canonical.length + 3);
        unknown[canonical.length] = (byte) 0xa0;
        unknown[canonical.length + 1] = 6;
        unknown[canonical.length + 2] = 1;
        assertThrows(IllegalArgumentException.class, () -> CurrentAnchorReplyCodec.parseCanonical(unknown));
        byte[] duplicate = Arrays.copyOf(canonical, canonical.length * 2);
        System.arraycopy(canonical, 0, duplicate, canonical.length, canonical.length);
        assertThrows(IllegalArgumentException.class, () -> CurrentAnchorReplyCodec.parseCanonical(duplicate));
        assertThrows(IllegalArgumentException.class, () -> CurrentAnchorReplyCodec.parseCanonical(new byte[16385]));
    }

    @Test
    void immutableRouteAndExplicitInitialMinimum() {
        var route = route();
        byte[] scope = route.scopeId();
        scope[0] = 4;
        assertEquals(3, route.scopeId()[0]);
        assertEquals(route(), route);
        assertFalse(CurrentAnchorReplyCodec.request(route, "x", Instant.ofEpochSecond(12),
                OptionalLong.empty()).hasMinimumAppliedRevision());
    }
}
