package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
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
                .setRoute(MetaWireCodec.encodeRoute(route()))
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
    void supplementaryIdentifiersPreserveAllBytesAtBothScalarLimits() {
        String scalar = Character.toString(0x1F680);
        String id = scalar.repeat(128);
        String incarnation = scalar.repeat(64);
        var request = CurrentAnchorReplyCodec.request(route(), id, Instant.ofEpochSecond(12), OptionalLong.empty());
        var live = CurrentExecutionAnchor.newBuilder().setExecutionId(id).setOwnerId(id)
                .setOwnerIncarnation(incarnation).setFencingToken(1)
                .setAcquiredAt(at(9, 0)).setExpiresAt(at(11, 0)).build();
        assertEquals(512, request.getExecutionIdBytes().size());
        assertEquals(512, live.getOwnerIdBytes().size());
        assertEquals(256, live.getOwnerIncarnationBytes().size());
        var response = ReadCurrentExecutionAnchorResponse.newBuilder()
                .setObservation(observation().setExecutionId(id).setLive(live)).build();
        var result = CurrentAnchorReplyCodec.decode(request,
                CurrentAnchorReplyCodec.parseCanonical(response.toByteArray())).orElseThrow();
        assertEquals(id, result.executionId());
        assertEquals(id, result.ownerId());
        assertEquals(incarnation, result.ownerIncarnation());
        AnchorIdentity.requireOrdinaryExecution(id);
        CoordinatorMembershipIntentCodec.requireIdentity(CoordinatorProcessIdentity.newBuilder()
                .setCoordinatorId(id).setIncarnation(incarnation).build());
        // Only ordinary execution ownership excludes the dedicated recovery execution.
        CurrentAnchorReplyCodec.request(route(), "system/root-recovery/v1", Instant.ofEpochSecond(12),
                OptionalLong.empty());
        assertThrows(IllegalArgumentException.class, () ->
                AnchorIdentity.requireOrdinaryExecution("system/root-recovery/v1"));
    }

    @Test
    void malformedAndOverlongIdentifiersCannotBecomeAnotherProtobufName() {
        var owner = CoordinatorProcessIdentity.newBuilder().setCoordinatorId("owner").setIncarnation("one").build();
        assertThrows(IllegalArgumentException.class, () -> CurrentAnchorReplyCodec.request(
                route(), null, Instant.ofEpochSecond(12), OptionalLong.empty()));
        for (String bad : Arrays.asList("", "\u3000", "a" + (char) 0, "x" + Character.MIN_HIGH_SURROGATE,
                Character.MIN_LOW_SURROGATE + "x", "x".repeat(129))) {
            assertThrows(IllegalArgumentException.class, () -> CurrentAnchorReplyCodec.request(
                    route(), bad, Instant.ofEpochSecond(12), OptionalLong.empty()));
            assertThrows(IllegalArgumentException.class, () -> AnchorIdentity.requireOrdinaryExecution(bad));
            assertThrows(IllegalArgumentException.class, () -> CoordinatorMembershipIntentCodec.requireIdentity(
                    owner.toBuilder().setCoordinatorId(bad).build()));
            assertThrows(IllegalArgumentException.class, () -> CoordinatorMembershipIntentCodec.requireIdentity(
                    owner.toBuilder().setIncarnation(bad).build()));
        }
        assertThrows(IllegalArgumentException.class, () -> CoordinatorMembershipIntentCodec.requireIdentity(
                owner.toBuilder().setIncarnation("x".repeat(65)).build()));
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
