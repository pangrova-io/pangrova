package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class MetaWireCodecTest {
    @Test
    void exactInstantsPreserveNegativeEpochsAndNanoseconds() {
        for (Instant time : List.of(Instant.MIN, Instant.ofEpochSecond(-1, 999_999_999), Instant.EPOCH,
                Instant.ofEpochSecond(42, 123_456_789), Instant.MAX)) {
            AnchorInstant wire = MetaWireCodec.encodeInstant(time);
            assertTrue(wire.hasEpochSecond());
            assertTrue(wire.hasNano());
            assertEquals(time, MetaWireCodec.decodeInstant(wire));
        }
    }

    @Test
    void absentAndUnsignedOutOfRangeNanosCannotNormalizeIntoAnotherInstant() {
        var wire = AnchorInstant.newBuilder().setEpochSecond(1).setNano(0).build();
        for (var invalid : List.of(wire.toBuilder().clearEpochSecond().build(),
                wire.toBuilder().clearNano().build(), wire.toBuilder().setNano(-1).build(),
                wire.toBuilder().setNano(1_000_000_000).build())) {
            assertThrows(IllegalArgumentException.class, () -> MetaWireCodec.decodeInstant(invalid));
        }
    }

    @Test
    void directoryIdentifiersAndUnsignedRevisionBitsSurviveRouteEncoding() {
        var route = new MetaRoute(new byte[]{1}, new byte[]{2}, new byte[]{3}, -1, Long.MIN_VALUE, 7);
        var wire = MetaWireCodec.encodeRoute(route);
        assertEquals(ByteString.copyFrom(route.clusterIncarnation()), wire.getClusterIncarnation());
        assertEquals(ByteString.copyFrom(route.groupId()), wire.getGroupId());
        assertEquals(ByteString.copyFrom(route.scopeId()), wire.getScopeId());
        assertEquals(route.ownerEpoch(), wire.getOwnerEpoch());
        assertEquals(route.directoryRevision(), wire.getDirectoryRevision());
        assertEquals(route.authorityEpoch(), wire.getAuthorityEpoch());
    }
}
