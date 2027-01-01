package org.pangrova.testing.integration.e2e.speculation;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.IntentEnvelope;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class StageTerminalHoldTest {
    @Test void matchesOnlyTheOriginalTerminalFrame() throws Exception {
        var id = UUID.randomUUID();
        var command = sample(id, 7, 13, 0);
        assertEquals(new StageTerminalHold.Original(id, "12".repeat(32), "34".repeat(32)),
                StageTerminalHold.original(command));
        assertNull(StageTerminalHold.original(command.toBuilder().clearStageImport().build()));
        assertNull(StageTerminalHold.original(sample(id, 7, 12, 0)));
        assertNull(StageTerminalHold.original(sample(id, 0, 13, 0)));
        assertNull(StageTerminalHold.original(sample(id, 7, 13, 1)));
    }

    private static SourceAuthorityMutationRequest sample(UUID id, long fence, int tag, int trailing) throws IOException {
        var bytes = ByteString.newOutput();
        try (var out = new DataOutputStream(bytes)) {
            out.write(new byte[32]); out.writeLong(11);
            out.writeShort(1); out.writeByte('c'); out.writeShort(1); out.writeByte('i');
            out.writeLong(Long.MIN_VALUE | 4);
            out.writeShort(17); out.writeByte(1);
            out.writeLong(id.getMostSignificantBits()); out.writeLong(id.getLeastSignificantBits());
            out.writeLong(fence); out.writeByte(tag);
            for (int index = 0; index < 32; index++) out.writeByte(0x12);
            for (int index = 0; index < 32; index++) out.writeByte(0x34);
            out.write(new byte[trailing]);
        }
        return SourceAuthorityMutationRequest.newBuilder().setStageImport(IntentEnvelope.newBuilder()
                .setSchemaVersion(1).setKind(SourceIntentKind.SOURCE_INTENT_KIND_STAGE_IMPORT_VALUE)
                .setCanonicalOriginalBody(bytes.toByteString())).build();
    }
}
