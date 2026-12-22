package org.pangrova.protocol.rest.task;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.RealtimeHistoryReadProofRequest;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RealtimeHistoryTaskProofWireTest {
    @Test
    void independentlyObservedSourceRoundTripsOnOriginalReadChannel() throws Exception {
        var selection = ProtocolChecksums.sha256("fixed event stage".getBytes(StandardCharsets.UTF_8)).getDigest();
        var manifest = ProtocolChecksums.sha256("immutable dataset manifest".getBytes(StandardCharsets.UTF_8))
                .getDigest();
        var seal = ProtocolChecksums.sha256("original admitted task".getBytes(StandardCharsets.UTF_8)).getDigest();
        var wire = TaskFileCustodyRequest.newBuilder().setRole(TaskFileCustodyRequest.Role.HISTORY_READ)
                .setTaskId("original-read-task").setOriginalSealSha256(seal)
                .setProveHistoryRead(RealtimeHistoryReadProofRequest.newBuilder()
                        .setSelectionSha256(selection).setSourceManifestSha256(manifest)).build();
        var parsed = RealtimeHistoryTaskProofWire.require(TaskFileCustodyRequest.parseFrom(wire.toByteArray()));
        var reply = RealtimeHistoryTaskProofWire.reply(parsed, selection, manifest);
        assertEquals(manifest, RealtimeHistoryTaskProofWire.requireReply(wire,
                TaskFileCustodyReply.parseFrom(reply.toByteArray())));
        assertEquals(selection, reply.getHistoryRead().getSelectionSha256());
    }
}
