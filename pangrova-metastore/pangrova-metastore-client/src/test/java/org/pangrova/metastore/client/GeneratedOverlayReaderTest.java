package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class GeneratedOverlayReaderTest {
    private static final UUID TABLE = UUID.fromString("03030303-0303-0303-0303-030303030303");

    private static DdlOwner owner(String query) {
        return new DdlOwner(new ExecutionAnchor(query, "coordinator", "first", 4, Instant.ofEpochSecond(1),
                Instant.ofEpochSecond(900)), "02".repeat(32), 3);
    }

    private static GeneratedOverlayReader.Request request(String query) {
        return new GeneratedOverlayReader.Request(owner(query), "08".repeat(32), "t", "reader", 19,
                "lake", "public", "items", "inc", 2, TABLE, 902, "05".repeat(32), "embedding");
    }

    @Test
    void rustAndJavaAgreeOnExactHeldPublicationAndRejectForeignQueryOrRevision() throws Exception {
        var request = request("query-read");
        assertEquals("b1324c23604836baea659fe9355e75965572269dde6034ff24f3ec542ceda10c",
                Sha256Digests.sha256Hex(request.body()));
        var wire = SourceCatalogIntentCodec.encode(out -> {
            out.write(request.body());
            SourceCatalogIntentCodec.text(out, "t", 1024);
            out.writeLong(TABLE.getMostSignificantBits());
            out.writeLong(TABLE.getLeastSignificantBits());
            out.writeLong(2);
            SourceCatalogIntentCodec.writeOwner(out, owner("original-write"));
            for (var part : new String[] {"09", "04", "06", "07", "08"}) {
                out.write(HexFormat.of().parseHex(part.repeat(32)));
            }
            out.writeLong(30);
            out.writeLong(29);
            out.writeLong(5);
            out.writeInt(20);
            out.writeByte(1);
            out.write(HexFormat.of().parseHex("03".repeat(32)));
            SourceCatalogIntentCodec.text(out, "published/original", 4096);
            SourceCatalogIntentCodec.text(out, "version-1", 4096);
            out.writeLong(256);
            out.write(HexFormat.of().parseHex("07".repeat(32)));
        });
        assertEquals("0b9486635061405b45055cf2d75bd9e4c2bf45c081b37cd0c9d1275d124d2a3b",
                Sha256Digests.sha256Hex(wire));
        var submission = new GenerationClient.Submission("t", "writer", "real-build", "artifact", "v1",
                "GENERATED_COLUMN_VALUES", "BUILD", GeneratedAppendAdmission.slot("original-write",
                "09".repeat(32), "embedding"), "01".repeat(32), 100, 8192, List.of(
                new GenerationClient.Access("lake", "public", "items", "SELECT")), ByteString.copyFromUtf8("job"),
                ByteString.copyFromUtf8("dispatch"), List.of(
                new GenerationClient.Page("page", 1, 2, 3, 5, ByteString.copyFromUtf8("payload"))));
        var body = ByteString.copyFrom(wire);
        var held = GeneratedOverlayReader.decode(request, submission, body, 30);
        assertEquals("original-write", held.writeQuery());
        assertEquals("version-1", held.manifest().versionId());
        assertEquals("published/original", held.manifest().objectKey());
        assertEquals(256, held.manifest().sizeBytes());
        assertEquals(29, held.publication().revision());
        assertThrows(IllegalArgumentException.class, () ->
                GeneratedOverlayReader.decode(request("other-query"), submission, body, 30));
        assertThrows(IllegalArgumentException.class, () -> GeneratedOverlayReader.decode(request, submission, body, 29));
        assertThrows(IllegalArgumentException.class, () ->
                GeneratedOverlayReader.decode(request, submission, body.concat(ByteString.copyFrom(new byte[1])), 30));
    }
}
