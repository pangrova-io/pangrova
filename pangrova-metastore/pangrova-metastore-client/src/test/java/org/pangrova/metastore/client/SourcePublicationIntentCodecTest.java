package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class SourcePublicationIntentCodecTest {
    private static final Instant DEADLINE = Instant.ofEpochSecond(20);
    private static final SourceCatalogIntentCodec.DdlOwner OWNER = new SourceCatalogIntentCodec.DdlOwner(
            new ExecutionAnchor("query", "coord", "inc", 5, Instant.ofEpochSecond(1), Instant.ofEpochSecond(100)),
            "04".repeat(32), 6);
    private static final SourcePublicationIntentCodec.SourceIdentity SOURCE =
            new SourcePublicationIntentCodec.SourceIdentity("tenant", "lake", "raw", "events",
                    "table-id", "s3://bucket/dataset", "deployment", 1, 7, "aa".repeat(32));
    private static final SourcePublicationIntentCodec.Write WRITE = new SourcePublicationIntentCodec.Write(
            SOURCE, OWNER, "writer", "05".repeat(32), "06".repeat(32), 8, 9);

    private record Vector(int tag, int bytes, String body, String operation, String intent) {}

    @Test
    void exactOriginalSourcePreparationAcceptanceAndStageVectors() throws Exception {
        var actor = new SourcePublicationIntentCodec.StageWorker("worker",
                UUID.fromString("10101010-1010-1010-1010-101010101010"),
                UUID.fromString("11111111-1111-1111-1111-111111111111"), 1, 2, "12".repeat(32), 3, 4);
        var issue = new SourcePublicationIntentCodec.StageIssue("0c".repeat(32), "0d".repeat(32), "0e".repeat(32),
                actor, "invocation", UUID.fromString("13131313-1313-1313-1313-131313131313"), 100, 1024, 65536);
        var acceptance = new SourcePublicationIntentCodec.Acceptance("07".repeat(32), "08".repeat(32),
                "09".repeat(32), "0a".repeat(32));
        var intents = List.of(
                SourcePublicationIntentCodec.prepare(WRITE, new SourcePublicationIntentCodec.Allocate(), DEADLINE),
                SourcePublicationIntentCodec.prepare(WRITE, new SourcePublicationIntentCodec.Seal("0b".repeat(32)),
                        DEADLINE),
                SourcePublicationIntentCodec.accept(WRITE, acceptance, bytes("accept"), DEADLINE),
                SourcePublicationIntentCodec.stage(WRITE, "04".repeat(32), new SourcePublicationIntentCodec.Start(2),
                        bytes("start"), DEADLINE),
                SourcePublicationIntentCodec.stage(WRITE, "04".repeat(32), new SourcePublicationIntentCodec.FrameStart(),
                        bytes("frame-start"), DEADLINE),
                SourcePublicationIntentCodec.stage(WRITE, "04".repeat(32), new SourcePublicationIntentCodec.Issue(issue),
                        bytes("issue"), DEADLINE));
        var vectors = List.of(
                new Vector(28, 301, "ed97e9c08ac50732a15b0b8653d4eb14118172d76101e934124f0e12d8a94a00",
                        "55a1e4d3c2e2dae63bebf4f6cabeccc08ce93973ee3d72189ce3ab984f1ff1e4",
                        "c4a9796e154cefedcb3d5488497ca9e4bb7908edc38581ff01993ae58449f958"),
                new Vector(28, 333, "236fa353454bcd87656cee82e169e9aeb7aaea3a48890572f0a4549841816a70",
                        "ea517dae63340f66c530d5f2bbd1aadf40d086dc2f5e56484204db131081dd21",
                        "53109fd9d48d61c493c8487fb097017956235435374ad495ea9336ec820aed39"),
                new Vector(22, 396, "ef82cffba924b23bab1f62439e43036a485a669a114f662cb386fe79d3f808f9",
                        "616363657074", "21037322775f10fd7ffb12b1eee1b0689f3d88e520df01bf2023e000f1587823"),
                new Vector(29, 368, "79e0d2bebf0b36e4175e35b7e3e8f70518232e2db0b588038d7cf67578b55054",
                        "7374617274", "2374804efcd8223c4eacca266b28b654a73c53afc0df87d285606a5a8c457623"),
                new Vector(29, 334, "77439952853056f007238658f425c2feacedfce85f50eecede4bc08ba90f07fd",
                        "6672616d652d7374617274", "8e660c4d390ccdbf524cb3ca5d0e145b8016799205d17ec2079167472ca6f3e3"),
                new Vector(29, 630, "fe108913e9645c5b91c64747752badf54837916f61496739b6d2384859e714a9",
                        "6973737565", "acd1a13748f361de574edbcc279109f098b2bba5fee2c5069128e3d7aa5354fc"));
        for (int i = 0; i < vectors.size(); i++) {
            var intent = intents.get(i);
            var expected = vectors.get(i);
            assertThat(intent.discriminator()).isEqualTo(expected.tag());
            assertThat(intent.canonicalOriginalBody().size()).isEqualTo(expected.bytes());
            assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(intent.canonicalOriginalBody().toByteArray()))).isEqualTo(expected.body());
            assertThat(HexFormat.of().formatHex(intent.operationId().toByteArray())).isEqualTo(expected.operation());
            assertThat(HexFormat.of().formatHex(intent.intentSha256().toByteArray())).isEqualTo(expected.intent());
        }
    }

    @Test
    void exactStableOperationDoesNotConferAnIndependentDeadlineOrStage() {
        var a = SourcePublicationIntentCodec.prepare(WRITE, new SourcePublicationIntentCodec.Allocate(), DEADLINE);
        var b = SourcePublicationIntentCodec.prepare(WRITE, new SourcePublicationIntentCodec.Allocate(),
                DEADLINE.plusSeconds(1));
        assertThat(a.operationId()).isEqualTo(b.operationId());
        assertThat(a.intentSha256()).isNotEqualTo(b.intentSha256());
        assertThatThrownBy(() -> SourcePublicationIntentCodec.stage(WRITE, "04".repeat(32),
                new SourcePublicationIntentCodec.Start(259), bytes("start"), DEADLINE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourcePublicationIntentCodec.stage(WRITE, "04".repeat(32),
                new SourcePublicationIntentCodec.FrameStart(), ByteString.EMPTY, DEADLINE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourcePublicationIntentCodec.prepare(new SourcePublicationIntentCodec.Write(
                SOURCE, OWNER, "writer", "05".repeat(32), "06".repeat(32), 8, 0),
                new SourcePublicationIntentCodec.Allocate(), DEADLINE)).isInstanceOf(IllegalArgumentException.class);
    }

    private static ByteString bytes(String value) {
        return ByteString.copyFromUtf8(value);
    }
}
