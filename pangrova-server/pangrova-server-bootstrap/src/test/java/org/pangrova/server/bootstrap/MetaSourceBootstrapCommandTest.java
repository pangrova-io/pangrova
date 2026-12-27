package org.pangrova.server.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceBootstrapCodec;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetaSourceBootstrapCommandTest {
    @TempDir Path directory;

    @Test
    void originalPageRetainsPolicyAndPendingScopeForLaterResolution() throws IOException {
        var route = new MetaRoute(bytes(1), bytes(2), SourceBootstrapCodec.SOURCE_SCOPE.toByteArray(), 1, 30, 1);
        var pending = new SourceBootstrapCodec.Pending(route, new SourceBootstrapCodec.LogId(3, 0, 30),
                new SourceBootstrapCodec.LogId(2, 0, 20), bytes(3));
        var summary = SourceBootstrapCodec.rosterSummary(List.of(SourceBootstrapCodec.aclAuthorizationRevision(1)));
        var initial = new SourceBootstrapCodec.InitialAuthority(new SourceBootstrapCodec.ManifestRef(1, bytes(4),
                "import/manifest", "version", 1, summary.hash()), summary.hash(), bytes(5), summary.records(),
                summary.bytes(), 1, summary.maxKeyBytes(), summary.maxValueBytes(), 16, 65536, 1);
        var policy = new SourceBootstrapCodec.SourcePolicy(64, 1_048_576, 128, 64, 262_144,
                new SourceBootstrapCodec.FramePolicy(1, bytes(6), "private/frames", 15),
                new SourceBootstrapCodec.CatalogConfigPolicy(1, bytes(7), "private/catalog"),
                bytes(8), bytes(9), bytes(10), bytes(11), initial);
        var original = new MetaSourceBootstrapCommand.Original(8, "2026-01-01T00:00:00.123456Z", pending, policy);
        var json = JsonMapperFactory.create().writeValueAsString(
                Map.of("request", original, "ordinal", 0, "signedPage", bytes(12)));
        var file = Files.writeString(directory.resolve("page.json"), json);
        var decoded = MetaSourceBootstrapCommand.read("page", file).request();
        assertEquals(original.deadline(), decoded.deadline());
        assertArrayEquals(pending.encode(), decoded.pending().encode());
        assertArrayEquals(policy.commitment(), decoded.policy().commitment());
        assertThrows(IOException.class, () -> MetaSourceBootstrapCommand.read("completion", file));
        for (var malformed : List.of(json + "{}", "{\"ordinal\":1," + json.substring(1),
                "{\"extra\":true," + json.substring(1), json.replace(".123456Z", ".1234567Z"))) {
            Files.writeString(file, malformed);
            assertThrows(IOException.class, () -> MetaSourceBootstrapCommand.read("page", file));
        }
    }

    @Test
    void boundedLocalArtifactAndExplicitModeOnly() throws IOException {
        var file = Files.write(directory.resolve("large.json"), new byte[2 * 1024 * 1024 + 1]);
        assertThrows(IOException.class, () -> MetaSourceBootstrapCommand.read("page", file));
        var link = Files.createSymbolicLink(directory.resolve("link"), file);
        assertThrows(IOException.class, () -> MetaSourceBootstrapCommand.read("page", link));
        assertThrows(IllegalArgumentException.class, () -> MetaSourceBootstrapCommand.read("unknown", file));
        assertThrows(IllegalArgumentException.class,
                () -> MetaSourceBootstrapCommand.main(new String[] {"admin.yml", "retry", "page", "page.json"}));
    }

    private static byte[] bytes(int value) {
        byte[] bytes = new byte[32];
        Arrays.fill(bytes, (byte) value);
        return bytes;
    }
}
