package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.core.type.TypeReference;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.DataSplit;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatasetPhysicalPageCodecTest {
    @Test
    void keepsCanonicalMemberPayloadBytesAndTypedFields() throws Exception {
        var members = List.of(new DatasetPhysicalManifest.Member(Sha256Digests.sha256Hex(new byte[]{1}),
                GenerationSplit.of("对象-a", new byte[]{4, 7, 29})),
                new DatasetPhysicalManifest.Member(Sha256Digests.sha256Hex(new byte[]{2}),
                        GenerationSplit.of("对象-b", "普通数据".getBytes(StandardCharsets.UTF_8))));
        String previous = CanonicalJsonMapper.writeValueAsString(members);
        String encoded = DatasetPhysicalPageCodec.writeMembers(members);
        assertEquals(previous, encoded);
        assertEquals(members, DatasetPhysicalPageCodec.readMembers(previous));
        assertEquals(members, CanonicalJsonMapper.readValue(encoded,
                new TypeReference<List<DatasetPhysicalManifest.Member>>() {}));
    }

    @Test
    void immutablePageKeepsIndependentExactContentAndSemanticDigest() throws Exception {
        var page = page(split("真实对象-a"));
        byte[] encoded = DatasetPhysicalPageCodec.writeImmutablePage(page);
        String content = Sha256Digests.sha256Hex(encoded);
        assertNotEquals(page.pageSha256(), content);
        assertArrayEquals(encoded, DatasetPhysicalPageCodec.writeImmutablePage(page));
        assertEquals(page, DatasetPhysicalPageCodec.readImmutablePage(encoded, encoded.length, content,
                page.pageSha256()));
    }

    @Test
    void rejectsWrongLengthContentAndSemanticDigest() throws Exception {
        var page = page(split("id"));
        byte[] bytes = DatasetPhysicalPageCodec.writeImmutablePage(page);
        String content = Sha256Digests.sha256Hex(bytes);
        assertThrows(IllegalArgumentException.class,
                () -> DatasetPhysicalPageCodec.readImmutablePage(bytes, bytes.length + 1L, content, page.pageSha256()));
        assertThrows(IllegalArgumentException.class,
                () -> DatasetPhysicalPageCodec.readImmutablePage(bytes, bytes.length, "e".repeat(64), page.pageSha256()));
        assertThrows(IllegalArgumentException.class,
                () -> DatasetPhysicalPageCodec.readImmutablePage(bytes, bytes.length, content, "f".repeat(64)));
    }

    @Test
    void rejectsNoncanonicalJsonEvenWhenContentDigestIsRecomputed() throws Exception {
        var page = page(split("id"));
        String json = new String(DatasetPhysicalPageCodec.writeImmutablePage(page), StandardCharsets.UTF_8);
        for (String altered : List.of(" " + json, json + "\n", json + "{}", "{\"unknown\":true," + json.substring(1),
                "{\"format\":\"dataset-physical-page-object-v1\"," + json.substring(1),
                json.replace("dataset-physical-page-object-v1", "dataset-physical-page-object-v0"))) {
            byte[] bytes = altered.getBytes(StandardCharsets.UTF_8);
            assertThrows(IllegalArgumentException.class, () -> read(bytes, page));
        }
        assertThrows(IOException.class, () -> read(new byte[]{(byte) 0xc0, (byte) 0xaf}, page));
    }

    @Test
    void rejectsSameSemanticPageWithTransplantedDataObjectIdentity() throws Exception {
        var original = split("original");
        var page = page(original);
        var changed = page(new GenerationSplit("transplanted", original.canonicalSplitBase64(),
                original.splitSha256()));
        assertEquals(page.pageSha256(), changed.pageSha256());
        assertThrows(IllegalArgumentException.class, () -> DatasetPhysicalPageCodec.writeImmutablePage(changed));
        String json = new String(DatasetPhysicalPageCodec.writeImmutablePage(page), StandardCharsets.UTF_8);
        byte[] altered = json.replace("\"dataObjectId\":\"original\"", "\"dataObjectId\":\"transplanted\"")
                .getBytes(StandardCharsets.UTF_8);
        assertThrows(IllegalArgumentException.class, () -> read(altered, page));
    }

    @Test
    void refusesLegacyNoncanonicalSplitTextWithoutRewritingOriginalPageIdentity() throws Exception {
        var original = split("id");
        assertThrows(IllegalArgumentException.class, () -> DatasetPhysicalPageCodec.writeImmutablePage(
                page(new GenerationSplit(original.dataObjectId(), original.canonicalSplitBase64(),
                        original.splitSha256().toUpperCase(Locale.ROOT)))));
        GenerationSplit padded = original;
        for (int i = 0; i < 3 && !padded.canonicalSplitBase64().endsWith("="); i++) {
            padded = split("id" + "x".repeat(i + 1));
        }
        assertTrue(padded.canonicalSplitBase64().endsWith("="));
        var legacy = new GenerationSplit(padded.dataObjectId(), padded.canonicalSplitBase64().replace("=", ""),
                padded.splitSha256());
        assertThrows(IllegalArgumentException.class, () -> DatasetPhysicalPageCodec.writeImmutablePage(page(legacy)));
    }

    @Test
    void rejectsUnknownProtobufFieldsAndOversizeEnvelope() throws Exception {
        var original = split("id");
        byte[] malformed = Arrays.copyOf(original.canonicalSplitBytes(), original.canonicalSplitBytes().length + 3);
        malformed[malformed.length - 3] = (byte) 0xf8;
        malformed[malformed.length - 2] = 0x07;
        malformed[malformed.length - 1] = 0x01;
        assertThrows(IllegalArgumentException.class, () -> DatasetPhysicalPageCodec.writeImmutablePage(
                page(GenerationSplit.of("id", malformed))));
        byte[] oversized = new byte[DatasetPhysicalPageCodec.MAX_IMMUTABLE_OBJECT_BYTES + 1];
        assertThrows(IllegalArgumentException.class, () -> read(oversized, page(original)));
        var pastRoot = DatasetPhysicalManifest.Page.of("a".repeat(64), DatasetPhysicalManifest.MAX_ROOT_MEMBERS,
                "0".repeat(64), page(original).members());
        assertThrows(IllegalArgumentException.class, () -> DatasetPhysicalPageCodec.writeImmutablePage(pastRoot));
    }

    @Test
    void originalRetainedPageBudgetAllowsCanonicalEscapedUtf8Envelope() throws Exception {
        var page = page(split("id" + "\u0001".repeat(120_000) + "对象"));
        byte[] encoded = DatasetPhysicalPageCodec.writeImmutablePage(page);
        assertEquals(page, read(encoded, page));
    }

    private static DatasetPhysicalManifest.Page read(byte[] bytes, DatasetPhysicalManifest.Page expected)
            throws IOException {
        return DatasetPhysicalPageCodec.readImmutablePage(bytes, bytes.length, Sha256Digests.sha256Hex(bytes),
                expected.pageSha256());
    }

    private static DatasetPhysicalManifest.Page page(GenerationSplit split) {
        return DatasetPhysicalManifest.Page.of("a".repeat(64), 0, "",
                List.of(new DatasetPhysicalManifest.Member("1".repeat(64), split)));
    }

    private static GenerationSplit split(String id) {
        var descriptor = DataSplit.newBuilder().setDataObjectId(id).setSourceId("original-source").build();
        return GenerationSplit.of(id, DatasetPhysicalManifest.canonical(descriptor));
    }
}
