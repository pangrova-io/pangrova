package org.pangrova.ai.control.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatasetExternalMediaPageCodecTest {
    private static final String GOLDEN_CONTENT = "bb285d39639972224fc6bdb278d5da784bf65129123556be0bc9ad585a0e4946";
    private static final String GOLDEN_LEAF = "c121563d85782b2b23dcc2d58039f465ae866aa5a1ffed603ebc1557e6a5feba";
    private static final String GOLDEN_ROOT = "d7a9b755ce0181ef76d8a442eea6a30f401951f68ba1393ff5b811e156fe9fd3";

    static DatasetExternalMediaPageCodec.Header header(int count) {
        return new DatasetExternalMediaPageCodec.Header(new TrainingDatasetId("tenant", "catalog", "schema", "dataset"),
                7, "03".repeat(32), Instant.ofEpochSecond(2_000_000_000, 456_789_123), count);
    }

    static DatasetExternalMediaManifest.Member member(int i) {
        String name = "frames/%09d.jpg".formatted(i);
        return new DatasetExternalMediaManifest.Member("member-%09d".formatted(i),
                new UUID(0x0404040404040404L, 0x0404040404040404L),
                Instant.ofEpochSecond(1_800_000_000, 123_456_789),
                new UUID(0x0505050505050505L, 0x0505050505050505L), 3, name,
                new ExactObjectRevision(StorageType.S3, "06".repeat(32), name, "exact-version", 1024),
                "07".repeat(32), 64, 128, Instant.ofEpochSecond(2_000_000_001));
    }

    static DatasetExternalMediaPageCodec.Page page(int count, int ordinal) {
        int start = ordinal * DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
        int end = Math.min(start + DatasetExternalMediaManifest.MAX_PAGE_MEMBERS, count);
        List<DatasetExternalMediaManifest.Member> members = new ArrayList<>();
        for (int i = start; i < end; i++) members.add(member(i));
        return new DatasetExternalMediaPageCodec.Page(header(count), ordinal, members);
    }

    private static DatasetExternalMediaPageCodec.VerifiedPage verified(DatasetExternalMediaPageCodec.Page page)
            throws java.io.IOException {
        byte[] bytes = DatasetExternalMediaPageCodec.encode(page);
        return DatasetExternalMediaPageCodec.decode(bytes, bytes.length, Sha256Digests.sha256Hex(bytes));
    }

    @Test
    void exactRustGoldenVectorAndOriginalMemberIdentity() throws Exception {
        var original = page(1, 0);
        byte[] bytes = DatasetExternalMediaPageCodec.encode(original);
        assertEquals(372, bytes.length);
        assertEquals(GOLDEN_CONTENT, Sha256Digests.sha256Hex(bytes));
        assertEquals(GOLDEN_LEAF, DatasetExternalMediaPageCodec.leaf(original));
        assertEquals(GOLDEN_ROOT, DatasetExternalMediaPageCodec.root(original.header(), GOLDEN_LEAF));
        var reopened = DatasetExternalMediaPageCodec.decode(bytes, bytes.length, GOLDEN_CONTENT);
        assertEquals(original, reopened.page());
        reopened.requireSemanticRoot(List.of(), GOLDEN_ROOT);
        var originalManifest = new DatasetExternalMediaManifest(original.header().definitionSha256(),
                original.header().retainThrough(), original.members());
        var recovered = new DatasetExternalMediaManifest(reopened.page().header().definitionSha256(),
                reopened.page().header().retainThrough(), reopened.page().members());
        assertEquals(originalManifest, recovered);
        assertEquals(originalManifest.sha256(), recovered.sha256());
        assertNotEquals(originalManifest.sha256(), GOLDEN_ROOT);
        assertArrayEquals(bytes, DatasetExternalMediaPageCodec.encode(reopened.page()));
    }

    @Test
    void exactOrderedProofAndCanonicalPadding() throws Exception {
        var first = verified(page(17, 0));
        var second = verified(page(17, 1));
        var last = verified(page(17, 2));
        String left = DatasetExternalMediaPageCodec.combine(first.semanticLeaf(), second.semanticLeaf());
        String right = DatasetExternalMediaPageCodec.combine(last.semanticLeaf(), DatasetExternalMediaPageCodec.empty(0));
        String root = DatasetExternalMediaPageCodec.root(first.page().header(),
                DatasetExternalMediaPageCodec.combine(left, right));
        first.requireSemanticRoot(List.of(second.semanticLeaf(), right), root);
        second.requireSemanticRoot(List.of(first.semanticLeaf(), right), root);
        last.requireSemanticRoot(List.of(DatasetExternalMediaPageCodec.empty(0), left), root);
        assertThrows(IllegalArgumentException.class,
                () -> last.requireSemanticRoot(List.of("09".repeat(32), left), root));
        assertThrows(IllegalArgumentException.class,
                () -> last.requireSemanticRoot(List.of(DatasetExternalMediaPageCodec.empty(0)), root));
        assertThrows(IllegalArgumentException.class,
                () -> last.requireSemanticRoot(List.of(DatasetExternalMediaPageCodec.empty(0), left), GOLDEN_ROOT));
    }

    @Test
    void exactCardinalityAndOrderEvenAtMaximumPageCount() {
        int count = DatasetMediaPageDeclaration.MAX_MEMBERS;
        var last = page(count, count / 8 - 1);
        assertEquals(12_500_000, last.header().pageCount());
        assertEquals(8, last.members().size());
        assertTrue(DatasetExternalMediaPageCodec.encode(last).length < DatasetExternalMediaPageCodec.MAX_OBJECT_BYTES);
        assertThrows(IllegalArgumentException.class,
                () -> new DatasetExternalMediaPageCodec.Page(header(9), 1, List.of(member(8), member(9))));
        assertThrows(IllegalArgumentException.class,
                () -> new DatasetExternalMediaPageCodec.Page(header(2), 0, List.of(member(1), member(0))));
        assertThrows(IllegalArgumentException.class,
                () -> new DatasetExternalMediaPageCodec.Page(header(2), 0, List.of(member(0), member(0))));
    }

    @Test
    void canonicalDigestLengthAndOldJsonAreNotCompatibleInput() throws Exception {
        byte[] bytes = DatasetExternalMediaPageCodec.encode(page(1, 0));
        assertThrows(IllegalArgumentException.class,
                () -> DatasetExternalMediaPageCodec.decode(bytes, bytes.length + 1, GOLDEN_CONTENT));
        byte[] changed = bytes.clone();
        changed[changed.length - 1] ^= 1;
        assertThrows(IllegalArgumentException.class,
                () -> DatasetExternalMediaPageCodec.decode(changed, changed.length, GOLDEN_CONTENT));
        byte[] suffix = Arrays.copyOf(bytes, bytes.length + 1);
        assertThrows(IllegalArgumentException.class,
                () -> DatasetExternalMediaPageCodec.decode(suffix, suffix.length, Sha256Digests.sha256Hex(suffix)));
        byte[] old = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsBytes(page(1, 0).members());
        assertThrows(IllegalArgumentException.class,
                () -> DatasetExternalMediaPageCodec.decode(old, old.length, Sha256Digests.sha256Hex(old)));
        assertThrows(IllegalArgumentException.class,
                () -> new DatasetExternalMediaPageCodec.VerifiedPage(page(1, 0), GOLDEN_CONTENT, "09".repeat(32)));
    }
}
