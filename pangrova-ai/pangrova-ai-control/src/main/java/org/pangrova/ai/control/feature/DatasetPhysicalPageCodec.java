package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.core.type.TypeReference;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.protocol.v2.DataSplit;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Objects;

/** Canonical descriptor-page payload; UTF-8 encodes the same immutable members on every storage medium. */
@Internal
public final class DatasetPhysicalPageCodec {
    private static final TypeReference<List<DatasetPhysicalManifest.Member>> MEMBERS = new TypeReference<>() {};

    private static final String IMMUTABLE_FORMAT = "dataset-physical-page-object-v1";

    /**
     * Envelope byte limit, distinct from the original retained page budget. The bounded Base64
     * descriptors occupy at most half that budget; a dataObjectId is contained in its descriptor
     * and UTF-8 JSON may escape its bytes. Four times the original budget allows that envelope
     * without enlarging the original member, descriptor or retained byte limits.
     */
    public static final int MAX_IMMUTABLE_OBJECT_BYTES = Math.toIntExact(4 * DatasetPhysicalManifest.MAX_PAGE_BYTES);

    private record ImmutablePage(String format, DatasetPhysicalManifest.Page page) {}

    private DatasetPhysicalPageCodec() {}

    public static String writeMembers(List<DatasetPhysicalManifest.Member> members) throws IOException {
        return CanonicalJsonMapper.writeValueAsString(members);
    }

    /** Decoding is not seal verification: the caller retains the original page and root verification. */
    public static List<DatasetPhysicalManifest.Member> readMembers(String json) throws IOException {
        return CanonicalJsonMapper.readValue(json, MEMBERS);
    }

    /** Encodes one complete original semantic page, not an accepted provider version or storage grant. */
    public static byte[] writeImmutablePage(DatasetPhysicalManifest.Page page) throws IOException {
        requireCanonicalPage(page);
        return serializeImmutablePage(page);
    }

    /**
     * Reads one exact immutable object. Both expected digests and the exact byte length come
     * from the caller's authenticated original page directory and provider receipt. This does
     * not replace the original source MemberVerifier, current owner, or ordered plan proof.
     */
    public static DatasetPhysicalManifest.Page readImmutablePage(byte[] bytes, long expectedBytes,
            String expectedContentSha256, String expectedPageSha256) throws IOException {
        Objects.requireNonNull(bytes, "immutable page bytes");
        if (bytes.length == 0 || bytes.length > MAX_IMMUTABLE_OBJECT_BYTES || expectedBytes != bytes.length) {
            throw new IllegalArgumentException("Immutable physical page byte length differs or exceeds its bound");
        }
        // Verify and decode the same bounded owned bytes; no mutable caller-buffer race.
        byte[] owned = bytes.clone();
        if (!Sha256Digests.matchesSha256(owned, expectedContentSha256)) {
            throw new IllegalArgumentException("Immutable physical page content digest differs");
        }
        String json = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(owned)).toString();
        var object = CanonicalJsonMapper.readExactValueUnchecked(json, ImmutablePage.class);
        if (!IMMUTABLE_FORMAT.equals(object.format())) {
            throw new IllegalArgumentException("Unsupported immutable physical page format");
        }
        var page = object.page();
        requireCanonicalPage(page);
        if (!Sha256Digests.equalSha256(expectedPageSha256, page.pageSha256())) {
            throw new IllegalArgumentException("Immutable physical page semantic digest differs");
        }
        // Exact round-trip rejects whitespace, reordering, duplicate fields and alternate encodings.
        if (!Arrays.equals(owned, serializeImmutablePage(page))) {
            throw new IllegalArgumentException("Immutable physical page JSON is not canonical");
        }
        return page;
    }

    private static byte[] serializeImmutablePage(DatasetPhysicalManifest.Page page) throws IOException {
        byte[] bytes = CanonicalJsonMapper.writeValueAsBytes(new ImmutablePage(IMMUTABLE_FORMAT, page));
        if (bytes.length > MAX_IMMUTABLE_OBJECT_BYTES) {
            throw new IllegalArgumentException("Immutable physical page byte envelope exceeds its bound");
        }
        return bytes;
    }

    private static void requireCanonicalPage(DatasetPhysicalManifest.Page page) throws IOException {
        Objects.requireNonNull(page, "physical page");
        if (page.ordinal() >= DatasetPhysicalManifest.MAX_ROOT_MEMBERS) {
            throw new IllegalArgumentException("Immutable physical page ordinal exceeds original root bound");
        }
        for (var member : page.members()) {
            var split = member.split();
            if (split.dataObjectId().length() > split.canonicalSplitBase64().length()) {
                throw new IllegalArgumentException(
                        "Immutable physical page data-object identity exceeds its descriptor");
            }
            byte[] descriptor = split.canonicalSplitBytes();
            if (!Base64.getEncoder().encodeToString(descriptor).equals(split.canonicalSplitBase64())
                    || !Sha256Digests.matchesSha256(descriptor, split.splitSha256())) {
                throw new IllegalArgumentException("Immutable physical page split text is not canonical");
            }
            var actual = DataSplit.parseFrom(descriptor);
            if (!split.dataObjectId().equals(actual.getDataObjectId())
                    || !Arrays.equals(descriptor, DatasetPhysicalManifest.canonical(actual))) {
                throw new IllegalArgumentException("Immutable physical page differs from its canonical descriptor");
            }
        }
    }
}
