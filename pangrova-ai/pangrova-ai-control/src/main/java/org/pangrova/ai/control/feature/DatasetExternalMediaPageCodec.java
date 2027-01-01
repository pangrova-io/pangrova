package org.pangrova.ai.control.feature;

import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Java SDK encoding of the single V17 immutable external-media page format.
 * The Rust Meta decoder uses the same framing. The new semantic root is not a
 * legacy PG JSON-text root; migration must rebind all dependent receipts or reject.
 * This codec conveys no provider authorization or publication/cleanup authority.
 */
@Internal
public final class DatasetExternalMediaPageCodec {
    private static final byte[] MAGIC = ascii("PANGROVA-DATASET-MEDIA-PAGE-V17\0");
    private static final byte[] LEAF = ascii("PANGROVA-DATASET-MEDIA-V17\0LEAF\0");
    private static final byte[] BRANCH = ascii("PANGROVA-DATASET-MEDIA-V17\0BRANCH\0");
    private static final byte[] EMPTY = ascii("PANGROVA-DATASET-MEDIA-V17\0EMPTY\0");
    private static final byte[] ROOT = ascii("PANGROVA-DATASET-MEDIA-V17\0ROOT\0");
    public static final int MAX_OBJECT_BYTES = 64 * 1024;
    private static final int MAX_NAME_CHARACTERS = 255;
    private static final int MAX_NAME_UTF8 = 4 * MAX_NAME_CHARACTERS;
    private static final int NANOS_PER_SECOND = 1_000_000_000;
    private static final int PAGE_MEMBERS = DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;

    private DatasetExternalMediaPageCodec() {}

    public record Header(TrainingDatasetId dataset, long version, String definitionSha256,
            Instant retainThrough, int memberCount) {
        public Header {
            Objects.requireNonNull(dataset);
            Objects.requireNonNull(retainThrough);
            for (String name : List.of(dataset.tenantId(), dataset.catalogName(), dataset.schemaName(),
                    dataset.datasetName())) {
                if (name.codePointCount(0, name.length()) > MAX_NAME_CHARACTERS) throw invalid();
                text(name, MAX_NAME_UTF8);
            }
            if (version <= 0 || memberCount <= 0 || memberCount > DatasetMediaPageDeclaration.MAX_MEMBERS) {
                throw invalid();
            }
            digest(definitionSha256);
        }

        public int pageCount() { return (memberCount + PAGE_MEMBERS - 1) / PAGE_MEMBERS; }
    }

    public record Page(Header header, int ordinal, List<DatasetExternalMediaManifest.Member> members) {
        public Page {
            Objects.requireNonNull(header);
            members = List.copyOf(members);
            if (ordinal < 0 || ordinal >= header.pageCount()
                    || members.size() != Math.min(PAGE_MEMBERS, header.memberCount() - ordinal * PAGE_MEMBERS)) {
                throw invalid();
            }
            var shared = new HashMap<ExactObjectRevision, String>();
            String previous = null;
            for (var member : members) {
                text(member.memberId(), 128);
                text(member.path(), 1024);
                digest(member.object().scopeSha256());
                digest(member.objectSha256());
                if (member.object().provider() != StorageType.S3
                        || (previous != null && Utf8Order.compareUnsigned(previous, member.memberId()) >= 0)
                        || member.retainedUntil().isBefore(header.retainThrough())) {
                    throw invalid();
                }
                var prior = shared.putIfAbsent(member.object(), member.objectSha256());
                if (prior != null && !prior.equals(member.objectSha256())) throw invalid();
                previous = member.memberId();
            }
        }
    }

    /** The verified expected identities still have to come from the original current directory. */
    public record VerifiedPage(Page page, String contentSha256, String semanticLeaf) {
        public VerifiedPage {
            Objects.requireNonNull(page);
            // A fabricated public record is impossible: both fields must equal the exact canonical page.
            byte[] canonical = encode(page);
            if (!Sha256Digests.matchesSha256(canonical, contentSha256)
                    || !Sha256Digests.equalSha256(leaf(page), semanticLeaf)) throw invalid();
        }

        /** Verify the exact ordered page path, canonical padding and full new semantic root. */
        public void requireSemanticRoot(List<String> siblings, String expectedRoot) {
            int pages = page.header().pageCount();
            int depth = pages == 1 ? 0 : Integer.SIZE - Integer.numberOfLeadingZeros(pages - 1);
            if (siblings.size() != depth || depth > DatasetMediaPageDeclaration.MAX_PROOF_DEPTH) throw invalid();
            int index = page.ordinal();
            String node = semanticLeaf;
            for (int level = 0; level < depth; level++) {
                String sibling = siblings.get(level);
                digest(sibling);
                int siblingStart = (index ^ 1) << level;
                if (siblingStart >= pages && !Sha256Digests.equalSha256(sibling, empty(level))) throw invalid();
                node = (index & 1) == 0 ? combine(node, sibling) : combine(sibling, node);
                index >>>= 1;
            }
            if (!Sha256Digests.equalSha256(root(page.header(), node), expectedRoot)) throw invalid();
        }
    }

    /** Encode the canonical immutable object bytes, not an authorization receipt. */
    public static byte[] encode(Page page) {
        byte[] payload = payload(page);
        var bytes = new ByteArrayOutputStream(MAGIC.length + payload.length);
        bytes.writeBytes(MAGIC);
        bytes.writeBytes(payload);
        return bytes.toByteArray();
    }

    public static String leaf(Page page) { return hash(LEAF, payload(page)); }

    public static String combine(String left, String right) {
        return hash(BRANCH, digest(left), digest(right));
    }

    /** Canonical empty ordered-tree padding; never represents a member. */
    public static String empty(int level) {
        if (level < 0 || level > DatasetMediaPageDeclaration.MAX_PROOF_DEPTH) throw invalid();
        String node = hash(EMPTY);
        for (int i = 0; i < level; i++) node = combine(node, node);
        return node;
    }

    public static String root(Header header, String treeRoot) {
        return hash(ROOT, encodeHeader(header), digest(treeRoot));
    }

    /** Decode exact bounded bytes whose expected identity belongs to the original provider/directory. */
    public static VerifiedPage decode(byte[] bytes, long expectedLength, String expectedDigest) throws IOException {
        Objects.requireNonNull(bytes);
        if (bytes.length > MAX_OBJECT_BYTES || bytes.length < MAGIC.length || bytes.length != expectedLength) {
            throw invalid();
        }
        byte[] owned = bytes.clone();
        if (!Arrays.equals(owned, 0, MAGIC.length, MAGIC, 0, MAGIC.length)
                || !Sha256Digests.matchesSha256(owned, expectedDigest)) throw invalid();
        try (var in = new DataInputStream(new ByteArrayInputStream(owned, MAGIC.length, owned.length - MAGIC.length))) {
            Header header = readHeader(in);
            int ordinal = in.readInt();
            int count = in.readUnsignedByte();
            if (count < 1 || count > PAGE_MEMBERS) throw invalid();
            var members = new java.util.ArrayList<DatasetExternalMediaManifest.Member>(count);
            for (int i = 0; i < count; i++) members.add(readMember(in));
            if (in.read() != -1) throw invalid();
            Page page = new Page(header, ordinal, members);
            if (!Arrays.equals(owned, encode(page))) throw invalid();
            return new VerifiedPage(page, expectedDigest, leaf(page));
        }
    }

    private static byte[] payload(Page page) {
        Objects.requireNonNull(page);
        try (var buf = new ByteArrayOutputStream(); var out = new DataOutputStream(buf)) {
            writeHeader(out, page.header());
            out.writeInt(page.ordinal());
            out.writeByte(page.members().size());
            for (var member : page.members()) writeMember(out, member);
            if (buf.size() > MAX_OBJECT_BYTES - MAGIC.length) throw invalid();
            return buf.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode bounded immutable media page", impossible);
        }
    }

    private static byte[] encodeHeader(Header header) {
        try (var buf = new ByteArrayOutputStream(); var out = new DataOutputStream(buf)) {
            writeHeader(out, header);
            return buf.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode bounded immutable media header", impossible);
        }
    }

    private static void writeHeader(DataOutputStream out, Header h) throws IOException {
        frame(out, h.dataset().tenantId());
        frame(out, h.dataset().catalogName());
        frame(out, h.dataset().schemaName());
        frame(out, h.dataset().datasetName());
        out.writeLong(h.version());
        out.write(digest(h.definitionSha256()));
        instant(out, h.retainThrough());
        out.writeInt(h.memberCount());
    }

    private static Header readHeader(DataInputStream in) throws IOException {
        var dataset = new TrainingDatasetId(readText(in, MAX_NAME_UTF8), readText(in, MAX_NAME_UTF8),
                readText(in, MAX_NAME_UTF8), readText(in, MAX_NAME_UTF8));
        return new Header(dataset, in.readLong(), readDigest(in), readInstant(in), in.readInt());
    }

    private static void writeMember(DataOutputStream out, DatasetExternalMediaManifest.Member m) throws IOException {
        frame(out, m.memberId());
        uuid(out, m.stageId());
        instant(out, m.stageRevision());
        uuid(out, m.profileIncarnation());
        out.writeLong(m.profileRevision());
        frame(out, m.path());
        out.write(digest(m.object().scopeSha256()));
        frame(out, m.object().objectKey());
        frame(out, m.object().versionId());
        out.writeLong(m.object().sizeBytes());
        out.write(digest(m.objectSha256()));
        out.writeLong(m.offset());
        out.writeLong(m.length());
        instant(out, m.retainedUntil());
    }

    private static DatasetExternalMediaManifest.Member readMember(DataInputStream in) throws IOException {
        String id = readText(in, 128);
        UUID stage = readUuid(in);
        Instant stageRevision = readInstant(in);
        UUID profile = readUuid(in);
        long revision = in.readLong();
        String path = readText(in, 1024);
        var object = new ExactObjectRevision(StorageType.S3, readDigest(in),
                readText(in, 1024), readText(in, 1024), in.readLong());
        return new DatasetExternalMediaManifest.Member(id, stage, stageRevision, profile, revision,
                path, object, readDigest(in), in.readLong(), in.readLong(), readInstant(in));
    }

    private static void frame(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readText(DataInputStream in, int max) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > max) throw invalid();
        byte[] bytes = exact(in, length);
        String value = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
        text(value, max);
        return value;
    }

    private static void text(String value, int max) {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)
                || value.getBytes(StandardCharsets.UTF_8).length > max) throw invalid();
    }

    private static void instant(DataOutputStream out, Instant value) throws IOException {
        out.writeLong(value.getEpochSecond());
        out.writeInt(value.getNano());
    }

    private static Instant readInstant(DataInputStream in) throws IOException {
        long seconds = in.readLong();
        int nanos = in.readInt();
        if (nanos < 0 || nanos >= NANOS_PER_SECOND) throw invalid();
        return Instant.ofEpochSecond(seconds, nanos);
    }

    private static void uuid(DataOutputStream out, UUID value) throws IOException {
        out.writeLong(value.getMostSignificantBits());
        out.writeLong(value.getLeastSignificantBits());
    }

    private static UUID readUuid(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    private static byte[] exact(DataInputStream in, int length) throws IOException {
        byte[] bytes = in.readNBytes(length);
        if (bytes.length != length) throw invalid();
        return bytes;
    }

    private static String readDigest(DataInputStream in) throws IOException {
        return HexFormat.of().formatHex(exact(in, 32));
    }

    private static byte[] digest(String canonical) {
        if (!Sha256Digests.isSha256Hex(canonical)) throw invalid();
        return HexFormat.of().parseHex(canonical);
    }

    private static String hash(byte[] domain, byte[]... parts) {
        var hash = Sha256Digests.sha256();
        hash.update(domain);
        for (byte[] part : parts) hash.update(part);
        return HexFormat.of().formatHex(hash.digest());
    }

    private static byte[] ascii(String literal) { return literal.getBytes(StandardCharsets.US_ASCII); }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid canonical immutable Dataset external-media page");
    }
}
