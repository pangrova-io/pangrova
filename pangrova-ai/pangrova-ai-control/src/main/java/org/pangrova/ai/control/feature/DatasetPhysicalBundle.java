package org.pangrova.ai.control.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalDirectory.Link;
import org.pangrova.ai.control.feature.DatasetPhysicalDirectory.Node;
import org.pangrova.ai.control.feature.DatasetPhysicalDirectory.Range;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest.Header;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest.Member;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest.Page;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.page.GenerationSplit;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.TreeMap;

/** Builds one immutable object, never a local serving authority. Only bounded descriptors and index nodes are read. */
public final class DatasetPhysicalBundle implements AutoCloseable {
    private static final int MAGIC = 0x44504231;
    private static final int MAX_PAGE_WIRE = DatasetPhysicalPageCodec.MAX_IMMUTABLE_OBJECT_BYTES;
    private static final int MAX_MEMBER_WIRE = 2 * DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES + 76;
    private static final long MAX_BUNDLE_BYTES = 4 * DatasetPhysicalManifest.MAX_ROOT_BYTES + 64L * 1024 * 1024;
    private static final java.util.concurrent.Semaphore BUILDERS = new java.util.concurrent.Semaphore(2);

    /** The opaque provider object and content checksum are recorded separately in the authority. */
    public record Root(Header header, int level, Link index, long bytes, String checksum) {
        public Root {
            if (header == null || level < 0 || level > DatasetPhysicalDirectory.MAX_LEVEL
                    || bytes < 4 || bytes > MAX_BUNDLE_BYTES || !Sha256Digests.isSha256Hex(checksum)
                    || (index == null) != (header.memberCount() == 0)
                    || (index == null ? level != 0 || bytes != 4 : index.firstPage() != 0
                        || index.lastPage() >= header.memberCount() || index.range().end() != bytes
                        || index.range().length() > DatasetPhysicalDirectory.MAX_NODE_BYTES)) throw invalid();
        }
    }

    @FunctionalInterface
    public interface Reader {
        byte[] read(long offset, int length) throws IOException;
    }

    private record Slot(long offset, int length, long retained) {}
    /** Fixed-width uniqueness key; do not keep up to a GiB of provider key/version strings in heap. */
    private static String locationKey(DatasetPhysicalManifest.MemberVerifier.VerifiedMember verified) {
        var location = verified.locator().identity();
        var digest = Sha256Digests.sha256();
        for (String field : List.of("dataset-locator-occurrence-v1", Integer.toString(verified.occurrenceId()),
                location.domain().name(), location.key(), location.revision())) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private final Path membersPath;
    private final Path bundlePath;
    private final RandomAccessFile members;
    private final TreeMap<String, Slot> slots = new TreeMap<>();
    private final java.util.HashSet<String> locators = new java.util.HashSet<>();
    private final DatasetPhysicalManifest.MemberVerifier verifier;
    private final DatasetPhysicalManifest.PlanIdentity identity;
    private final boolean vector;
    private long retained;
    private boolean closed;
    private Root root;

    public DatasetPhysicalBundle(TrainingDatasetLifecycleStore.Version version, String normalizedPlan, String scope,
            boolean vector, DatasetPhysicalManifest.MemberVerifier verifier) throws IOException {
        identity = DatasetPhysicalManifest.PlanIdentity.forVersion(version, normalizedPlan, scope);
        this.vector = vector;
        this.verifier = java.util.Objects.requireNonNull(verifier);
        if (!BUILDERS.tryAcquire()) throw new IllegalStateException("Physical Dataset build capacity exhausted");
        Path first = null;
        Path second = null;
        try {
            first = Files.createTempFile("dataset-members-", ".spool");
            second = Files.createTempFile("dataset-physical-", ".spool");
            members = new RandomAccessFile(first.toFile(), "rw");
        } catch (IOException | RuntimeException failure) {
            try {
                if (first != null) Files.deleteIfExists(first);
                if (second != null) Files.deleteIfExists(second);
            } finally {
                BUILDERS.release();
            }
            throw failure;
        }
        membersPath = first;
        bundlePath = second;
    }

    public void add(Member member) { addVerified(member); }

    /** Returns precisely the locator verified and added to this bundle, without reparsing the descriptor. */
    public DatasetPhysicalLocator addVerified(Member member) {
        if (closed || root != null || slots.size() >= DatasetPhysicalManifest.MAX_ROOT_MEMBERS) throw invalid();
        var verified = verifier.verify(member);
        if (!locators.add(locationKey(verified))) throw invalid();
        long cost = verified.locator().retainedBytes(member.split());
        retained = Math.addExact(retained, cost);
        if (retained > DatasetPhysicalManifest.MAX_ROOT_BYTES || slots.containsKey(member.memberId())) throw invalid();
        try {
            var bytes = encodeMember(member);
            long offset = members.length();
            if (offset + bytes.length > MAX_BUNDLE_BYTES) throw invalid();
            members.seek(offset);
            members.write(bytes);
            slots.put(member.memberId(), new Slot(offset, bytes.length, cost));
            return verified.locator();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    public Root freeze() throws IOException {
        if (closed) throw invalid();
        if (root != null) return root;
        var hash = identity.begin(slots.size(), vector);
        slots.keySet().forEach(key -> Sha256Digests.updateUtf8Frame(hash, key));
        var header = new Header(HexFormat.of().formatHex(hash.digest()), identity.logicalManifestSha256(),
                identity.storageScopeSha256(), slots.size());
        try (var file = new RandomAccessFile(bundlePath.toFile(), "rw")) {
            file.setLength(0);
            file.writeInt(MAGIC);
            var pages = new ArrayList<Link>();
            var batch = new ArrayList<Member>();
            long batchCost = 0;
            for (var slot : slots.values()) {
                if (!batch.isEmpty() && (batch.size() == DatasetPhysicalManifest.MAX_PAGE_MEMBERS
                        || batchCost + slot.retained() > DatasetPhysicalManifest.MAX_PAGE_BYTES)) {
                    pages.add(page(file, header, pages, batch));
                    batch.clear();
                    batchCost = 0;
                }
                var bytes = new byte[slot.length()];
                members.seek(slot.offset());
                members.readFully(bytes);
                batch.add(decodeMember(new DataInputStream(new ByteArrayInputStream(bytes))));
                batchCost += slot.retained();
            }
            if (!batch.isEmpty()) pages.add(page(file, header, pages, batch));
            int level = 0;
            var links = pages;
            while (!links.isEmpty()) {
                var parents = new ArrayList<Link>();
                for (int i = 0; i < links.size(); i += DatasetPhysicalDirectory.FANOUT) {
                    var node = new Node(level, links.subList(i, Math.min(i + DatasetPhysicalDirectory.FANOUT, links.size())));
                    parents.add(node.address(append(file, DatasetPhysicalDirectory.encode(node))));
                }
                links = parents;
                if (links.size() == 1) break;
                level++;
            }
            try (var input = Files.newInputStream(bundlePath)) {
                var digest = Sha256Digests.sha256();
                try (var checked = new java.security.DigestInputStream(input, digest)) {
                    checked.transferTo(java.io.OutputStream.nullOutputStream());
                }
                root = new Root(header, level, links.isEmpty() ? null : links.get(0), file.length(),
                        HexFormat.of().formatHex(digest.digest()));
            }
            return root;
        }
    }

    public InputStream open() throws IOException {
        if (closed || root == null) throw invalid();
        return Files.newInputStream(bundlePath);
    }

    private static Link page(RandomAccessFile file, Header owner, List<Link> prior, List<Member> members)
            throws IOException {
        int ordinal = prior.size();
        String previous = ordinal == 0 ? "" : prior.get(ordinal - 1).last();
        Page page = Page.of(owner.planSha256(), ordinal, previous, members);
        // Preserve the existing immutable page object contract, including its independent semantic commitment.
        var bytes = DatasetPhysicalPageCodec.writeImmutablePage(page);
        var range = append(file, bytes);
        return new Link(ordinal, ordinal, previous, page.lastMemberId(),
                new Range(range.offset(), range.length(), range.digest(), page.pageSha256()));
    }

    private static Range append(RandomAccessFile file, byte[] bytes) throws IOException {
        var range = new Range(file.getFilePointer(), bytes.length, Sha256Digests.sha256Hex(bytes));
        if (range.end() > MAX_BUNDLE_BYTES) throw invalid();
        file.write(bytes);
        return range;
    }

    private static byte[] encodeMember(Member member) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.write(HexFormat.of().parseHex(member.memberId()));
            var object = member.split().dataObjectId().getBytes(StandardCharsets.UTF_8);
            byte[] split = member.split().canonicalSplitBytes();
            if (object.length > DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES) throw invalid();
            out.writeInt(object.length);
            out.write(object);
            out.writeInt(split.length);
            out.write(split);
        }
        if (bytes.size() > MAX_MEMBER_WIRE) throw invalid();
        return bytes.toByteArray();
    }

    private static Member decodeMember(DataInputStream input) throws IOException {
        var id = new byte[32];
        input.readFully(id);
        String object = new String(field(input), StandardCharsets.UTF_8);
        return new Member(HexFormat.of().formatHex(id), GenerationSplit.of(object, field(input)));
    }

    private static byte[] field(DataInputStream input) throws IOException {
        int length = input.readInt();
        if (length <= 0 || length > DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES) throw new IOException("Bad member field");
        var bytes = new byte[length];
        input.readFully(bytes);
        return bytes;
    }

    public static Optional<DatasetPhysicalManifest.LocatedPage> locate(Root root, String id, boolean successor,
            Reader original) throws IOException {
        if (id == null || (!id.isEmpty() && !Sha256Digests.isSha256Hex(id)) || !successor && id.isEmpty()) throw invalid();
        if (root.index() == null) return Optional.empty();
        var link = root.index();
        for (int level = root.level(); level >= 0; level--) {
            var node = DatasetPhysicalDirectory.open(link, level, original.read(link.range().offset(), link.range().length()));
            var next = node.locate(id, successor);
            if (next.isEmpty()) return Optional.empty();
            link = next.orElseThrow();
        }
        var range = link.range();
        if (range.length() > MAX_PAGE_WIRE) throw invalid();
        byte[] bytes = original.read(range.offset(), range.length());
        var page = DatasetPhysicalPageCodec.readImmutablePage(bytes, range.length(), range.digest(), range.semantic());
        if (!page.planSha256().equals(root.header().planSha256()) || page.ordinal() != link.firstPage()
                || !page.previousMemberId().equals(link.previous()) || !page.lastMemberId().equals(link.last())) {
            throw invalid();
        }
        if (!successor && page.members().stream().noneMatch(member -> member.memberId().equals(id))) {
            return Optional.empty();
        }
        return Optional.of(new DatasetPhysicalManifest.LocatedPage(page, page.ordinal() == root.index().lastPage()));
    }

    @Override public void close() throws IOException {
        if (closed) return;
        closed = true;
        try (members) {
            Files.deleteIfExists(bundlePath);
        } finally {
            try {
                Files.deleteIfExists(membersPath);
            } finally {
                BUILDERS.release();
            }
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid physical Dataset bundle");
    }
}
