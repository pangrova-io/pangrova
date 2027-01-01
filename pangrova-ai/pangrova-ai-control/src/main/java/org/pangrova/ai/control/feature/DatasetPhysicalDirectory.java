package org.pangrova.ai.control.feature;

import org.pangrova.common.crypto.Sha256Digests;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** Immutable range index embedded in a physical Dataset bundle. Children always precede their parent. */
public final class DatasetPhysicalDirectory {
    public static final int FANOUT = 128;
    public static final int MAX_NODE_BYTES = 32 * 1024;
    // A page may hold just one member; three index levels address more than MAX_ROOT_MEMBERS pages.
    public static final int MAX_LEVEL = 2;
    private static final int MAGIC = 0x44504931;

    private DatasetPhysicalDirectory() {}

    public record Range(long offset, int length, String digest, String semantic) {
        public Range(long offset, int length, String digest) { this(offset, length, digest, digest); }
        public Range {
            if (offset < 0 || length <= 0 || offset > Long.MAX_VALUE - length
                    || !Sha256Digests.isSha256Hex(digest) || !Sha256Digests.isSha256Hex(semantic)) throw invalid();
        }
        public long end() { return offset + length; }
    }

    /** Exclusive lower member id and inclusive upper member id; inclusive first and last page ordinals. */
    public record Link(int firstPage, int lastPage, String previous, String last, Range range) {
        public Link {
            if (firstPage < 0 || lastPage < firstPage || lastPage >= FANOUT * FANOUT * FANOUT
                    || previous == null || previous.isEmpty() != (firstPage == 0)
                    || (!previous.isEmpty() && !Sha256Digests.isSha256Hex(previous))
                    || !Sha256Digests.isSha256Hex(last) || previous.compareTo(last) >= 0 || range == null) {
                throw invalid();
            }
        }
    }

    public record Node(int level, List<Link> children) {
        public Node {
            children = List.copyOf(children);
            if (level < 0 || level > MAX_LEVEL || children.isEmpty() || children.size() > FANOUT) throw invalid();
            Link prior = null;
            for (var link : children) {
                if (level == 0 && link.firstPage() != link.lastPage()
                        || level > 0 && link.range().length() > MAX_NODE_BYTES
                        || prior != null && (link.firstPage() != prior.lastPage() + 1
                            || !link.previous().equals(prior.last()) || prior.range().end() > link.range().offset())) {
                    throw invalid();
                }
                prior = link;
            }
        }

        public Link address(Range range) {
            var first = children.get(0);
            var last = children.get(children.size() - 1);
            if (last.range().end() > range.offset() || !range.digest().equals(range.semantic())) throw invalid();
            return new Link(first.firstPage(), last.lastPage(), first.previous(), last.last(), range);
        }

        public Optional<Link> locate(String member, boolean successor) {
            if (member == null || (!member.isEmpty() && !Sha256Digests.isSha256Hex(member))
                    || !successor && member.isEmpty()) throw invalid();
            int left = 0;
            int right = children.size();
            while (left < right) {
                int middle = left + (right - left) / 2;
                int comparison = children.get(middle).last().compareTo(member);
                if (comparison < 0 || successor && comparison == 0) left = middle + 1;
                else right = middle;
            }
            if (left == children.size()) return Optional.empty();
            var selected = children.get(left);
            if (successor ? member.compareTo(selected.previous()) < 0 : member.compareTo(selected.previous()) <= 0) {
                return Optional.empty();
            }
            if (level == 0 && successor && !member.equals(selected.previous())) return Optional.empty();
            return Optional.of(selected);
        }
    }

    public static byte[] encode(Node node) {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(MAGIC);
            out.writeByte(node.level());
            out.writeShort(node.children().size());
            for (var link : node.children()) {
                out.writeInt(link.firstPage());
                out.writeInt(link.lastPage());
                if (link.firstPage() != 0) out.write(HexFormat.of().parseHex(link.previous()));
                out.write(HexFormat.of().parseHex(link.last()));
                out.writeLong(link.range().offset());
                out.writeInt(link.range().length());
                out.write(HexFormat.of().parseHex(link.range().digest()));
                out.write(HexFormat.of().parseHex(link.range().semantic()));
            }
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
        return bytes.toByteArray();
    }

    public static Node open(Link original, int expectedLevel, byte[] bytes) throws IOException {
        if (original.range().length() > MAX_NODE_BYTES || bytes.length != original.range().length()
                || !Sha256Digests.sha256Hex(bytes).equals(original.range().digest())) {
            throw new IOException("Physical directory bytes differ from selected range");
        }
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            if (in.readInt() != MAGIC || in.readUnsignedByte() != expectedLevel) throw invalid();
            int count = in.readUnsignedShort();
            if (count == 0 || count > FANOUT) throw invalid();
            var links = new ArrayList<Link>(count);
            for (int i = 0; i < count; i++) {
                int first = in.readInt();
                int last = in.readInt();
                String lower = first == 0 ? "" : digest(in);
                String upper = digest(in);
                links.add(new Link(first, last, lower, upper, new Range(in.readLong(), in.readInt(), digest(in), digest(in))));
            }
            var node = new Node(expectedLevel, links);
            if (in.read() != -1 || !original.equals(node.address(original.range()))) throw invalid();
            return node;
        } catch (IllegalArgumentException failure) {
            throw new IOException("Invalid physical directory bounds", failure);
        }
    }

    private static String digest(DataInputStream in) throws IOException {
        byte[] digest = new byte[32];
        in.readFully(digest);
        return HexFormat.of().formatHex(digest);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid physical Dataset index");
    }
}
