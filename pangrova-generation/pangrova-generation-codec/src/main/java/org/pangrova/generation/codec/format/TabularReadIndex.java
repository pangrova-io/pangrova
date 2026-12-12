package org.pangrova.generation.codec.format;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ArtifactStorageReceiptDigest;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Iterator;
import java.util.NoSuchElementException;

/** An authenticated, bounded range projection of one already validated immutable manifest. */
@Internal
public final class TabularReadIndex {
    private TabularReadIndex() {}

    public record Segment(int index, long start, long stop, GenerationOutput output) {
        public Segment {
            if (index < 0 || start < 0 || stop <= start || stop - start != output.rowCount()) {
                throw new IllegalArgumentException("Invalid immutable row segment");
            }
        }
    }

    public record ProvenSegment(Segment segment, byte[] proof) {
        public ProvenSegment {
            proof = proof.clone();
        }

        @Override
        public byte[] proof() {
            return proof.clone();
        }
    }

    /** Compact publication tree; generate each immutable proof only when the caller consumes a segment. */
    public static final class Index implements Iterable<ProvenSegment> {
        private final String root;
        private final List<Segment> segments;
        private final List<byte[]> levels;

        private Index(String root, List<Segment> segments, List<byte[]> levels) {
            this.root = root;
            this.segments = List.copyOf(segments);
            this.levels = levels;
        }

        public String root() {
            return root;
        }

        public int segmentCount() {
            return segments.size();
        }

        /** Produces one detached proof; no complete proof collection is retained by the publication. */
        public ProvenSegment proofAt(int index) {
            return new ProvenSegment(segments.get(index), proof(levels, index));
        }

        @Override
        public Iterator<ProvenSegment> iterator() {
            return new Iterator<>() {
                private int position;

                @Override
                public boolean hasNext() {
                    return position < segmentCount();
                }

                @Override
                public ProvenSegment next() {
                    if (!hasNext()) throw new NoSuchElementException();
                    return proofAt(position++);
                }
            };
        }
    }

    private static final int HASH_BYTES = 32;

    /** Canonical length-delimited domain-separated digest. */
    public static String digest(String... values) {
        MessageDigest hash = Sha256Digests.sha256();
        for (String value : values) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            hash.update(bytes);
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    /** Verifies the entire canonical publication once and derives positive-row segments and their proofs. */
    public static Index build(String binding, GenerationManifest manifest, List<GenerationOutput> outputs) {
        var ordered = TabularExportManifestCodec.verifyAndOrder(manifest, outputs);
        List<Segment> segments = new ArrayList<>();
        long start = 0;
        for (var output : ordered) {
            long stop = Math.addExact(start, output.rowCount());
            if (stop > start) {
                segments.add(new Segment(segments.size(), start, stop, output));
            }
            start = stop;
        }
        if (segments.isEmpty()) {
            return new Index(digest("training-range-empty-v1", binding), List.of(), List.of());
        }
        var levels = levels(countBinding(binding, segments.size()), segments);
        return new Index(HexFormat.of().formatHex(levels.get(levels.size() - 1)), segments, levels);
    }

    private static List<byte[]> levels(String binding, List<Segment> segments) {
        List<byte[]> levels = new ArrayList<>();
        int padded = segments.size() == 1 ? 1 : Integer.highestOneBit(segments.size() - 1) << 1;
        byte[] level = new byte[Math.multiplyExact(padded, HASH_BYTES)];
        for (var segment : segments) {
            putHash(level, segment.index(), leaf(binding, segment));
        }
        for (int i = segments.size(); i < padded; i++) {
            putHash(level, i, digest("training-range-padding-v1", binding, Integer.toString(i)));
        }
        levels.add(level);
        for (int count = padded; count > 1; count /= 2) {
            byte[] parent = new byte[level.length / 2];
            for (int i = 0; i < count / 2; i++) {
                // Keep the original length-prefixed hexadecimal transcript, only compact its in-memory storage.
                putHash(parent, i, node(hexHash(level, i * 2), hexHash(level, i * 2 + 1)));
            }
            levels.add(parent);
            level = parent;
        }
        return List.copyOf(levels);
    }

    private static void putHash(byte[] level, int index, String hash) {
        byte[] bytes = HexFormat.of().parseHex(hash);
        System.arraycopy(bytes, 0, level, index * HASH_BYTES, HASH_BYTES);
    }

    private static String hexHash(byte[] level, int index) {
        int offset = index * HASH_BYTES;
        return HexFormat.of().formatHex(level, offset, offset + HASH_BYTES);
    }

    private static byte[] proof(List<byte[]> levels, int index) {
        byte[] proof = new byte[(levels.size() - 1) * HASH_BYTES];
        for (int level = 0; level < levels.size() - 1; level++) {
            System.arraycopy(levels.get(level), (index ^ 1) * HASH_BYTES, proof, level * HASH_BYTES, HASH_BYTES);
            index >>>= 1;
        }
        return proof;
    }

    /** Validates both leaf content and its exact ordinal; proof cannot be moved between manifests. */
    public static Segment verify(String binding, String root, int count, ProvenSegment proven) {
        Segment segment = proven.segment();
        int height = Integer.SIZE - Integer.numberOfLeadingZeros(count - 1);
        if (count <= 0 || count > TabularOutputCohortContract.MAX_MANIFEST_OBJECTS
                || segment.index() >= count || proven.proof().length != height * 32) {
            throw new IllegalStateException("Invalid immutable row segment proof shape");
        }
        String hash = leaf(countBinding(binding, count), segment);
        int index = segment.index();
        var proof = ByteBuffer.wrap(proven.proof());
        while (proof.hasRemaining()) {
            byte[] bytes = new byte[32];
            proof.get(bytes);
            String sibling = HexFormat.of().formatHex(bytes);
            hash = (index & 1) == 0 ? node(hash, sibling) : node(sibling, hash);
            index >>>= 1;
        }
        if (root == null || !MessageDigest.isEqual(hash.getBytes(StandardCharsets.UTF_8),
                root.getBytes(StandardCharsets.UTF_8))) {
            throw new IllegalStateException("Immutable row segment differs from published proof");
        }
        return segment;
    }

    private static String countBinding(String binding, int count) {
        return digest("training-range-count-v1", binding, Integer.toString(count));
    }

    private static String node(String left, String right) {
        return digest("training-range-node-v1", left, right);
    }

    private static String leaf(String binding, Segment segment) {
        var output = segment.output();
        String legacy = digest("training-range-leaf-v1", binding, Integer.toString(segment.index()),
                Long.toString(segment.start()), Long.toString(segment.stop()), output.objectId(),
                output.opaqueUri(), output.objectRole(), output.sourceObjectId(), Integer.toString(output.ordinal()),
                output.scope().name(), Long.toString(output.sizeBytes()), Long.toString(output.rowCount()),
                output.checksumSha256(), output.encryptionKeyRef(), output.s3VersionId());
        if (output.exactRevision().isEmpty()) {
            return legacy;
        }
        var fields = new java.util.ArrayList<String>();
        fields.add("training-range-leaf-v2");
        fields.add(legacy);
        fields.addAll(ArtifactStorageReceiptDigest.fields(output.exactRevision().orElseThrow()));
        return digest(fields.toArray(String[]::new));
    }
}
