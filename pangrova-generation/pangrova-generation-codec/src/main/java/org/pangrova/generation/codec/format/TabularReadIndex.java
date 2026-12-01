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

    public record Index(String root, List<ProvenSegment> segments) {
        public Index {
            segments = List.copyOf(segments);
        }
    }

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
            return new Index(digest("training-range-empty-v1", binding), List.of());
        }
        List<List<String>> levels = levels(countBinding(binding, segments.size()), segments);
        List<ProvenSegment> proofs = new ArrayList<>(segments.size());
        for (var segment : segments) {
            proofs.add(new ProvenSegment(segment, proof(levels, segment.index())));
        }
        return new Index(levels.get(levels.size() - 1).get(0), List.copyOf(proofs));
    }

    private static List<List<String>> levels(String binding, List<Segment> segments) {
        List<List<String>> levels = new ArrayList<>();
        List<String> level = new ArrayList<>();
        for (var segment : segments) {
            level.add(leaf(binding, segment));
        }
        int padded = Integer.highestOneBit(level.size() - 1) << 1;
        while (level.size() < padded) {
            level.add(digest("training-range-padding-v1", binding, Integer.toString(level.size())));
        }
        levels.add(level);
        while (level.size() > 1) {
            List<String> parent = new ArrayList<>(level.size() / 2);
            for (int i = 0; i < level.size(); i += 2) {
                parent.add(node(level.get(i), level.get(i + 1)));
            }
            levels.add(parent);
            level = parent;
        }
        return levels;
    }

    private static byte[] proof(List<List<String>> levels, int index) {
        var proof = ByteBuffer.allocate((levels.size() - 1) * 32);
        for (int level = 0; level < levels.size() - 1; level++) {
            proof.put(HexFormat.of().parseHex(levels.get(level).get(index ^ 1)));
            index >>>= 1;
        }
        return proof.array();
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
