package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One immutable scalar generation returned by an exact table-bound projection. */
@Internal
public record IndexPublication(Content content, long revision, Instant at, boolean active) {
    private static final int MAX = 384 * 1024;
    private static final int MAX_FILES = 2048;

    public record Mapping(
            String data,
            String artifact,
            long rows,
            long size,
            String checksum,
            String snapshot,
            long sequence,
            Optional<ExactObjectRevision> original) {
        public Mapping(
                String data,
                String artifact,
                long rows,
                long size,
                String checksum,
                String snapshot,
                long sequence) {
            this(data, artifact, rows, size, checksum, snapshot, sequence, Optional.empty());
        }

        public Mapping {
            if (rows < 0
                    || size <= 0
                    || sequence < 0
                    || artifact.startsWith("//")
                    || (original.isEmpty() && artifact.split("/", -1)[0].contains(":"))
                    || original.isPresent()
                            && (!original.orElseThrow().matchesLocation(artifact, size)
                                    || size > IndexObjectWrite.MAX_BYTES)) {
                throw invalid("Invalid scalar index file identity");
            }
            digest(checksum);
        }
        void append(DataOutputStream out) throws IOException {
            text(out, data(), 8192);
            text(out, artifact(), 8192);
            out.writeLong(rows());
            out.writeLong(size());
            out.write(digest(checksum()));
            text(out, snapshot(), 1024);
            out.writeLong(sequence());
            if (original.isPresent()) {
                ImmutableRootRefCodec.writeObject(
                        out, new ImmutableRootRef.ObjectRef(original.orElseThrow(), checksum));
            }
        }
    }

    private static byte[] digest(String value) {
        if (!value.matches("[0-9a-f]{64}")) throw invalid("Invalid index digest");
        return HexFormat.of().parseHex(value);
    }

    public record Content(UUID id, int generation, String source, String physical, IcebergInputReader.Snapshot snapshot,
            int kind, String manifest, List<Mapping> files) {
        public Content {
            files = List.copyOf(files);
            if (generation < 0 || id.equals(new UUID(0, 0)) || kind < 1 || kind > 10 || kind == 2
                    || files.size() > MAX_FILES) throw invalid("Invalid scalar index generation");
            digest(source);
            digest(physical);
            digest(manifest);
            var locations = new HashSet<String>();
            String prior = "";
            for (var file : files) {
                if (file.data().compareTo(prior) <= 0 || !locations.add(file.artifact())) {
                    throw invalid("Duplicate or reordered scalar mapping");
                }
                prior = file.data();
            }
        }

        void identity(DataOutputStream out) throws IOException {
            out.writeLong(id.getMostSignificantBits());
            out.writeLong(id.getLeastSignificantBits());
            out.writeInt(generation);
        }

        void append(DataOutputStream out) throws IOException {
            text(out, source, 1024);
            out.write(digest(physical));
            out.writeLong(snapshot.headRevision());
            out.writeLong(snapshot.snapshotId());
            out.write(digest(snapshot.headSha256()));
            out.writeByte(kind);
            out.write(digest(manifest));
            out.writeShort(files.size());
            for (var file : files) {
                file.append(out);
                if (out.size() > MAX) throw invalid("Index publication exceeds its limit");
            }
        }
    }

    private static String digest(DataInputStream in) throws IOException {
        return HexFormat.of().formatHex(in.readNBytes(32));
    }

    private static String read(DataInputStream in) throws IOException {
        int n = in.readUnsignedShort();
        if (n < 1 || n > 8192) throw invalid("Invalid index file field");
        return new String(in.readNBytes(n), StandardCharsets.UTF_8);
    }

    static Content decode(ByteString bytes) {
        if (bytes.size() > MAX) throw invalid("Invalid index observation size");
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            var id = new UUID(in.readLong(), in.readLong());
            int generation = in.readInt();
            String source = read(in);
            String physical = digest(in);
            var snapshot = new IcebergInputReader.Snapshot(in.readLong(), in.readLong(), digest(in));
            int kind = in.readUnsignedByte();
            String manifest = digest(in);
            int count = in.readUnsignedShort();
            if (count > MAX_FILES) throw invalid("Invalid index mapping count");
            var files = new ArrayList<Mapping>();
            for (int n = 0; n < count; n++) {
                String data = read(in), artifact = read(in);
                long rows = in.readLong(), size = in.readLong();
                String checksum = digest(in), snapshotId = read(in);
                long sequence = in.readLong();
                Optional<ExactObjectRevision> original = Optional.empty();
                if (artifact.startsWith("s3://") || artifact.startsWith("oss://")) {
                    var ref = ImmutableRootRefCodec.readObject(in);
                    if (!checksum.equals(ref.contentSha256()))
                        throw invalid("Wrong scalar object checksum");
                    original = Optional.of(ref.revision());
                }
                files.add(
                        new Mapping(
                                data,
                                artifact,
                                rows,
                                size,
                                checksum,
                                snapshotId,
                                sequence,
                                original));
            }
            var content = new Content(id, generation, source, physical, snapshot, kind, manifest, files);
            if (!bytes.equals(ByteString.copyFrom(encode(out -> {
                content.identity(out);
                content.append(out);
            })))) throw invalid("Noncanonical index observation");
            return content;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid index projection", malformed);
        }
    }
}
