package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef;
import org.pangrova.metastore.api.ImmutableRootRef.ArchiveOwner;
import org.pangrova.metastore.api.ImmutableRootRef.DatasetOwner;
import org.pangrova.metastore.api.ImmutableRootRef.DatasetVersion;
import org.pangrova.metastore.api.ImmutableRootRef.Limits;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectVersionCustodyOwner;
import org.pangrova.metastore.api.ImmutableRootRef.RootType;
import org.pangrova.metastore.api.ImmutableRootRef.ScopeId;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Optional;

/** The private sole Java canonical RootRef/target transport codec. No raw KV,
 * old protocol fallback, provider I/O, or authority inference.
 */
final class ImmutableRootRefCodec {
    private static final byte[] DOMAIN = "PANGROVA-META-IMMUTABLE-ROOT-REF-V17\0".getBytes(StandardCharsets.US_ASCII);
    private static final int MAX_OBJECT_TEXT = 1024;
    private static final int MAX_OBJECT_REF_BYTES = 2 * MAX_OBJECT_TEXT + 128;

    private ImmutableRootRefCodec() {}

    static byte[] encode(ImmutableRootRef ref, Limits limits) {
        ref.requireLimits(limits);
        try (var buffer = new ByteArrayOutputStream(); var out = new DataOutputStream(buffer)) {
            out.write(DOMAIN);
            out.writeByte(ref.rootType().wireTag());
            out.writeShort(ref.writerSchemaVersion());
            out.writeShort(ref.formatVersion());
            if (ref.owner() instanceof DatasetOwner dataset) {
                out.writeByte(1);
                frame(out, dataset.scopeId().bytes());
                writeDataset(out, dataset.dataset());
            } else if (ref.owner() instanceof ArchiveOwner archive) {
                out.writeByte(2);
                frame(out, archive.scopeId().bytes());
            } else if (ref.owner() instanceof ImmutableRootRef.ManagedFormatOwner format) {
                out.writeByte(3);
                frame(out, format.scopeId().bytes());
                out.writeByte(format.format().wireTag());
                out.write(digest(format.stableTableSha256()));
            } else if (ref.owner() instanceof ObjectVersionCustodyOwner custody) {
                out.writeByte(4);
                frame(out, custody.scopeId().bytes());
            } else if (ref.owner() instanceof ImmutableRootRef.NativePhysicalNamesOwner names) {
                out.writeByte(5);
                frame(out, names.scopeId().bytes());
                out.write(digest(names.exclusiveNamespaceSha256()));
            } else {
                throw invalid();
            }
            out.write(digest(ref.semanticRootSha256()));
            writeObject(out, ref.object());
            out.writeLong(ref.memberCount());
            // Full 64-bit feature bit pattern; no signed number reinterpretation.
            out.writeLong(ref.requiredFeatures());
            out.write(digest(ref.acceptedSourceSha256()));
            out.writeByte(ref.ancestorSha256().isPresent() ? 1 : 0);
            if (ref.ancestorSha256().isPresent()) out.write(digest(ref.ancestorSha256().orElseThrow()));
            if (buffer.size() > ImmutableRootRef.MAX_ROOT_REF_BYTES) throw invalid();
            return buffer.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode bounded Meta root", impossible);
        }
    }

    static ImmutableRootRef decode(byte[] bytes, Limits limits) throws IOException {
        if (bytes.length < DOMAIN.length || bytes.length > ImmutableRootRef.MAX_ROOT_REF_BYTES) throw invalid();
        byte[] original = bytes.clone();
        if (!Arrays.equals(original, 0, DOMAIN.length, DOMAIN, 0, DOMAIN.length)) throw invalid();
        try (var in = new DataInputStream(new ByteArrayInputStream(
                original, DOMAIN.length, original.length - DOMAIN.length))) {
            var kind = RootType.fromWireTag(in.readUnsignedByte());
            int writer = in.readUnsignedShort();
            int format = in.readUnsignedShort();
            var owner = switch (in.readUnsignedByte()) {
                case 1 -> new DatasetOwner(new ScopeId(readFrame(in, ImmutableRootRef.MAX_SCOPE_BYTES)),
                        readDataset(in));
                case 2 -> new ArchiveOwner(new ScopeId(readFrame(in, ImmutableRootRef.MAX_SCOPE_BYTES)));
                case 3 -> new ImmutableRootRef.ManagedFormatOwner(
                        new ScopeId(readFrame(in, ImmutableRootRef.MAX_SCOPE_BYTES)),
                        ImmutableRootRef.NativeFormat.fromWireTag(in.readUnsignedByte()), readDigest(in));
                case 4 -> new ObjectVersionCustodyOwner(new ScopeId(readFrame(in, ImmutableRootRef.MAX_SCOPE_BYTES)));
                case 5 -> new ImmutableRootRef.NativePhysicalNamesOwner(
                        new ScopeId(readFrame(in, ImmutableRootRef.MAX_SCOPE_BYTES)), readDigest(in));
                default -> throw invalid();
            };
            String semantic = readDigest(in);
            ObjectRef object = readObject(in);
            long count = in.readLong();
            long features = in.readLong();
            String accepted = readDigest(in);
            Optional<String> ancestor = switch (in.readUnsignedByte()) {
                case 0 -> Optional.empty();
                case 1 -> Optional.of(readDigest(in));
                default -> throw invalid();
            };
            if (in.read() != -1) throw invalid();
            var value = new ImmutableRootRef(kind, owner, writer, format, semantic, object, count, features,
                    accepted, ancestor);
            if (!Arrays.equals(original, encode(value, limits))) throw invalid();
            return value;
        }
    }

    static String commitment(ImmutableRootRef ref, Limits limits) {
        return Sha256Digests.sha256Hex(encode(ref, limits));
    }

    static byte[] encodeTarget(ObjectTarget target, long maxObjectBytes) {
        target.requireLimit(maxObjectBytes);
        try (var buffer = new ByteArrayOutputStream(); var out = new DataOutputStream(buffer)) {
            var expected = target.target();
            out.writeByte(provider(expected.provider()));
            out.write(digest(expected.scopeSha256()));
            frame(out, expected.objectKey().getBytes(StandardCharsets.UTF_8));
            out.writeLong(expected.sizeBytes());
            out.write(digest(target.contentSha256()));
            if (buffer.size() > MAX_OBJECT_REF_BYTES) throw invalid();
            return buffer.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode bounded Meta object target", impossible);
        }
    }

    static ObjectTarget decodeTarget(byte[] bytes, long maxObjectBytes) throws IOException {
        if (bytes.length > MAX_OBJECT_REF_BYTES) throw invalid();
        byte[] owned = bytes.clone();
        try (var in = new DataInputStream(new ByteArrayInputStream(owned))) {
            var target = readBoundedTarget(in, maxObjectBytes);
            if (in.read() != -1 || !Arrays.equals(owned, encodeTarget(target, maxObjectBytes))) throw invalid();
            return target;
        }
    }

    static ObjectTarget readBoundedTarget(DataInputStream in,long maximum)throws IOException{
        var value=new ObjectTarget(new ExactObjectRevision.Target(readProvider(in),readDigest(in),
                readText(in,MAX_OBJECT_TEXT),in.readLong()),readDigest(in));
        value.requireLimit(maximum);return value;
    }

    private static void writeDataset(DataOutputStream out, DatasetVersion dataset) throws IOException {
        name(out, dataset.tenant());
        name(out, dataset.catalog());
        name(out, dataset.schema());
        name(out, dataset.dataset());
        out.writeLong(dataset.version());
    }

    private static DatasetVersion readDataset(DataInputStream in) throws IOException {
        return new DatasetVersion(readName(in), readName(in), readName(in), readName(in), in.readLong());
    }

    private static void name(DataOutputStream out, String name) throws IOException {
        byte[] bytes = name.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readName(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > ImmutableRootRef.MAX_NAME_UTF8) throw invalid();
        return utf8(exact(in, length));
    }

    static void writeObject(DataOutputStream out, ObjectRef object) throws IOException {
        var ref = object.revision();
        out.writeByte(provider(ref.provider()));
        out.write(digest(ref.scopeSha256()));
        frame(out, ref.objectKey().getBytes(StandardCharsets.UTF_8));
        frame(out, ref.versionId().getBytes(StandardCharsets.UTF_8));
        out.writeLong(ref.sizeBytes());
        out.write(digest(object.contentSha256()));
    }

    static ObjectRef decodeObject(byte[] bytes, long maxObjectBytes) throws IOException {
        byte[] owned = bytes.clone();
        try (var input = new DataInputStream(new ByteArrayInputStream(owned));
                var canonical = new ByteArrayOutputStream(); var output = new DataOutputStream(canonical)) {
            ObjectRef ref = readObject(input);
            if (ref.revision().sizeBytes() > maxObjectBytes) throw invalid();
            writeObject(output, ref);
            if (input.read() != -1 || !Arrays.equals(owned, canonical.toByteArray())) throw invalid();
            return ref;
        }
    }

    static ObjectRef readObject(DataInputStream in) throws IOException {
        return new ObjectRef(new ExactObjectRevision(readProvider(in), readDigest(in),
                readText(in, MAX_OBJECT_TEXT), readText(in, MAX_OBJECT_TEXT), in.readLong()), readDigest(in));
    }

    static int provider(StorageType provider) {
        return switch (provider) {
            case S3 -> 1;
            case OSS -> 2;
            default -> throw invalid();
        };
    }

    private static StorageType readProvider(DataInputStream in) throws IOException {
        return switch (in.readUnsignedByte()) {
            case 1 -> StorageType.S3;
            case 2 -> StorageType.OSS;
            default -> throw invalid();
        };
    }

    private static void frame(DataOutputStream out, byte[] bytes) throws IOException {
        if (bytes.length > Character.MAX_VALUE) throw invalid();
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    private static byte[] readFrame(DataInputStream in, int max) throws IOException {
        int n = in.readUnsignedShort();
        if (n > max) throw invalid();
        return exact(in, n);
    }

    private static String readText(DataInputStream in, int max) throws IOException {
        return utf8(readFrame(in, max));
    }

    private static String utf8(byte[] bytes) throws IOException {
        return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
    }

    private static byte[] exact(DataInputStream in, int n) throws IOException {
        byte[] bytes = in.readNBytes(n);
        if (bytes.length != n) throw invalid();
        return bytes;
    }

    private static String readDigest(DataInputStream in) throws IOException {
        return HexFormat.of().formatHex(exact(in, 32));
    }

    private static byte[] digest(String canonical) {
        if (!Sha256Digests.isSha256Hex(canonical)) throw invalid();
        return HexFormat.of().parseHex(canonical);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid canonical immutable Meta root");
    }
}
