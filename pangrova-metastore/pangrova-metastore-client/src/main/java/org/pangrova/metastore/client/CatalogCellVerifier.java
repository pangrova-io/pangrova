package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** Strict Meta catalog descriptor parser for baseline observations and signed bootstrap rows. */
@Internal
public final class CatalogCellVerifier {
    private static final int SOURCE_CATALOG_KIND = 50;
    private static final int SOURCE_CATALOG_RELATIVE_TAG = 38;
    private static final long SOURCE_FEATURE = 256;
    private static final long FEATURE_MANAGED_FORMAT = 2048;
    private static final long MANAGED_SOURCE_FEATURE = SOURCE_FEATURE | FEATURE_MANAGED_FORMAT;
    private static final int MAX_PAYLOAD_BYTES = 64 * 1024;
    private static final int MAX_NATIVE_NAMESPACE_BYTES = 128;
    private static final int MAX_TEXT_BYTES = 2048;
    private static final int MAX_TENANTS = 4096;
    private static final long MAX_CONFIG_BYTES = 4 * 1024 * 1024L;
    private static final int HEADER_BYTES = 24;
    private static final int HASH_BYTES = 32;
    private static final byte[] ENVELOPE_DOMAIN = ascii("PANGROVA-META-STORAGE-V1\0");
    private static final byte[] DESCRIPTOR_DOMAIN = ascii("PANGROVA-META-CURRENT-CATALOG-DESCRIPTOR-V17\0");
    private static final byte[] SCOPE = ascii("system/security-source-publication/v1");

    private CatalogCellVerifier() {}

    public enum CatalogType { INTERNAL, CONNECTOR, FEDERATION }

    public enum CatalogState { CREATING, ACTIVE, DEGRADED, SUSPENDED, DROPPING }

    public enum CatalogUse { SERVING, PRIVATE_RETAINED_METADATA }

    public enum CatalogRouting { OUTSIDE_STANDARD_ROUTING, VALIDATE_ONLY, REQUIRE_STANDARD_BINDING }

    public record CatalogStorageContract(String provider, int revision, CatalogRouting s3,
            CatalogRouting oss, CatalogRouting other) {}

    /** Exact native-format ownership marker persisted with the current descriptor. */
    public record NativeFormatOwner(boolean internalMetaManaged, ByteString namespaceId) {
        public NativeFormatOwner {
            if (namespaceId == null) namespaceId = ByteString.EMPTY;
            if (internalMetaManaged) {
                if (namespaceId.isEmpty() || namespaceId.size() > MAX_NATIVE_NAMESPACE_BYTES) {
                    throw invalid();
                }
            } else if (!namespaceId.isEmpty()) {
                throw invalid();
            }
            namespaceId = MetaWireCodec.snapshot(namespaceId);
        }

        @Override public ByteString namespaceId() { return MetaWireCodec.snapshot(namespaceId); }
    }

    /** Only produced after strict exact wire verification; no public constructor. */
    public static final class VerifiedCurrentCatalog {
        private final long recordRevision;
        private final String name;
        private final String provider;
        private final String incarnation;
        private final CatalogType type;
        private final CatalogState state;
        private final CatalogUse use;
        private final long descriptorRevision;
        private final List<String> tenants;
        private final Optional<CatalogStorageContract> storage;
        private final Optional<NativeFormatOwner> nativeFormatOwner;
        private final ObjectRef config;
        private final String configurationFingerprintSha256;
        private final String verifiedDescriptorReceiptSha256;
        private final ByteString commitment;
        private final ByteString relativeCurrentKey;

        private VerifiedCurrentCatalog(long recordRevision, String name, String provider, String incarnation,
                CatalogType type, CatalogState state, CatalogUse use, long descriptorRevision, List<String> tenants,
                Optional<CatalogStorageContract> storage, Optional<NativeFormatOwner> nativeFormatOwner,
                ObjectRef config, String fingerprint, String receipt, ByteString commitment, ByteString key) {
            this.recordRevision = recordRevision;
            this.name = name;
            this.provider = provider;
            this.incarnation = incarnation;
            this.type = type;
            this.state = state;
            this.use = use;
            this.descriptorRevision = descriptorRevision;
            this.tenants = List.copyOf(tenants);
            this.storage = storage;
            this.nativeFormatOwner = nativeFormatOwner;
            this.config = config;
            this.configurationFingerprintSha256 = fingerprint;
            this.verifiedDescriptorReceiptSha256 = receipt;
            this.commitment = commitment;
            this.relativeCurrentKey = key;
        }

        public long recordRevision() { return recordRevision; }
        public String name() { return name; }
        public String provider() { return provider; }
        public String incarnation() { return incarnation; }
        public CatalogType type() { return type; }
        public CatalogState state() { return state; }
        public CatalogUse use() { return use; }
        public long descriptorRevision() { return descriptorRevision; }
        public List<String> tenants() { return tenants; }
        public Optional<CatalogStorageContract> storage() { return storage; }
        public Optional<NativeFormatOwner> nativeFormatOwner() { return nativeFormatOwner; }
        public ObjectRef config() { return config; }
        public String configurationFingerprintSha256() { return configurationFingerprintSha256; }
        public String verifiedDescriptorReceiptSha256() { return verifiedDescriptorReceiptSha256; }
        public ByteString commitment() {
            return MetaWireCodec.snapshot(commitment);
        }
        public ByteString relativeCurrentKey() {
            return MetaWireCodec.snapshot(relativeCurrentKey);
        }
    }

    /** Check the complete current typed envelope and all exact wire identity fields. */
    public static VerifiedCurrentCatalog verify(CoordinatorCatalogRecord wire) {
        ByteString raw = wire.getCanonicalCatalogCell();
        if (!wire.hasDescriptorRevision() || wire.getDescriptorRevision() <= 0
                || raw.size() < HEADER_BYTES + HASH_BYTES
                || raw.size() > MAX_PAYLOAD_BYTES + HEADER_BYTES + HASH_BYTES) {
            throw invalid();
        }
        try {
            var envelope = readEnvelope(raw, SOURCE_CATALOG_KIND, SOURCE_FEATURE, MANAGED_SOURCE_FEATURE,
                    MAX_PAYLOAD_BYTES);
            byte[] payload = envelope.payload();
            if (payload.length <= 1 || payload[0] != 1) throw invalid();
            Descriptor descriptor = descriptor(envelope);
            byte[] commitment = descriptor.commitment().toByteArray();
            if (!MessageDigest.isEqual(wire.getDescriptorSha256().toByteArray(), commitment)
                    || !wire.getCatalogName().equals(descriptor.name())
                    || !wire.getCatalogIncarnation().equals(descriptor.incarnation())
                    || wire.getDescriptorRevision() != descriptor.revision()) throw invalid();
            return new VerifiedCurrentCatalog(envelope.revision(), descriptor.name(), descriptor.provider(),
                    descriptor.incarnation(), descriptor.type(), descriptor.state(), descriptor.use(),
                    descriptor.revision(), descriptor.tenants(), descriptor.storage(), descriptor.owner(),
                    descriptor.config(), descriptor.fingerprint(), descriptor.receipt(), descriptor.commitment(),
                    key(descriptor, true));
        } catch (IOException | IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    private record Descriptor(String name, String provider, String incarnation, CatalogType type, CatalogState state,
            CatalogUse use, long revision, List<String> tenants, Optional<CatalogStorageContract> storage,
            Optional<NativeFormatOwner> owner, ObjectRef config, String fingerprint, String receipt,
            ByteString commitment) {}

    /** A signed import row cannot be used as a live Coordinator observation. */
    record BootstrapCatalog(boolean current, ByteString revisionKey, ByteString commitment,
            ObjectRef config, String name, String incarnation, long revision) {}

    static BootstrapCatalog bootstrap(ByteString relative, ByteString raw) {
        try {
            var envelope = readEnvelope(raw, SOURCE_CATALOG_KIND, SOURCE_FEATURE, MANAGED_SOURCE_FEATURE,
                    MAX_PAYLOAD_BYTES);
            byte tag = envelope.payload()[0];
            if (envelope.revision() != 1 || (tag != 1 && tag != 2)) throw invalid();
            Descriptor descriptor = descriptor(envelope);
            ByteString revisionKey = key(descriptor, false);
            if (!relative.equals(tag == 1 ? key(descriptor, true) : revisionKey)) throw invalid();
            return new BootstrapCatalog(tag == 1, revisionKey, descriptor.commitment(), descriptor.config(),
                    descriptor.name(), descriptor.incarnation(), descriptor.revision());
        } catch (IOException | IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    /** Shared private canonical envelope validation, not a generic storage authority. */
    record VerifiedCatalogEnvelope(long revision, byte[] payload, long features) {}

    static VerifiedCatalogEnvelope readEnvelope(ByteString raw, int kind, long features, int maximumPayload)
            throws IOException {
        return readEnvelope(raw, kind, features, features, maximumPayload);
    }

    private static VerifiedCatalogEnvelope readEnvelope(ByteString raw, int kind, long features,
            long alternateFeatures, int maximumPayload) throws IOException {
        if (raw.size() < HEADER_BYTES + HASH_BYTES || raw.size() > maximumPayload + HEADER_BYTES + HASH_BYTES) {
            throw invalid();
        }
        byte[] bytes = raw.toByteArray();
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            if (in.readUnsignedShort() != kind || in.readUnsignedShort() != 0) {
                throw invalid();
            }
            long actualFeatures = in.readLong();
            if (actualFeatures != features && actualFeatures != alternateFeatures) {
                throw invalid();
            }
            long recordRevision = in.readLong();
            int payloadLength = in.readInt();
            if (recordRevision == 0 || payloadLength <= 1 || payloadLength > maximumPayload
                    || payloadLength != bytes.length - HEADER_BYTES - HASH_BYTES) throw invalid();
            byte[] payload = exact(in, payloadLength);
            byte[] checksum = exact(in, HASH_BYTES);
            if (in.read() != -1 || !MessageDigest.isEqual(checksum,
                    digest(ENVELOPE_DOMAIN, Arrays.copyOf(bytes, bytes.length - HASH_BYTES)))) {
                throw invalid();
            }
            return new VerifiedCatalogEnvelope(recordRevision, payload, actualFeatures);
        }
    }

    private static Descriptor descriptor(VerifiedCatalogEnvelope envelope) throws IOException {
        byte[] payload = envelope.payload();
        try (var in = new DataInputStream(new ByteArrayInputStream(payload, 1, payload.length - 1))) {
            String name = text(in);
            String provider = text(in);
            String incarnation = text(in);
            CatalogType type = tag(in, CatalogType.values());
            CatalogState state = tag(in, CatalogState.values());
            CatalogUse use = tag(in, CatalogUse.values());
            long revision = in.readLong();
            if (revision <= 0
                    || (use == CatalogUse.PRIVATE_RETAINED_METADATA
                        && (type != CatalogType.CONNECTOR || !provider.equals("paimon")))) {
                throw invalid();
            }
            List<String> tenants = tenants(in);
            Optional<CatalogStorageContract> storage = storage(in, type, provider);
            NativeFormatOwner owner = nativeFormatOwner(in, provider, type);
            ObjectRef config = ImmutableRootRefCodec.readObject(in);
            config.requireLimit(MAX_CONFIG_BYTES);
            String fingerprint = hash(in);
            String receipt = hash(in);
            if (in.read() != -1) throw invalid();
            long expectedFeatures = owner == null ? SOURCE_FEATURE : MANAGED_SOURCE_FEATURE;
            if (envelope.features() != expectedFeatures) throw invalid();
            byte[] commitment = digest(DESCRIPTOR_DOMAIN, Arrays.copyOfRange(payload, 1, payload.length));
            return new Descriptor(name, provider, incarnation, type, state, use, revision, tenants, storage,
                    Optional.ofNullable(owner), config, fingerprint, receipt, ByteString.copyFrom(commitment));
        }
    }

    private static List<String> tenants(DataInputStream in) throws IOException {
        int count = in.readUnsignedShort();
        if (count > MAX_TENANTS) throw invalid();
        var tenants = new ArrayList<String>(count);
        byte[] previous = null;
        for (int i = 0; i < count; i++) {
            String tenant = text(in);
            byte[] current = tenant.getBytes(StandardCharsets.UTF_8);
            if (previous != null && Arrays.compareUnsigned(previous, current) >= 0) throw invalid();
            tenants.add(tenant);
            previous = current;
        }
        return List.copyOf(tenants);
    }

    private static NativeFormatOwner nativeFormatOwner(DataInputStream in, String provider, CatalogType type)
            throws IOException {
        if (!provider.equals("iceberg") && !provider.equals("paimon")) return null;
        if (type != CatalogType.CONNECTOR) throw invalid();
        int tag = in.readUnsignedByte();
        if (tag == 2) return new NativeFormatOwner(false, ByteString.EMPTY);
        if (tag != 1) throw invalid();
        int length = in.readUnsignedShort();
        if (length == 0 || length > MAX_NATIVE_NAMESPACE_BYTES) throw invalid();
        return new NativeFormatOwner(true, ByteString.copyFrom(exact(in, length)));
    }

    private static Optional<CatalogStorageContract> storage(DataInputStream in, CatalogType type,
            String provider) throws IOException {
        int present = in.readUnsignedByte();
        if (present == 0) return Optional.empty();
        if (present != 1 || type != CatalogType.CONNECTOR || !text(in).equals(provider)) throw invalid();
        int revision = in.readInt();
        if (revision <= 0) throw invalid();
        return Optional.of(new CatalogStorageContract(provider, revision, tag(in, CatalogRouting.values()),
                tag(in, CatalogRouting.values()), tag(in, CatalogRouting.values())));
    }

    private static <T> T tag(DataInputStream in, T[] values) throws IOException {
        int ordinal = in.readUnsignedByte();
        if (ordinal <= 0 || ordinal > values.length) throw invalid();
        return values[ordinal - 1];
    }

    static String text(DataInputStream in) throws IOException {
        int length = in.readUnsignedShort();
        if (length == 0 || length > MAX_TEXT_BYTES) throw invalid();
        byte[] bytes = exact(in, length);
        String value = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
        if (value.isBlank() || value.indexOf(0) >= 0 || !Arrays.equals(value.getBytes(StandardCharsets.UTF_8), bytes)) {
            throw invalid();
        }
        return value;
    }

    private static String hash(DataInputStream in) throws IOException {
        String value = HexFormat.of().formatHex(exact(in, HASH_BYTES));
        if (value.matches("0{64}")) throw invalid();
        return value;
    }

    private static ByteString key(Descriptor descriptor, boolean current) throws IOException {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            out.writeByte(SOURCE_CATALOG_RELATIVE_TAG);
            out.writeByte(1);
            frame(out, SCOPE);
            frame(out, new byte[]{(byte) (current ? 1 : 2)});
            frame(out, descriptor.name().getBytes(StandardCharsets.UTF_8));
            if (!current) {
                frame(out, descriptor.incarnation().getBytes(StandardCharsets.UTF_8));
                out.writeShort(Long.BYTES);
                out.writeLong(descriptor.revision());
            }
            return ByteString.copyFrom(bytes.toByteArray());
        }
    }

    private static void frame(DataOutputStream out, byte[] bytes) throws IOException {
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    static byte[] exact(DataInputStream in, int n) throws IOException {
        byte[] bytes = in.readNBytes(n);
        if (bytes.length != n) throw invalid();
        return bytes;
    }

    private static byte[] digest(byte[] domain, byte[] bytes) {
        try {
            var sha = MessageDigest.getInstance("SHA-256");
            sha.update(domain);
            return sha.digest(bytes);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static byte[] ascii(String value) { return value.getBytes(StandardCharsets.US_ASCII); }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid exact Meta catalog descriptor");
    }
}
