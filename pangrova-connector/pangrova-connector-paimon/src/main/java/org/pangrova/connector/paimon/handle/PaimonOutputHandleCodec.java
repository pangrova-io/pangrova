package org.pangrova.connector.paimon.handle;

import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAppendSelection;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

/** Deterministic bounded codec for {@link PaimonOutputTableHandle}. */
public final class PaimonOutputHandleCodec implements ConnectorOutputHandleCodec {

    public static final String TYPE_URL = "pangrova.io/connector/paimon/output-handle";
    public static final int VERSION = 7;
    private static final int MAX_STRING_BYTES = 16 * 1024 * 1024;
    private static final int MAX_ENTRIES = 100_000;
    private static final int MAX_ALLOCATION_BYTES = 32 * 1024 * 1024;

    private final Optional<String> servingCatalog;

    public PaimonOutputHandleCodec() {
        this(Optional.empty());
    }

    private PaimonOutputHandleCodec(Optional<String> servingCatalog) {
        this.servingCatalog = servingCatalog;
    }

    /** Reopen only catalog-owned handles; a mutable SDK catalog has a different write lifecycle. */
    public static PaimonOutputHandleCodec forServingCatalog(String catalog) {
        return new PaimonOutputHandleCodec(Optional.of(catalog));
    }

    private PaimonOutputTableHandle requireHandle(ConnectorOutputTableHandle handle) {
        if (!(handle instanceof PaimonOutputTableHandle paimon)) {
            throw new IllegalArgumentException("Expected PaimonOutputTableHandle");
        }
        if (servingCatalog.isPresent() && !paimon.authoritativeAppend()
                .map(selection -> selection.root().deployment().catalog()).equals(servingCatalog)) {
            throw new IllegalArgumentException("Expected an original Paimon append in the serving catalog");
        }
        return paimon;
    }

    @Override
    public String typeUrl() { return TYPE_URL; }

    @Override
    public int codecVersion() { return VERSION; }

    @Override
    public byte[] serialize(ConnectorOutputTableHandle handle) {
        var paimon = requireHandle(handle);
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            writeString(out, paimon.schemaName());
            writeString(out, paimon.tableName());
            writeString(out, paimon.tableLocation());
            writeString(out, paimon.tableUuid());
            writeString(out, paimon.schemaFingerprint());
            writeString(out, paimon.rowTypeJson());
            writeList(out, paimon.primaryKeys());
            writeList(out, paimon.partitionKeys());
            writeMap(out, paimon.overwritePartition());
            writeString(out, paimon.mode());
            out.writeLong(paimon.baseSnapshotId());
            var staged = paimon.stagedFileNames();
            out.writeLong(staged.allocationId().getMostSignificantBits());
            out.writeLong(staged.allocationId().getLeastSignificantBits());
            writeString(out, staged.dataPrefix());
            writeString(out, staged.changelogPrefix());
            var allocation = paimon.nativePhysicalWriteAllocation();
            out.writeBoolean(allocation.isPresent());
            if (allocation.isPresent()) {
                byte[] physical = PaimonPhysicalAllocationCodec.encode(allocation.orElseThrow());
                if (physical.length > MAX_ALLOCATION_BYTES) {
                    throw new IllegalArgumentException("Physical allocation exceeds limit");
                }
                out.writeInt(physical.length);
                out.write(physical);
            }
            var authoritative = paimon.authoritativeAppend();
            out.writeBoolean(authoritative.isPresent());
            if (authoritative.isPresent()) writeAppend(out, authoritative.orElseThrow());
            out.flush();
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("In-memory Paimon handle encoding failed", impossible);
        }
    }

    @Override
    public ConnectorOutputTableHandle deserialize(int version, byte[] payload) {
        if (version != VERSION) {
            throw new IllegalArgumentException("Unsupported Paimon output handle version: " + version);
        }
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
            PaimonOutputTableHandle handle = new PaimonOutputTableHandle(
                    readString(in), readString(in), readString(in), readString(in), readString(in),
                    readString(in),
                    new PaimonOutputTableHandle.Layout(readList(in), readList(in)),
                    new PaimonOutputTableHandle.WriteSemantics(
                            readMap(in), readString(in), in.readLong(),
                            new PaimonOutputTableHandle.StagedFileNames(
                                    new UUID(in.readLong(), in.readLong()), readString(in), readString(in)),
                            Optional.empty(), Optional.empty()));
            if (in.readBoolean()) {
                int length = in.readInt();
                if (length < 1 || length > MAX_ALLOCATION_BYTES || length > in.available()) {
                    throw new IllegalArgumentException("Invalid persisted physical allocation length");
                }
                handle = handle.withPhysicalAllocation(
                        PaimonPhysicalAllocationCodec.decode(in.readNBytes(length), handle));
            }
            if (in.readBoolean()) {
                handle = new PaimonOutputTableHandle(handle.schemaName(), handle.tableName(),
                        handle.tableLocation(), handle.tableUuid(), handle.schemaFingerprint(), handle.rowTypeJson(),
                        handle.layout(), new PaimonOutputTableHandle.WriteSemantics(handle.overwritePartition(),
                                handle.mode(), handle.baseSnapshotId(), handle.stagedFileNames(),
                                handle.nativePhysicalWriteAllocation(), Optional.of(readAppend(in))));
            }
            if (in.available() != 0) {
                throw new IllegalArgumentException("Trailing bytes in Paimon output handle");
            }
            return requireHandle(handle);
        } catch (IOException failure) {
            throw new IllegalArgumentException("Malformed Paimon output handle", failure);
        }
    }

    /** Encode one immutable SDK-owned selection; credentials and physical member lists never enter this handle. */
    private static void writeAppend(DataOutputStream out, PaimonAppendSelection append) throws IOException {
        var root = append.root();
        var deployment = root.deployment();
        writeString(out, deployment.catalog());
        writeString(out, deployment.incarnation());
        out.writeLong(deployment.revision());
        writeString(out, root.tenant());
        writeUuid(out, root.tableUuid());
        writeString(out, root.branch());
        writeString(out, root.schema());
        writeString(out, root.table());
        writeString(out, root.scope().namespaceId());
        writeString(out, root.scope().tableRoot());
        out.writeLong(root.schemaId());
        writeString(out, root.schemaFingerprint());
        writeUuid(out, append.revision());
        out.writeLong(append.snapshot());
        var seed = append.seed();
        writeString(out, seed.objectUri());
        writeString(out, seed.json());
        writeString(out, seed.sha256());
        if (append.parent().isPresent()) {
            var parent = append.parent().orElseThrow();
            out.writeLong(parent.root().schemaId());
            writeString(out, parent.root().schemaFingerprint());
            writeString(out, append.parentSeedSha256());
            writeString(out, parent.fingerprint());
            writeString(out, parent.requestSha256());
            writeString(out, parent.membershipSha256());
            out.writeLong(parent.memberCount());
        }
    }

    private static PaimonAppendSelection readAppend(DataInputStream in) throws IOException {
        var deployment = new SourceCatalogDeployment(readString(in), readString(in), in.readLong());
        var root = new PaimonRetainedPublication.Root(deployment, readString(in), readUuid(in), readString(in),
                readString(in), readString(in), new CatalogObjectMembership.Scope(readString(in), readString(in)),
                in.readLong(), readString(in));
        var revision = readUuid(in);
        long snapshot = in.readLong();
        var seed = new PaimonInitialSchema(root.schemaFingerprint(), readString(in),
                readString(in, PaimonInitialSchema.MAX_BYTES), readString(in));
        Optional<PaimonRetainedPublication> parent = Optional.empty();
        String parentSeed = seed.sha256();
        if (snapshot > 0) {
            var original = new PaimonRetainedPublication.Root(root.deployment(), root.tenant(), root.tableUuid(),
                    root.branch(), root.schema(), root.table(), root.scope(), in.readLong(), readString(in));
            parentSeed = readString(in);
            parent = Optional.of(new PaimonRetainedPublication(original, revision, snapshot, readString(in),
                    readString(in), readString(in), in.readLong()));
        }
        return new PaimonAppendSelection(root, revision, snapshot, seed, parent, parentSeed);
    }

    private static void writeUuid(DataOutputStream out, UUID value) throws IOException {
        out.writeLong(value.getMostSignificantBits());
        out.writeLong(value.getLeastSignificantBits());
    }

    private static UUID readUuid(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    @Override
    public List<String> writeColumnNames(ConnectorOutputTableHandle handle) {
        var paimon = requireHandle(handle);
        return List.copyOf(PaimonTableHandleFactory.parseRowType(paimon).getFieldNames());
    }

    private static void writeList(DataOutputStream out, List<String> values) throws IOException {
        requireEntryCount(values.size());
        out.writeInt(values.size());
        for (String value : values) writeString(out, value);
    }

    private static List<String> readList(DataInputStream in) throws IOException {
        int count = readEntryCount(in);
        List<String> result = new ArrayList<>(count);
        for (int i = 0; i < count; i++) result.add(readString(in));
        return List.copyOf(result);
    }

    private static void writeMap(DataOutputStream out, Map<String, String> values) throws IOException {
        requireEntryCount(values.size());
        out.writeInt(values.size());
        for (var entry : new TreeMap<>(values).entrySet()) {
            writeString(out, entry.getKey());
            writeString(out, entry.getValue());
        }
    }

    private static Map<String, String> readMap(DataInputStream in) throws IOException {
        int count = readEntryCount(in);
        Map<String, String> result = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            String previous = result.put(readString(in), readString(in));
            if (previous != null) throw new IllegalArgumentException("Duplicate Paimon partition key");
        }
        return Map.copyOf(result);
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_STRING_BYTES) throw new IllegalArgumentException("Paimon field exceeds limit");
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readString(DataInputStream in) throws IOException {
        return readString(in, MAX_STRING_BYTES);
    }

    private static String readString(DataInputStream in, int maximum) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > maximum || length > in.available()) {
            throw new IllegalArgumentException("Invalid Paimon output handle field length");
        }
        return new String(in.readNBytes(length), StandardCharsets.UTF_8);
    }

    private static int readEntryCount(DataInputStream in) throws IOException {
        int count = in.readInt();
        requireEntryCount(count);
        return count;
    }

    private static void requireEntryCount(int count) {
        if (count < 0 || count > MAX_ENTRIES) throw new IllegalArgumentException("Invalid Paimon entry count");
    }
}
