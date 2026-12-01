package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.IcebergCatalogPublication.Operation;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/**
 * V1 opaque commit metadata envelope: existing canonical task seal, original provider ACK, exact SDK
 * DataFile fragment and content digest. Legacy Iceberg JSON-only readers reject its binary prefix.
 */
public final class IcebergWorkerWriteReceipt {
    private static final int MAGIC = 0x50495231; // PIR1, independent from the old JSON content.
    private static final int MAX_SEAL_BYTES = 65_536;
    private static final int MAX_URI_BYTES = 8192;
    private static final int MAX_REVISION_BYTES = 16_384;
    private static final int MAX_FRAGMENT_BYTES = 1024 * 1024;
    private static final int SHA_BYTES = 32;
    private static final int MAX_ENVELOPE = 2 * 1024 * 1024;

    private final byte[] canonicalSeal;
    private final String allocationSha256;
    private final CatalogObjectMembership.ExactReceipt object;
    private final byte[] sdkFragment;

    private IcebergWorkerWriteReceipt(TaskAdmissionSealRequest seal, String allocationSha256,
            CatalogObjectMembership.ExactReceipt object, byte[] sdkFragment) {
        this.canonicalSeal = Objects.requireNonNull(seal).toByteArray();
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        if (canonicalSeal.length > MAX_SEAL_BYTES || !seal.getAttempt().hasWorkerExecutionIdentity()
                || !Sha256Digests.isSha256Hex(allocationSha256)
                || sdkFragment.length == 0 || sdkFragment.length > MAX_FRAGMENT_BYTES
                || (sdkFragment[0] != '[' && sdkFragment[0] != '{')) {
            throw new IllegalArgumentException("Not a qualified original Iceberg worker write receipt");
        }
        this.allocationSha256 = allocationSha256;
        this.object = Objects.requireNonNull(object);
        this.sdkFragment = sdkFragment.clone();
    }

    /** Actual Worker adapter only; the exact original version comes from the provider response. */
    public static IcebergWorkerWriteReceipt issued(IcebergIssuedWrite allocation,
            CatalogObjectMembership.ExactReceipt object, byte[] sdkFragment, Operation operation) {
        var receipt = new IcebergWorkerWriteReceipt(allocation.seal(), allocation.allocationSha256(),
                object, sdkFragment);
        receipt.requireAllocation(allocation);
        receipt.requireOperation(operation);
        return receipt;
    }

    /** Returns a fresh parsed seal from the immutable owned canonical bytes. */
    public TaskAdmissionSealRequest seal() {
        try {
            return TaskAdmissionSealRequest.parseFrom(canonicalSeal);
        } catch (InvalidProtocolBufferException impossible) {
            throw new IllegalStateException("Owned canonical Worker seal is malformed", impossible);
        }
    }
    public String allocationSha256() { return allocationSha256; }
    public CatalogObjectMembership.ExactReceipt object() { return object; }
    public byte[] sdkFragment() { return sdkFragment.clone(); }

    /** The original journal mode selects the existing SDK fragment shape, not a caller mode or a new wire field. */
    public void requireOperation(Operation operation) {
        int expected = switch (Objects.requireNonNull(operation)) {
            case APPEND -> '[';
            case WHOLE_TABLE_OVERWRITE -> '{';
        };
        if (sdkFragment[0] != expected) {
            throw new IllegalArgumentException("Iceberg Worker fragment differs from its original write operation");
        }
    }

    /** Restores and verifies the original allocation against the authoritative catalog write plan. */
    public IcebergIssuedWrite restoreAllocation(CatalogWriteObjectReservation.Plan plan,
            String originalOutputHandleSha256) {
        var allocation = new IcebergIssuedWrite(canonicalSeal, plan.deployment(), plan.tenant(), plan.schema(),
                plan.table(), plan.tableUuid(), plan.baseSnapshot(), plan.provider(), plan.scope(),
                originalOutputHandleSha256);
        requireAllocation(allocation);
        return allocation;
    }

    /** Rechecks the exact durable allocation before any receipt can be adopted. */
    public void requireAllocation(IcebergIssuedWrite allocation) {
        object.toMembershipReceipt(allocation.scope());
        if (!Arrays.equals(canonicalSeal, allocation.canonicalSeal()) || !allocation.uri().equals(object.uri())
                || object.revision().provider() != allocation.provider()
                || !Sha256Digests.equalSha256(allocationSha256, allocation.allocationSha256())) {
            throw new IllegalArgumentException("Iceberg original Worker receipt differs from its issued object");
        }
    }

    /** New versioned opaque format; no canonical proto descriptor or old fragment digest change. */
    public byte[] encode() {
        try {
            var bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                out.writeInt(MAGIC);
                field(out, canonicalSeal, MAX_SEAL_BYTES);
                out.write(HexFormat.of().parseHex(allocationSha256));
                field(out, object.uri().getBytes(StandardCharsets.UTF_8), MAX_URI_BYTES);
                field(out, ObjectRevisionCodec.encode(object.revision()).toByteArray(), MAX_REVISION_BYTES);
                out.write(HexFormat.of().parseHex(object.sha256()));
                field(out, sdkFragment, MAX_FRAGMENT_BYTES);
            }
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode original Worker receipt", impossible);
        }
    }

    public static boolean isEnvelope(byte[] bytes) {
        return bytes != null && bytes.length >= Integer.BYTES
                && java.nio.ByteBuffer.wrap(bytes, 0, Integer.BYTES).getInt() == MAGIC;
    }

    /** Strict bounded decoding and byte-for-byte canonical round trip, no ambiguous fallback to legacy JSON. */
    public static IcebergWorkerWriteReceipt decode(byte[] bytes) {
        if (bytes == null || bytes.length > MAX_ENVELOPE || !isEnvelope(bytes)) {
            throw new IllegalArgumentException("Not an original Iceberg worker receipt envelope");
        }
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            input.readInt();
            var seal = TaskAdmissionSealRequest.parseFrom(field(input, MAX_SEAL_BYTES));
            String allocation = hex(input.readNBytes(SHA_BYTES));
            byte[] uriBytes = field(input, MAX_URI_BYTES);
            String uri = new String(uriBytes, StandardCharsets.UTF_8);
            if (!Arrays.equals(uriBytes, uri.getBytes(StandardCharsets.UTF_8))) {
                throw new IllegalArgumentException("Noncanonical original object URI");
            }
            ExactObjectRevision revision = ObjectRevisionCodec.decode(
                    ExactObjectRevisionRef.parseFrom(field(input, MAX_REVISION_BYTES)));
            String hash = hex(input.readNBytes(SHA_BYTES));
            byte[] fragment = field(input, MAX_FRAGMENT_BYTES);
            var receipt = new IcebergWorkerWriteReceipt(seal, allocation,
                    new CatalogObjectMembership.ExactReceipt(uri, revision, hash), fragment);
            if (input.read() != -1 || !Arrays.equals(bytes, receipt.encode())) {
                throw new IllegalArgumentException("Noncanonical original Iceberg worker receipt");
            }
            return receipt;
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed original Iceberg worker receipt", invalid);
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Incomplete original Iceberg worker receipt", malformed);
        }
    }

    private static void field(DataOutputStream out, byte[] bytes, int maximum) throws IOException {
        if (bytes.length == 0 || bytes.length > maximum) throw new IOException("Worker receipt field exceeds bound");
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] field(DataInputStream input, int maximum) throws IOException {
        int length = input.readInt();
        if (length <= 0 || length > maximum) throw new IOException("Worker receipt field exceeds bound");
        byte[] bytes = input.readNBytes(length);
        if (bytes.length != length) throw new IOException("Incomplete Worker receipt field");
        return bytes;
    }

    private static String hex(byte[] value) {
        if (value.length != SHA_BYTES) throw new IllegalArgumentException("Incomplete Worker receipt digest");
        return HexFormat.of().formatHex(value);
    }
}
