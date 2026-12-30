package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/** An original, completed zero-row APPEND attempt; no provider object or synthetic SDK fragment. */
public final class IcebergEmptyAppendReceipt {
    private static final int MAGIC = 0x50494531;
    private static final int MAX_SEAL = 65_536;
    private static final int SHA_BYTES = 32;
    private final ByteString canonicalSeal;
    private final String allocationSha256;

    private IcebergEmptyAppendReceipt(TaskAdmissionSealRequest seal, String allocationSha256) {
        canonicalSeal = Objects.requireNonNull(seal).toByteString();
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        if (canonicalSeal.size() > MAX_SEAL || !seal.getAttempt().hasWorkerExecutionIdentity()
                || !Sha256Digests.isSha256Hex(allocationSha256)) {
            throw new IllegalArgumentException("Invalid original Iceberg empty APPEND receipt");
        }
        this.allocationSha256 = allocationSha256;
    }

    /** The original sink calls this only after its successful zero-row close and absence of submitted objects. */
    public static IcebergEmptyAppendReceipt issued(IcebergIssuedWrite allocation) {
        return new IcebergEmptyAppendReceipt(allocation.seal(), allocation.allocationSha256());
    }

    /** The immutable original canonical attempt, not a new task identity. */
    public TaskAdmissionSealRequest seal() {
        try {
            return TaskAdmissionSealRequest.parseFrom(canonicalSeal);
        } catch (InvalidProtocolBufferException impossible) {
            throw new IllegalStateException("Owned Iceberg empty APPEND seal is malformed", impossible);
        }
    }

    public void requireOperation(IcebergPublicationOperation operation) {
        if (operation != IcebergPublicationOperation.APPEND) {
            throw new IllegalArgumentException("Zero-row Iceberg receipt applies only to original APPEND");
        }
    }

    /** Verify the exact original admitted task and its immutable allocation. */
    public void requireAllocation(IcebergIssuedWrite allocation) {
        if (allocation.identityPartitions().isPresent()) throw new IllegalArgumentException("Frozen SQL partition rows cannot be empty");
        Objects.requireNonNull(allocation);
        if (!canonicalSeal.equals(allocation.seal().toByteString())
                || !Sha256Digests.equalSha256(allocationSha256, allocation.allocationSha256())) {
            throw new IllegalArgumentException("Empty APPEND differs from the original issued allocation");
        }
    }

    /** Verify the same immutable V156 allocation against the original journal plan. */
    public IcebergIssuedWrite restoreAllocation(CatalogWriteObjectReservation.Plan plan, String handleSha256) {
        var allocation = new IcebergIssuedWrite(canonicalSeal.toByteArray(), plan.deployment(), plan.tenant(),
                plan.schema(), plan.table(), plan.tableUuid(), plan.baseSnapshot(), plan.provider(), plan.scope(),
                handleSha256);
        if (!Sha256Digests.equalSha256(allocationSha256, allocation.allocationSha256())) {
            throw new IllegalArgumentException("Empty APPEND differs from its original issued allocation");
        }
        return allocation;
    }

    /** Distinct bounded opaque metadata; existing PIR1 DATA receipts retain their exact bytes. */
    public byte[] encode() {
        try {
            var bytes = new ByteArrayOutputStream();
            try (var output = new DataOutputStream(bytes)) {
                output.writeInt(MAGIC);
                output.writeInt(canonicalSeal.size());
                canonicalSeal.writeTo(output);
                output.write(HexFormat.of().parseHex(allocationSha256));
            }
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode original Iceberg empty APPEND receipt", impossible);
        }
    }

    public static boolean isEnvelope(byte[] bytes) {
        return SdkWorkerWriteReceipt.isEnvelope(MAGIC, bytes);
    }

    /** Strict canonical round trip; no empty array or legacy empty descriptor is a zero-row proof. */
    public static IcebergEmptyAppendReceipt decode(byte[] bytes) {
        if (!isEnvelope(bytes) || bytes.length > 2 * Integer.BYTES + MAX_SEAL + SHA_BYTES) {
            throw new IllegalArgumentException("Expected original Iceberg empty APPEND receipt");
        }
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            input.readInt();
            int size = input.readInt();
            if (size <= 0 || size > MAX_SEAL) throw new IllegalArgumentException("Invalid empty APPEND seal size");
            var seal = TaskAdmissionSealRequest.parseFrom(input.readNBytes(size));
            var sha = input.readNBytes(SHA_BYTES);
            if (sha.length != SHA_BYTES) throw new IllegalArgumentException("Incomplete empty APPEND allocation");
            var receipt = new IcebergEmptyAppendReceipt(seal, HexFormat.of().formatHex(sha));
            if (input.read() != -1 || !Arrays.equals(bytes, receipt.encode())) {
                throw new IllegalArgumentException("Noncanonical original Iceberg empty APPEND receipt");
            }
            return receipt;
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Malformed original Iceberg empty APPEND receipt", invalid);
        }
    }
}
