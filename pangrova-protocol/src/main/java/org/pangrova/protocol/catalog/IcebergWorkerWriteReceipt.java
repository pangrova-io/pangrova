package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.util.Objects;

/** Original Iceberg Worker receipt. PIR1 bytes remain the existing exact opaque write metadata. */
public final class IcebergWorkerWriteReceipt {
    private static final int MAGIC = 0x50495231;
    private final SdkWorkerWriteReceipt receipt;

    private IcebergWorkerWriteReceipt(SdkWorkerWriteReceipt receipt) {
        this.receipt = Objects.requireNonNull(receipt);
        byte[] fragment = receipt.sdkFragment();
        if (fragment[0] != '[' && fragment[0] != '{') {
            throw new IllegalArgumentException("Not a qualified original Iceberg worker write receipt");
        }
    }

    /** Actual Worker SDK adapter; exact physical version comes from the provider response. */
    public static IcebergWorkerWriteReceipt issued(IcebergIssuedWrite allocation,
            CatalogObjectMembership.ExactReceipt object, byte[] sdkFragment, IcebergPublicationOperation operation) {
        var receipt = new IcebergWorkerWriteReceipt(new SdkWorkerWriteReceipt(MAGIC, allocation.seal(),
                allocation.allocationSha256(), object, sdkFragment));
        receipt.requireAllocation(allocation);
        receipt.requireOperation(operation);
        return receipt;
    }

    public TaskAdmissionSealRequest seal() { return receipt.seal(); }
    public String allocationSha256() { return receipt.allocationSha256(); }
    public CatalogObjectMembership.ExactReceipt object() { return receipt.object(); }
    public byte[] sdkFragment() { return receipt.sdkFragment(); }

    /** Original journal mode must match the enclosed SDK fragment shape. */
    public void requireOperation(IcebergPublicationOperation operation) {
        int expected = switch (Objects.requireNonNull(operation)) {
            case APPEND -> '[';
            case WHOLE_TABLE_OVERWRITE -> '{';
        };
        if (sdkFragment()[0] != expected) {
            throw new IllegalArgumentException("Iceberg Worker fragment differs from its original write operation");
        }
    }

    /** Restores original allocation against the authoritative catalog write plan. */
    public IcebergIssuedWrite restoreAllocation(CatalogWriteObjectReservation.Plan plan,
            String originalOutputHandleSha256) {
        var allocation = new IcebergIssuedWrite(receipt.canonicalSeal(), plan.deployment(), plan.tenant(),
                plan.schema(), plan.table(), plan.tableUuid(), plan.baseSnapshot(), plan.provider(), plan.scope(),
                originalOutputHandleSha256);
        requireAllocation(allocation);
        return allocation;
    }

    public void requireAllocation(IcebergIssuedWrite allocation) {
        if (allocation.identityPartitions().isPresent()) throw new IllegalArgumentException("Incomplete partition winner");
        receipt.requireAllocation(allocation);
    }
    public byte[] encode() { return receipt.encode(); }
    public static boolean isEnvelope(byte[] bytes) { return SdkWorkerWriteReceipt.isEnvelope(MAGIC, bytes); }

    public static IcebergWorkerWriteReceipt decode(byte[] bytes) {
        return new IcebergWorkerWriteReceipt(SdkWorkerWriteReceipt.decode(MAGIC, bytes));
    }
}
