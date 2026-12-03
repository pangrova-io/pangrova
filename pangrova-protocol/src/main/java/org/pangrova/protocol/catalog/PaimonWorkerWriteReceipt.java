package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.util.Objects;

/** Opaque original Paimon SDK message and exact provider-origin acknowledgement, independent of PIR1. */
@Internal
public final class PaimonWorkerWriteReceipt {
    private static final int MAGIC = 0x50505231; // PPR1.
    private final SdkWorkerWriteReceipt receipt;

    private PaimonWorkerWriteReceipt(SdkWorkerWriteReceipt receipt) {
        this.receipt = Objects.requireNonNull(receipt);
    }

    /** The actual SDK message is parsed and validated by the Paimon format owner. */
    public static PaimonWorkerWriteReceipt issued(PaimonIssuedWrite allocation,
            CatalogObjectMembership.ExactReceipt object, byte[] sdkFragment) {
        var result = new PaimonWorkerWriteReceipt(new SdkWorkerWriteReceipt(MAGIC, allocation.seal(),
                allocation.allocationSha256(), object, sdkFragment));
        result.requireAllocation(allocation);
        return result;
    }

    public TaskAdmissionSealRequest seal() { return receipt.seal(); }
    public String allocationSha256() { return receipt.allocationSha256(); }
    public CatalogObjectMembership.ExactReceipt object() { return receipt.object(); }
    public byte[] sdkFragment() { return receipt.sdkFragment(); }

    /** Reconstruct only from the locked original plan and pre-issued URI; V156 verifies the exact allocation. */
    public PaimonIssuedWrite restoreAllocation(PaimonStagedObject.Plan plan, String originalHandle) {
        String fixed = plan.root().scope().tableRoot() + "/bucket-0/";
        String suffix = java.util.HexFormat.of().formatHex(
                seal().getCanonicalRequestChecksum().getDigest().toByteArray()) + ".parquet";
        String uri = object().uri();
        if (!uri.startsWith(fixed) || !uri.endsWith(suffix) || uri.length() <= fixed.length() + suffix.length()) {
            throw new IllegalArgumentException("Paimon receipt is not an exact ordinary issued file");
        }
        var allocation = new PaimonIssuedWrite(receipt.canonicalSeal(), plan.root(), plan.parentRevision(),
                plan.parentSnapshot() == 0 ? -1 : plan.parentSnapshot(), originalHandle,
                uri.substring(fixed.length(), uri.length() - suffix.length()));
        requireAllocation(allocation);
        return allocation;
    }

    public void requireAllocation(PaimonIssuedWrite allocation) { receipt.requireAllocation(allocation); }
    public byte[] encode() { return receipt.encode(); }
    public static boolean isEnvelope(byte[] bytes) { return SdkWorkerWriteReceipt.isEnvelope(MAGIC, bytes); }
    public static PaimonWorkerWriteReceipt decode(byte[] bytes) {
        return new PaimonWorkerWriteReceipt(SdkWorkerWriteReceipt.decode(MAGIC, bytes));
    }
}
