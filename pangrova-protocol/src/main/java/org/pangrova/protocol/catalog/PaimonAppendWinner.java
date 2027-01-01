package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;

/** The elected APPEND receipt includes the original SDK message as well as its exact output allocation. */
@Internal
public final class PaimonAppendWinner {
    public static final int MAX_ELECTED = 16;
    private final String allocation;
    private final String receipt;
    private final String seed;

    private PaimonAppendWinner(OriginalSdkWriteIssuance issuance, String seed, byte[] metadata) {
        this.seed = seed;
        allocation = issuance.allocationSha256();
        receipt = Sha256Digests.sha256Hex(metadata);
    }

    public static PaimonAppendWinner elected(OriginalSdkWriteAdmission.PaimonAppend selected, byte[] metadata) {
        selected.requireReceipt(metadata);
        return new PaimonAppendWinner(selected.allocation(), selected.selection().seed().sha256(), metadata);
    }

    /** Reconstruct from the durable fragment independently of the live task or catalog cache. */
    public static OriginalSdkWriteIssuance restore(PaimonStagedObject.Plan plan, String handleSha256,
            String seedSha256, byte[] metadata) {
        if (metadata == null || metadata.length == 0 || !Sha256Digests.isSha256Hex(seedSha256)) {
            throw new IllegalArgumentException("Missing original Paimon INSERT receipt or schema digest");
        }
        PaimonFixedIssuedOutputs fixed;
        if (PaimonEmptyAppendReceipt.isEnvelope(metadata)) {
            var empty = PaimonEmptyAppendReceipt.decode(metadata);
            if (!empty.fixed()) return empty.restoreSingle(plan, handleSha256);
            fixed = empty.restoreFixed(plan, handleSha256);
        } else if (PaimonWorkerWriteReceipt.isEnvelope(metadata)) {
            return PaimonWorkerWriteReceipt.decode(metadata).restoreAllocation(plan, handleSha256);
        } else {
            fixed = PaimonFixedWorkerWriteReceipt.decode(metadata).restoreAllocation(plan, handleSha256);
        }
        if (!fixed.seedSha256().equals(seedSha256)
                || fixed.mode() != PaimonFixedWriteMode.APPEND
                && fixed.mode() != PaimonFixedWriteMode.PRIMARY_KEY_INSERT) {
            throw new IllegalArgumentException("Paimon INSERT receipt has a different seed or write mode");
        }
        return fixed;
    }

    /**
     * Unlike the source-free INSERT path, a DELETE/MERGE can only have one fixed writer on a
     * positive original snapshot. Even a zero-effect mutation has a typed fixed receipt; an empty
     * INSERT envelope must not be reinterpreted as that original.
     */
    public static PaimonFixedIssuedOutputs restoreMutation(PaimonStagedObject.Plan plan, String handleSha256,
            String seedSha256, PaimonMutationActions actions, byte[] metadata) {
        if (actions == null || plan.parentSnapshot() <= 0 || !Sha256Digests.isSha256Hex(seedSha256)
                || metadata == null || !PaimonFixedWorkerWriteReceipt.isEnvelope(metadata)) {
            throw new IllegalArgumentException("Missing original fixed-PK parent or mutation receipt");
        }
        var receipt = PaimonFixedWorkerWriteReceipt.decode(metadata);
        if (receipt.mode() != actions.mode() || !seedSha256.equals(receipt.seedSha256())) {
            throw new IllegalArgumentException("Fixed-PK mutation receipt differs from its SQL mode or original seed");
        }
        var issued = receipt.restoreAllocation(plan, handleSha256);
        if (!issued.requiresExclusiveWriter()) throw new IllegalArgumentException("Mutation writer was not exclusive");
        return issued;
    }

    /** Allow an identical replay while rejecting replacement of the result after election. */
    public void requireSame(PaimonAppendWinner other) {
        if (other == null || !allocation.equals(other.allocation) || !receipt.equals(other.receipt)
                || !seed.equals(other.seed)) {
            throw new SecurityException("Paimon INSERT changed the elected Worker output");
        }
    }

    /** Recheck the exact elected attempt, original seed, handle and SDK message before reserving redo. */
    public OriginalSdkWriteIssuance requireJournal(PaimonStagedObject.Plan plan, byte[] outputBinding,
            String seedSha256, byte[] metadata) {
        var handle = OriginalSdkWriteIssuance.originalOutputHandleSha256(outputBinding);
        var restored = restore(plan, handle, seedSha256, metadata);
        requireRestored(restored, seedSha256, metadata);
        return restored;
    }

    /** Accept only the exact allocation and opaque SDK bytes originally elected for the same immutable seed. */
    public void requireRestored(OriginalSdkWriteIssuance restored, String seedSha256, byte[] metadata) {
        requireSame(new PaimonAppendWinner(restored, seedSha256, metadata));
    }
}
