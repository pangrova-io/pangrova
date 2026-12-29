package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

import java.util.Objects;

/** Format-owned original allocation plus every immutable source dependency admitted before transport. */
@Internal
public sealed interface OriginalSdkWriteAdmission {
    OriginalSdkWriteIssuance allocation();

    /** Paimon task/parent ownership is common; only its format knows which issued output shape it owns. */
    sealed interface PaimonAppend extends OriginalSdkWriteAdmission {
        PaimonAppendSelection selection();
        PaimonIssuedWrite original();

        /** Validate the Worker against the immutable original SDK allocation, including the empty-write envelope. */
        default void requireReceipt(byte[] metadata) {
            if (metadata == null || metadata.length == 0) {
                throw new IllegalArgumentException("Missing selected Paimon write receipt");
            }
            if (PaimonEmptyAppendReceipt.isEnvelope(metadata)) {
                var expected = this instanceof OriginalSdkWriteAdmission.PaimonFixed fixed
                        ? PaimonEmptyAppendReceipt.issued(fixed.allocation())
                        : PaimonEmptyAppendReceipt.issued(original());
                if (!java.util.Arrays.equals(metadata, expected.encode())) {
                    throw new IllegalArgumentException("Empty Paimon receipt differs from its original allocation");
                }
            } else if (this instanceof OriginalSdkWriteAdmission.PaimonFixed fixed) {
                PaimonFixedWorkerWriteReceipt.decode(metadata).requireAllocation(fixed.allocation());
            } else {
                PaimonWorkerWriteReceipt.decode(metadata).requireAllocation(original());
            }
        }

        void requireOriginal(PaimonTaskReadAccess authority);
        PaimonAcceptedRequest parent(PaimonTaskReadAccess authority);
        java.util.List<CatalogObjectMembership.Receipt> members(PaimonTaskReadAccess authority, long start, int limit);
    }

    /** Iceberg exact original file allocation; selected retained-file dependencies are not inferred. */
    record Iceberg(IcebergIssuedWrite allocation) implements OriginalSdkWriteAdmission {
        public Iceberg { Objects.requireNonNull(allocation); }
    }

    /** One original Iceberg RowDelta task, independently allocated before the same CDC dispatch. */
    record IcebergCdc(IcebergCdcIssuedWrite allocation) implements OriginalSdkWriteAdmission {
        public IcebergCdc { Objects.requireNonNull(allocation); }
    }

    /** Exact fixed multi-output authority and retained parent, independently bound to the same original SDK seed. */
    record PaimonFixed(PaimonFixedIssuedOutputs allocation,
            PaimonAppendSelection selection) implements PaimonAppend {
        @Override public PaimonIssuedWrite original() { return allocation.original(); }
        @Override public void requireOriginal(PaimonTaskReadAccess authority) { authority.requireOriginal(this); }
        @Override public PaimonAcceptedRequest parent(PaimonTaskReadAccess authority) { return authority.taskParent(this); }
        @Override public java.util.List<CatalogObjectMembership.Receipt> members(PaimonTaskReadAccess authority,
                long start, int limit) { return authority.taskMembers(this, start, limit); }

        public PaimonFixed {
            Objects.requireNonNull(allocation);
            Objects.requireNonNull(selection);
            var original = allocation.original();
            if (!selection.root().equals(original.root()) || !selection.revision().equals(original.parentRevision())
                    || selection.workerBaseSnapshot() != original.baseSnapshot()
                    || !selection.seed().sha256().equals(allocation.seedSha256())) {
                throw new IllegalArgumentException(
                        "Fixed Paimon output set differs from its original source selection");
            }
        }
    }

    /** The exact Paimon SDK parent from the same immutable output handle (empty only for first append). */
    record Paimon(PaimonIssuedWrite allocation, PaimonAppendSelection selection) implements PaimonAppend {
        @Override public PaimonIssuedWrite original() { return allocation; }
        @Override public void requireOriginal(PaimonTaskReadAccess authority) { authority.requireOriginal(this); }
        @Override public PaimonAcceptedRequest parent(PaimonTaskReadAccess authority) { return authority.taskParent(this); }
        @Override public java.util.List<CatalogObjectMembership.Receipt> members(PaimonTaskReadAccess authority,
                long start, int limit) { return authority.taskMembers(this, start, limit); }

        public Paimon {
            Objects.requireNonNull(allocation);
            Objects.requireNonNull(selection);
            if (!selection.root().equals(allocation.root()) || !selection.revision().equals(allocation.parentRevision())
                    || selection.workerBaseSnapshot() != allocation.baseSnapshot()) {
                throw new IllegalArgumentException(
                        "Original Paimon allocation differs from its exact source selection");
            }
        }
    }
}
