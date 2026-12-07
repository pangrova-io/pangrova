package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

import java.util.Objects;

/** Format-owned original allocation plus every immutable source dependency admitted before transport. */
@Internal
public sealed interface OriginalSdkWriteAdmission {
    OriginalSdkWriteIssuance allocation();

    /** Iceberg exact original file allocation; selected retained-file dependencies are not inferred. */
    record Iceberg(IcebergIssuedWrite allocation) implements OriginalSdkWriteAdmission {
        public Iceberg { Objects.requireNonNull(allocation); }
    }

    /** Exact fixed multi-output authority and retained parent, independently bound to the same original SDK seed. */
    record PaimonFixed(PaimonFixedIssuedOutputs allocation,
            PaimonAppendSelection selection) implements OriginalSdkWriteAdmission {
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
    record Paimon(PaimonIssuedWrite allocation, PaimonAppendSelection selection) implements OriginalSdkWriteAdmission {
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
