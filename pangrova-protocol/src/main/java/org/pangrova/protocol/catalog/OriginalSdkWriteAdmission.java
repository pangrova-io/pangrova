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
