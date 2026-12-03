package org.pangrova.common.file;

import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Objects;

/**
 * Actual exact-version absence observed by a qualified filesystem provider.
 * The original content checksum identifies the authorized bytes, not a new
 * observation in the already-absent case. This receipt is no authority to
 * retire a revision, to delete a different key, or to infer reader drain.
 */
@Experimental
public record ExactObjectReclaimEvidence(ExactObjectRevision revision, String checksumSha256,
        ExactObjectReclaimObservation observation, ExactObjectAbsenceReason absenceReason) {
    public ExactObjectReclaimEvidence {
        Objects.requireNonNull(revision, "revision");
        Objects.requireNonNull(observation, "observation");
        Objects.requireNonNull(absenceReason, "absenceReason");
        if (!Sha256Digests.isSha256Hex(checksumSha256)) {
            throw new IllegalArgumentException("Exact absence requires the original byte receipt");
        }
    }


}
