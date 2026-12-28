package org.pangrova.worker.task.admission;

import org.pangrova.protocol.catalog.IcebergWriteTaskContract.Head;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;

import java.time.Instant;
import java.util.Objects;

/** Exact original control epoch and freshness bound returned by a verified task selection. */
@Internal
public record TaskAdmissionProof(long originalControlEpoch, Instant expiresAt, java.util.Optional<Head> writeHead) {
    public TaskAdmissionProof(long originalControlEpoch, Instant expiresAt) {
        this(originalControlEpoch, expiresAt, java.util.Optional.empty());
    }

    public TaskAdmissionProof {
        Objects.requireNonNull(writeHead, "writeHead");
        if (originalControlEpoch <= 0) {
            throw new IllegalArgumentException("Task admission proof requires a positive original control epoch");
        }
        Objects.requireNonNull(expiresAt, "Task admission proof expiry");
    }

    /** The proof must still cover the local admission instant; an expired selection is unavailable. */
    public void requireFresh() {
        if (!expiresAt.isAfter(Instant.now())) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.UNAVAILABLE,
                    "Original Worker task selection proof expired");
        }
    }
}
