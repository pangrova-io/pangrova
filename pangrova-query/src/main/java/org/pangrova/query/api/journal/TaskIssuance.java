package org.pangrova.query.api.journal;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;

import java.util.Arrays;
import java.util.Objects;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Exact Worker control address, issuing fence and canonical binary admission seal for one attempt. */
@Experimental
public record TaskIssuance(String workerHost, int workerHttpPort, String ownerIncarnation,
        long fencingToken, byte[] admissionSeal, PhysicalWriteIssuance physicalWrite,
        ManagedSourceReadSet managedSourceReads, DrainIdentity drainIdentity) {
    private static final int MAX_SEAL_BYTES = 65_536;
    private static final int MAX_TCP_PORT = 65_535;

    public TaskIssuance(String workerHost, int workerHttpPort, String ownerIncarnation,
            long fencingToken, byte[] admissionSeal) {
        this(workerHost, workerHttpPort, ownerIncarnation, fencingToken, admissionSeal, null, null, null);
    }

    public TaskIssuance(String workerHost, int workerHttpPort, String ownerIncarnation,
            long fencingToken, byte[] admissionSeal, PhysicalWriteIssuance physicalWrite) {
        this(workerHost, workerHttpPort, ownerIncarnation, fencingToken, admissionSeal, physicalWrite, null, null);
    }

    public TaskIssuance(String workerHost, int workerHttpPort, String ownerIncarnation,
            long fencingToken, byte[] admissionSeal, PhysicalWriteIssuance physicalWrite,
            ManagedSourceReadSet managedSourceReads) {
        this(workerHost, workerHttpPort, ownerIncarnation, fencingToken, admissionSeal, physicalWrite,
                managedSourceReads, null);
    }

    /** Original canonical task-attempt identity and actual remote exchange use; null for legacy issuances. */
    public record DrainIdentity(String attemptSha256, boolean remoteShuffle) {
        public DrainIdentity {
            if (!Sha256Digests.isSha256Hex(attemptSha256)) {
                throw new IllegalArgumentException("Invalid canonical task drain identity");
            }
        }
    }

    public TaskIssuance {
        requireText(workerHost, "workerHost");
        requireText(ownerIncarnation, "ownerIncarnation");
        Objects.requireNonNull(admissionSeal, "admissionSeal");
        if (workerHttpPort <= 0 || workerHttpPort > MAX_TCP_PORT || fencingToken <= 0
                || admissionSeal.length == 0 || admissionSeal.length > MAX_SEAL_BYTES) {
            throw new IllegalArgumentException("Invalid durable task issuance");
        }
        admissionSeal = admissionSeal.clone();
    }

    @Override public byte[] admissionSeal() { return admissionSeal.clone(); }

    @Override
    public boolean equals(Object other) {
        return other == this || other instanceof TaskIssuance issuance
                && workerHttpPort == issuance.workerHttpPort && fencingToken == issuance.fencingToken
                && workerHost.equals(issuance.workerHost) && ownerIncarnation.equals(issuance.ownerIncarnation)
                && Arrays.equals(admissionSeal, issuance.admissionSeal)
                && Objects.equals(physicalWrite, issuance.physicalWrite)
                && Objects.equals(managedSourceReads, issuance.managedSourceReads)
                && Objects.equals(drainIdentity, issuance.drainIdentity);
    }

    @Override
    public int hashCode() {
        return 31 * Objects.hash(workerHost, workerHttpPort, ownerIncarnation, fencingToken,
                physicalWrite, managedSourceReads, drainIdentity)
                + Arrays.hashCode(admissionSeal);
    }
}
