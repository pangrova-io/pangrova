package org.pangrova.connector.api.commit;

import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.common.api.annotation.Experimental;

import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication;

import java.util.Objects;
import java.util.function.BooleanSupplier;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Durable identity and optional local publication authority for one distributed catalog commit.
 *
 * <p>The same instance values must be used for the first catalog attempt and every recovery
 * attempt. Connectors use {@code commitFingerprint} as an externally persisted idempotency marker;
 * {@code baseSnapshotId} is the table snapshot captured when the write began, never a snapshot
 * looked up during recovery. The live publication claim is bound separately by the current
 * owner and carries no persisted identity.</p>
 */
@Experimental
public record DistributedWriteCommitContext(
        String executionId,
        String tenantId,
        long baseSnapshotId,
        byte[] writeOutputBinding,
        String commitFingerprint,
        String principal,
        org.pangrova.connector.api.commit.WriteAuthorizationReceipt authorizationReceipt,
        org.pangrova.common.file.CopyFileCommitClaim copyFile,
        CdcSourceCommitIdentity cdcSource,
        BooleanSupplier publicationClaim,
        Publication publication) {

    /** The live publication claim is independent of the persisted commit identity. */
    public DistributedWriteCommitContext(String executionId, String tenantId, long baseSnapshotId,
            byte[] writeOutputBinding, String commitFingerprint, String principal,
            WriteAuthorizationReceipt authorizationReceipt, org.pangrova.common.file.CopyFileCommitClaim copyFile,
            CdcSourceCommitIdentity cdcSource, BooleanSupplier publicationClaim) {
        this(executionId, tenantId, baseSnapshotId, writeOutputBinding, commitFingerprint, principal,
                authorizationReceipt, copyFile, cdcSource, publicationClaim, null);
    }

    /** Binds evidence for the current invocation after checking its original writer and fingerprint. */
    public DistributedWriteCommitContext withPublication(Publication evidence) {
        if (publication != null) throw new IllegalStateException("Publication already bound");
        Objects.requireNonNull(evidence).requireCommit(this);
        return new DistributedWriteCommitContext(executionId, tenantId, baseSnapshotId, writeOutputBinding,
                commitFingerprint, principal, authorizationReceipt, copyFile, cdcSource, publicationClaim, evidence);
    }

    /** Creates a non-CDC distributed commit context. */
    public DistributedWriteCommitContext(
            String executionId,
            String tenantId,
            long baseSnapshotId,
            byte[] writeOutputBinding,
            String commitFingerprint,
            String principal,
            WriteAuthorizationReceipt authorizationReceipt,
            org.pangrova.common.file.CopyFileCommitClaim copyFile) {
        this(executionId, tenantId, baseSnapshotId, writeOutputBinding, commitFingerprint,
                principal, authorizationReceipt, copyFile, null, null);
    }

    /** Creates the immutable durable identity before a coordinator binds its live publication claim. */
    public DistributedWriteCommitContext(String executionId, String tenantId, long baseSnapshotId,
            byte[] writeOutputBinding, String commitFingerprint, String principal,
            WriteAuthorizationReceipt authorizationReceipt,
            org.pangrova.common.file.CopyFileCommitClaim copyFile, CdcSourceCommitIdentity cdcSource) {
        this(executionId, tenantId, baseSnapshotId, writeOutputBinding, commitFingerprint,
                principal, authorizationReceipt, copyFile, cdcSource, null);
    }

    /** Requires the current owner to persist the unique start before invoking an external publisher. */
    public boolean tryBeginPublication() {
        if (publicationClaim == null) {
            throw new IllegalStateException("External publication requires its live journal claim");
        }
        return publicationClaim.getAsBoolean();
    }

    public DistributedWriteCommitContext {
        requireText(executionId, "executionId");
        requireText(tenantId, "tenantId");
        requireText(principal, "principal");
        Objects.requireNonNull(authorizationReceipt, "authorizationReceipt");
        if (baseSnapshotId < -1) {
            throw new IllegalArgumentException("baseSnapshotId must be -1 or non-negative");
        }
        writeOutputBinding = Objects.requireNonNull(
                writeOutputBinding, "writeOutputBinding must not be null").clone();
        if (writeOutputBinding.length == 0) {
            throw new IllegalArgumentException("writeOutputBinding must not be empty");
        }
        Objects.requireNonNull(commitFingerprint, "commitFingerprint must not be null");
        if (!Sha256Digests.isSha256Hex(commitFingerprint)) {
            throw new IllegalArgumentException(
                    "commitFingerprint must be a lowercase SHA-256 hex digest");
        }
    }

    @Override
    public byte[] writeOutputBinding() {
        return writeOutputBinding.clone();
    }
}
