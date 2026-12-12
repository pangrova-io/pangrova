package org.pangrova.connector.api.metadata;

import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.common.api.annotation.Experimental;
import java.util.Optional;

/** Durable immutable candidate allocation; the address is known even if its preparation acknowledgement is lost. */
@Experimental
public record SourcePublicationReservation(SourceTableState base, String executionId,
        String fingerprint, String manifestRelativePath, Optional<AcceptedSourceSnapshot> baseSnapshot,
        String exactRevisionScopeSha256, int receiptProtocol) {
    public static final int LEGACY = 0;
    public static final int EXACT_REVISION_V2 = 2;
    public static final int WINNER_CHECKSUM_V3 = 3;

    public SourcePublicationReservation(SourceTableState base, String executionId, String fingerprint,
            String manifestRelativePath, Optional<AcceptedSourceSnapshot> baseSnapshot,
            String exactRevisionScopeSha256) {
        this(base, executionId, fingerprint, manifestRelativePath, baseSnapshot, exactRevisionScopeSha256,
                exactRevisionScopeSha256.isEmpty() ? LEGACY : EXACT_REVISION_V2);
    }
    public SourcePublicationReservation(SourceTableState base, String executionId, String fingerprint,
            String manifestRelativePath, Optional<AcceptedSourceSnapshot> baseSnapshot) {
        this(base, executionId, fingerprint, manifestRelativePath, baseSnapshot, "");
    }
    public SourcePublicationReservation {
        java.util.Objects.requireNonNull(base);
        java.util.Objects.requireNonNull(baseSnapshot);
        // A private ordinary OSS reservation freezes its actual route before any exact closure.
        // This is not an accepted snapshot, public source qualification, or provider observation.
        boolean originalOrdinary = base.datasetUri().startsWith("oss://")
                && Sha256Digests.isSha256Hex(exactRevisionScopeSha256)
                && receiptProtocol == WINNER_CHECKSUM_V3;
        if (!originalOrdinary) {
            AcceptedSourceSnapshot.requireRevisionScope(base.datasetUri(), exactRevisionScopeSha256);
        }
        requireReceiptProtocol(exactRevisionScopeSha256, receiptProtocol);
        if (executionId == null || executionId.isBlank() || fingerprint == null
                || !Sha256Digests.isSha256Hex(fingerprint)
                || !manifestRelativePath.equals("_pangrova/prepared/" + fingerprint + ".manifest")
                || (base.version() == 0) != baseSnapshot.isEmpty()) {
            throw new IllegalArgumentException("Invalid source publication reservation");
        }
        baseSnapshot.ifPresent(snapshot -> {
            if (!snapshot.tableId().equals(base.tableId()) || snapshot.version() != base.version()
                    || !snapshot.tenant().equals(base.key().tenant())
                    || !snapshot.datasetUri().equals(base.datasetUri()) || snapshot.generation() != base.generation()
                    || !java.util.Arrays.equals(snapshot.schemaSha256(), base.schemaSha256())
                    || (originalOrdinary
                            ? !Sha256Digests.equalSha256(snapshot.exactRevisionScopeSha256(), exactRevisionScopeSha256)
                            : !compatibleScope(snapshot.exactRevisionScopeSha256(), exactRevisionScopeSha256))) {
                throw new IllegalArgumentException("Source reservation base membership differs");
            }
        });
    }
    private static boolean compatibleScope(String base, String reserved) {
        return base.isEmpty() || reserved.isEmpty() || base.equals(reserved);
    }

    /** A new checksum cohort cannot reinterpret earlier accepted V1 or V2 membership bytes. */
    public static void requireReceiptProtocol(String scope, int protocol) {
        if (scope.isEmpty() ? protocol != LEGACY
                : protocol != EXACT_REVISION_V2 && protocol != WINNER_CHECKSUM_V3) {
            throw new IllegalArgumentException("Source receipt protocol differs from its original storage scope");
        }
    }

    /** Rehydrate the original authority, never reinterpret a historical reservation. */
    public SourcePublicationReservation withRevisionAuthority(String scope, int protocol) {
        return new SourcePublicationReservation(base, executionId, fingerprint, manifestRelativePath,
                baseSnapshot, scope, protocol);
    }

}
