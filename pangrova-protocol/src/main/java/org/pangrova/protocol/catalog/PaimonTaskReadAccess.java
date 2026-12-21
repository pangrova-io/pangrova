package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

import java.util.List;

/** Borrowed host authority for one original SDK task, not a new owner or remote endpoint. */
@Internal
public interface PaimonTaskReadAccess {
    /** Confirm the current durable original issuance, including the exact positive parent root when present. */
    void requireOriginal(OriginalSdkWriteAdmission.Paimon admission);

    /** Exact active fixed output set; an unqualified host supplies no authorization. */
    default void requireOriginal(OriginalSdkWriteAdmission.PaimonFixed admission) {
        throw new UnsupportedOperationException("Paimon fixed output authority is unavailable");
    }

    /** Original accepted SDK bytes under that task's active exact source root. */
    PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.Paimon admission);

    default PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.PaimonFixed admission) {
        throw new UnsupportedOperationException("Paimon fixed output parent authority is unavailable");
    }

    /** Bounded physical membership from that same active root. */
    List<CatalogObjectMembership.Receipt> taskMembers(OriginalSdkWriteAdmission.Paimon admission,
            long start, int limit);

    default List<CatalogObjectMembership.Receipt> taskMembers(OriginalSdkWriteAdmission.PaimonFixed admission,
            long start, int limit) {
        throw new UnsupportedOperationException("Paimon fixed output member authority is unavailable");
    }
}
