package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

import java.util.List;

/** Borrowed host authority for one original SDK task, not a new owner or remote endpoint. */
@Internal
public interface PaimonTaskReadAccess {
    /** Confirm the current durable original issuance, including the exact positive parent root when present. */
    void requireOriginal(OriginalSdkWriteAdmission.Paimon admission);

    /** Original accepted SDK bytes under that task's active exact source root. */
    PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.Paimon admission);

    /** Bounded physical membership from that same active root. */
    List<CatalogObjectMembership.Receipt> taskMembers(OriginalSdkWriteAdmission.Paimon admission,
            long start, int limit);
}
