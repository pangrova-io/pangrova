package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole;

/**
 * Immutable SDK object lifecycle for an original fenced catalog operation.
 * Implementations own reservation, one physical submission and exact observed version.
 * A confirmed receipt establishes object membership, not permission to publish a snapshot.
 */
@Internal
public interface PaimonObjectReservationAuthority {
    PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha256);

    /** Independently typed original MOW compaction output; ordinary append and preparation never reserve it. */
    default PaimonStagedObject reserveMowIndex(PaimonStagedObject.Plan plan, String uri, long bytes, String sha256) {
        throw new UnsupportedOperationException("Original MOW index stage is not installed");
    }

    /** The ordinary and no-changelog MOW owners must not accept LOOKUP stages implicitly. */
    default PaimonStagedObject reserveLookupOutput(PaimonStagedObject.Plan plan, String uri, long bytes,
            String sha256, PaimonLookupOutputRole role) {
        throw new UnsupportedOperationException("Original LOOKUP compaction stage is not installed");
    }

    void start(PaimonStagedObject slot);
    void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision);
    ExactObjectRevision observed(PaimonStagedObject slot);
    CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision, String digest);
}
