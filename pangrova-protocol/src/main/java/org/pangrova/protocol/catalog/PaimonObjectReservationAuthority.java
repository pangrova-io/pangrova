package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;

/**
 * Immutable SDK object lifecycle for an original fenced catalog operation.
 * Implementations own reservation, one physical submission and exact observed version.
 * A confirmed receipt establishes object membership, not permission to publish a snapshot.
 */
@Internal
public interface PaimonObjectReservationAuthority {
    PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha256);
    void start(PaimonStagedObject slot);
    void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision);
    ExactObjectRevision observed(PaimonStagedObject slot);
    CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision, String digest);
}
