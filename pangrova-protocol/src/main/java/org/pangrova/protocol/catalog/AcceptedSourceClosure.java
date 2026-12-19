package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

import java.util.Objects;
import java.util.Optional;

/**
 * Original accepted manifest and complete data dependency seal. Only a catalog's original durable
 * acceptance can admit this value as evidence; current provider observations cannot reconstruct it.
 */
public record AcceptedSourceClosure(SourceRetentionIdentity publication, ExactReceipt manifest,
        long dataObjects, String dataMembershipSha256) {
    /** Read the original durable seal without exposing admission, cleanup or object enumeration to a plugin. */
    @FunctionalInterface
    public interface Lookup {
        int MAX_SELECTED_MEMBERS = 256;

        Optional<AcceptedSourceClosure> acceptedExactClosure(AcceptedSourceSnapshot reference);
    }

    public AcceptedSourceClosure {
        Objects.requireNonNull(publication);
        Objects.requireNonNull(manifest);
        if (dataObjects < 0 || dataObjects > SourceExactClosureAck.MAX_DATA_OBJECTS
                || !Sha256Digests.isSha256Hex(dataMembershipSha256)) {
            throw new IllegalArgumentException("Incomplete durable accepted data closure");
        }
    }
}
