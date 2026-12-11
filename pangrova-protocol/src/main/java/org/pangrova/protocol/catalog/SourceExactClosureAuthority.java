package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Private format-control extension of the existing catalog authority. It does not negotiate a
 * producer, issue a qualified Native call, enable any SQL route, or authorize physical cleanup.
 */
public interface SourceExactClosureAuthority {
    int MAX_SELECTED_MEMBERS = 256;
    int MAX_SELECTED_PATH_BYTES = 512 * 1024;

    /**
     * The original complete seal and a bounded explicitly selected subset of its retained receipts.
     * The selected digest covers only this subset; it never represents a new complete closure.
     */
    record SelectedMembers(AcceptedSourceClosure closure, List<ExactReceipt> receipts,
            String selectedMembershipSha256) {
        public SelectedMembers {
            Objects.requireNonNull(closure);
            receipts = List.copyOf(receipts);
            if (receipts.size() > MAX_SELECTED_MEMBERS || receipts.size() > closure.dataObjects()
                    || !Sha256Digests.isSha256Hex(selectedMembershipSha256)) {
                throw new IllegalArgumentException("Invalid bounded accepted source selection");
            }
        }
    }

    /** Freeze the private exact cohort before SDK issuance; never automatically enroll an old producer. */
    void enrollExactClosure(SourcePublicationReservation reservation);

    /** Admit independently selected receipts only against the original, already joined producer ACK. */
    void admitExactClosure(SourcePublicationReservation reservation, PreparedSourcePublication prepared,
            SourcePrepareInvocation invocation, ExactReceipt manifest, long dataCount, String dataSha256,
            Iterator<Required> selected, Iterator<ExactReceipt> receipts);

    /** Return only the original durable exact closure of the accepted publication, if it exists. */
    Optional<AcceptedSourceClosure> acceptedExactClosure(AcceptedSourceSnapshot reference);

    /**
     * Resolve a bounded set of explicit format-selected objects (e.g. one fragment's carriers)
     * from the original accepted publication. Return the original manifest seal and precisely
     * the selected data receipts in canonical key order. Empty selections are valid; callers
     * requiring every member use the streaming visit, not this subset API.
     */
    SelectedMembers selectAcceptedExactMembers(AcceptedSourceSnapshot reference, List<Required> selected);

    /**
     * Original terminal/query-drained metadata cleanup only. The durable owner must independently
     * prove that no Worker task, write intent, receipt, or source publication was ever issued.
     * A false result leaves the exact hold untouched.
     */
    default boolean releaseOriginalMediaBeforeWrite(org.pangrova.connector.api.metadata.SourceTableKey key,
            org.pangrova.connector.api.metadata.SourceRetentionIdentity identity, String executionId) {
        return false;
    }

    /** Visit normalized retained exact data receipts from the same original accepted authority. */
    void visitAcceptedExactMembers(AcceptedSourceSnapshot reference, Consumer<ExactReceipt> visitor);
}
