package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;

import java.util.Iterator;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Private format-control extension of the existing catalog authority. It does not negotiate a
 * producer, issue a qualified Native call, enable any SQL route, or authorize physical cleanup.
 */
public interface SourceExactClosureAuthority {
    /** Freeze the private exact cohort before SDK issuance; never automatically enroll an old producer. */
    void enrollExactClosure(SourcePublicationReservation reservation);

    /** Admit independently selected receipts only against the original, already joined producer ACK. */
    void admitExactClosure(SourcePublicationReservation reservation, PreparedSourcePublication prepared,
            SourcePrepareInvocation invocation, ExactReceipt manifest, long dataCount, String dataSha256,
            Iterator<Required> selected, Iterator<ExactReceipt> receipts);

    /** Return only the original durable exact closure of the accepted publication, if it exists. */
    Optional<AcceptedSourceClosure> acceptedExactClosure(AcceptedSourceSnapshot reference);

    /** Visit normalized retained exact data receipts from the same original accepted authority. */
    void visitAcceptedExactMembers(AcceptedSourceSnapshot reference, Consumer<ExactReceipt> visitor);
}
