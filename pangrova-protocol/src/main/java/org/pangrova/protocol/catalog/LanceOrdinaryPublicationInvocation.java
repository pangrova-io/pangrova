package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;

import java.util.Objects;

/** Original durable issuance joined to the original catalog's terminal winner cohort. */
@Internal
public record LanceOrdinaryPublicationInvocation(SourcePrepareInvocation issuance,
        LanceOrdinaryPublication publication) {
    public LanceOrdinaryPublicationInvocation {
        Objects.requireNonNull(issuance);
        Objects.requireNonNull(publication);
        var reservation = publication.reservation();
        if (!issuance.executionId().equals(reservation.executionId())
                || !issuance.fingerprint().equals(reservation.fingerprint())
                || issuance.pageIndex() != 0 || !issuance.afterPath().isEmpty()) {
            throw new IllegalArgumentException("Ordinary preparation differs from its original publication");
        }
    }
}
