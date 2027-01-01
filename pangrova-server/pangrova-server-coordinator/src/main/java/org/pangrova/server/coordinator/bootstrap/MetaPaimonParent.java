package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.rest.task.PaimonOriginalReadWire;

import java.util.List;
import java.util.Optional;

/** Original SDK proposal and the entire ordered, verified closure selected at one Meta revision. */
record MetaPaimonParent(PaimonAcceptedRequest accepted, List<Receipt> members) {
    MetaPaimonParent {
        members = List.copyOf(members);
        var publication = accepted.accepted();
        var scope = publication.root().scope();
        if (publication.memberCount() != members.size()
                || !CatalogObjectMembership.retained(scope, members.iterator()).digest(scope)
                        .equals(publication.membershipSha256())) {
            throw new SecurityException("Paimon parent membership differs from the accepted original");
        }
    }

    PaimonRetainedPublication publication() { return accepted.accepted(); }

    Optional<Receipt> member(String uri) {
        int low = 0;
        int high = members.size();
        while (low < high) {
            int mid = (low + high) >>> 1;
            var member = members.get(mid);
            int order = org.pangrova.common.text.Utf8Order.compareUnsigned(member.uri(), uri);
            if (order == 0) return Optional.of(member);
            if (order < 0) low = mid + 1;
            else high = mid;
        }
        return Optional.empty();
    }

    List<Receipt> page(long start, int limit) {
        if (start < 0 || start > members.size() || limit <= 0 || limit > PaimonOriginalReadWire.MAX_PAGE) {
            throw new IllegalArgumentException("Invalid Paimon original membership cursor");
        }
        return members.subList((int) start, (int) Math.min(members.size(), start + limit));
    }
}
