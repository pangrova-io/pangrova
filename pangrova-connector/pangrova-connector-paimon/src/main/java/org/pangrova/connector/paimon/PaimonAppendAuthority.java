package org.pangrova.connector.paimon;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Ports of the existing authoritative catalog, bound by the host to one original fenced execution. */
@Internal
public record PaimonAppendAuthority(Parent parent, Reservations reservations, Preparations preparations) {
    public PaimonAppendAuthority {
        Objects.requireNonNull(parent);
        Objects.requireNonNull(reservations);
        Objects.requireNonNull(preparations);
    }

    public interface Parent {
        Optional<PaimonAcceptedRequest> load(PaimonStagedObject.Plan plan);
        List<CatalogObjectMembership.Receipt> members(PaimonStagedObject.Plan plan, PaimonRetainedPublication accepted);
    }

    public interface Reservations {
        PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha256);
        void start(PaimonStagedObject slot);
        void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision);
        ExactObjectRevision observed(PaimonStagedObject slot);
        CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision, String digest);
    }

    public interface Preparations {
        Optional<PaimonCatalogProposal> restore();
        void retain(PaimonCatalogProposal proposal, List<CatalogObjectMembership.Receipt> receipts);
    }
}
