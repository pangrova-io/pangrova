package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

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

    /** Originating Worker ACK already adopted into the existing physical slot ledger. */
    public record IssuedObject(PaimonStagedObject slot, PaimonWorkerWriteReceipt receipt) {
        public IssuedObject {
            Objects.requireNonNull(slot);
            Objects.requireNonNull(receipt);
            if (!slot.uri().equals(receipt.object().uri())
                    || !Sha256Digests.equalSha256(slot.sha256(), receipt.object().sha256())) {
                throw new IllegalArgumentException("Paimon issued object differs from its original ACK");
            }
            slot.requireRevision(receipt.object().revision());
        }
    }

    public interface Reservations {
        void requireUnissuedRows(PaimonStagedObject.Plan plan);
        List<IssuedObject> adoptOriginalWorkers(PaimonStagedObject.Plan plan);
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
