package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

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

    /** An elected fixed set, with every actually authored output adopted as its own immutable slot. */
    public record IssuedFixedBatch(PaimonFixedWorkerWriteReceipt receipt,
            List<PaimonStagedObject> objects) {
        public IssuedFixedBatch {
            Objects.requireNonNull(receipt);
            objects = List.copyOf(objects);
            var expected = receipt.results().stream().flatMap(bucket -> bucket.outputs().stream()).toList();
            if (expected.size() != objects.size()) {
                throw new IllegalArgumentException("Paimon fixed original output adoption differs in cardinality");
            }
            for (int i = 0; i < expected.size(); i++) {
                var exact = expected.get(i).object();
                var slot = objects.get(i);
                if (!slot.uri().equals(exact.uri()) || !Sha256Digests.equalSha256(slot.sha256(), exact.sha256())) {
                    throw new IllegalArgumentException("Paimon fixed original output differs from adopted slot");
                }
                slot.requireRevision(exact.revision());
            }
        }
    }

    public interface Reservations extends PaimonObjectReservationAuthority {
        void requireUnissuedRows(PaimonStagedObject.Plan plan);
        List<IssuedObject> adoptOriginalWorkers(PaimonStagedObject.Plan plan);
        default List<IssuedFixedBatch> adoptOriginalFixedWorkers(PaimonStagedObject.Plan plan) {
            throw new UnsupportedOperationException("Paimon fixed output adoption is unavailable");
        }
    }

    public interface Preparations {
        Optional<PaimonCatalogProposal> restore();
        void retain(PaimonCatalogProposal proposal, List<CatalogObjectMembership.Receipt> receipts);
    }
}
