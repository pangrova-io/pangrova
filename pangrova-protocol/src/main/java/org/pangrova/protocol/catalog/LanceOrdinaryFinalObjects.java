package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;

import java.io.InputStream;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Exact final metadata of the original publication, distinct from its terminal Worker slots. */
@Internal
public final class LanceOrdinaryFinalObjects {
    private LanceOrdinaryFinalObjects() {}

    public record Output(String relativePath, long bytes, String sha256) {
        public Output {
            if (relativePath == null || relativePath.isBlank() || bytes <= 0
                    || bytes > OrdinaryPublicationWire.MAX_CANDIDATE_BYTES
                    || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid original ordinary final metadata extent");
            }
        }
    }

    public record Slot(UUID id, Output output, ExactObjectRevision.Target target) {
        public Slot {
            Objects.requireNonNull(id);
            Objects.requireNonNull(output);
            Objects.requireNonNull(target);
            if (output.bytes() != target.sizeBytes()) {
                throw new IllegalArgumentException("Final metadata slot differs from its original byte extent");
            }
        }
    }

    public record Recorded(Slot slot, CatalogWriteObjectState state, Optional<ExactObjectRevision> revision) {
        public Recorded {
            Objects.requireNonNull(slot);
            Objects.requireNonNull(state);
            Objects.requireNonNull(revision);
            if (revision.isPresent() != (state == CatalogWriteObjectState.ACKNOWLEDGED
                    || state == CatalogWriteObjectState.VERIFIED)) {
                throw new IllegalArgumentException("Final metadata differs from its original receipt state");
            }
            revision.ifPresent(value -> {
                if (!slot.target().acknowledged(value.versionId()).equals(value)) {
                    throw new IllegalArgumentException("Final metadata acknowledgement differs from its exact slot");
                }
            });
        }
    }

    public static final class Candidate {
        private final OrdinaryInitialCandidate value;

        private Candidate(OrdinaryInitialCandidate value) {
            OrdinaryPublicationWire.requireCandidate(value);
            this.value = value;
        }

        public static Candidate from(OrdinaryInitialCandidate value) { return new Candidate(value); }

        /** Original transaction then candidate manifest, both bounded exact outputs. */
        public List<Output> outputs(LanceOrdinaryPublication publication) {
            if (value.getRows() != publication.rows()) {
                throw new IllegalArgumentException("SDK candidate rows differ from its original elected cohort");
            }
            return List.of(new Output(publication.transactionRelativePath(), value.getTransaction().size(),
                            HexFormat.of().formatHex(value.getTransactionSha256().toByteArray())),
                    new Output(publication.reservation().manifestRelativePath(), value.getManifest().size(),
                            HexFormat.of().formatHex(value.getManifestSha256().toByteArray())));
        }

        /** Borrow only the exact closed candidate bytes for their original final output. */
        public InputStream open(LanceOrdinaryPublication publication, Output expected) {
            var declared = outputs(publication);
            if (declared.get(0).equals(expected)) return value.getTransaction().newInput();
            if (declared.get(1).equals(expected)) return value.getManifest().newInput();
            throw new IllegalArgumentException("Final metadata input differs from its original output");
        }

        /** Exact bytes of the authenticated joined SDK response, not a synthetic historical ACK. */
        public byte[] joinedSha256() { return Sha256Digests.sha256().digest(value.toByteArray()); }

    }

    /** Original Catalog publication owner; no task identity or storage credentials are emitted. */
    public interface Session {
        LanceOrdinaryPublicationInvocation original();
        org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment();
        void requireCurrent();
        List<Recorded> reserve();
        void start(Slot slot);
        void acknowledge(Slot slot, ExactObjectRevision original);
        ExactObjectRevision acknowledged(Slot slot);
        ExactReceipt confirm(Slot slot, ExactObjectRevision original, String digest);
        List<ExactReceipt> verified();
        org.pangrova.connector.api.metadata.PreparedSourcePublication seal();
    }
}
