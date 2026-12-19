package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import java.io.InputStream;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Exact final metadata of the original publication, distinct from its terminal Worker slots. */
@Internal
public final class LanceOrdinaryFinalObjects {
    public static final int MAX_REMOVED_DATA_OBJECTS = 256;
    public static final int MAX_CANDIDATE_BYTES = 8 * 1024 * 1024;

    private LanceOrdinaryFinalObjects() {}

    public record Output(String relativePath, long bytes, String sha256) {
        public Output {
            if (relativePath == null || relativePath.isBlank() || bytes <= 0
                    || bytes > MAX_CANDIDATE_BYTES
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

    private static void requireRemovedPaths(List<String> paths) {
        if (paths.size() > MAX_REMOVED_DATA_OBJECTS) {
            throw new IllegalArgumentException("Ordinary candidate exceeds the removed DATA object bound");
        }
        String previous = "";
        for (String path : paths) {
            AcceptedSourceSnapshot.requireRelativePath(path);
            if (!path.startsWith("data/") || !path.endsWith(".lance") || previous.compareTo(path) >= 0) {
                throw new IllegalArgumentException("Removed DATA paths must be canonical, ordered and distinct");
            }
            previous = path;
        }
    }

    private static void requireReplacements(LanceOrdinaryPublication publication, List<String> paths) {
        if (paths.size() > publication.winners().stream().mapToLong(winner -> winner.updatedRowIds().size()).sum()) {
            throw new IllegalArgumentException("Removed DATA objects exceed the original row replacements");
        }
    }

    public static final class Candidate {
        private final OrdinaryInitialCandidate value;

        private Candidate(OrdinaryInitialCandidate value) {
            this.value = requireValue(value);
        }

        /** Checks both closed buffers against their declared SHA-256 and combined byte budget. */
        public static OrdinaryInitialCandidate requireValue(OrdinaryInitialCandidate value) {
            if (!value.getUnknownFields().asMap().isEmpty() || value.getManifest().isEmpty()
                    || value.getTransaction().isEmpty() || value.getRows() < 0
                    || (!value.getObservedStageProjectionSha256().isEmpty()
                            && value.getObservedStageProjectionSha256().size() != 32)
                    || (!value.getObservedStageProjectionSha256().isEmpty() && value.getRemovedDataPathsCount() > 0)
                    || value.getSerializedSize() > MAX_CANDIDATE_BYTES
                    || !ProtocolChecksums.sha256(value.getManifest()).getDigest().equals(value.getManifestSha256())
                    || !ProtocolChecksums.sha256(value.getTransaction()).getDigest()
                            .equals(value.getTransactionSha256())) {
                throw new IllegalArgumentException("Ordinary SDK candidate has no complete bounded byte identity");
            }
            requireRemovedPaths(value.getRemovedDataPathsList());
            return value;
        }

        public List<String> removedDataPaths() {
            return value.getRemovedDataPathsList();
        }

        public static Candidate from(OrdinaryInitialCandidate value) { return new Candidate(value); }

        /** Original transaction then candidate manifest, both bounded exact outputs. */
        public List<Output> outputs(LanceOrdinaryPublication publication) {
            requireReplacements(publication, removedDataPaths());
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

        public com.google.protobuf.ByteString observedStageProjection() {
            return value.getObservedStageProjectionSha256();
        }

        /** Exact bytes of the authenticated joined SDK response, not a synthetic historical ACK. */
        public byte[] joinedSha256() { return Sha256Digests.sha256().digest(value.toByteArray()); }

    }

    /** Current original owner may only reopen the two already acknowledged immutable metadata objects. */
    public record RecoveryPlan(LanceOrdinaryPublicationInvocation original,
            org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment,
            List<Recorded> objects, byte[] joinedSha256, com.google.protobuf.ByteString observedStageProjection,
            List<String> removedDataPaths) {
        public RecoveryPlan {
            Objects.requireNonNull(original);
            Objects.requireNonNull(deployment);
            objects = List.copyOf(objects);
            joinedSha256 = Objects.requireNonNull(joinedSha256).clone();
            var publication = original.publication();
            Objects.requireNonNull(observedStageProjection);
            removedDataPaths = List.copyOf(removedDataPaths);
            requireRemovedPaths(removedDataPaths);
            requireReplacements(publication, removedDataPaths);
            if (joinedSha256.length != 32 || objects.size() != 2
                    || (!observedStageProjection.isEmpty() && observedStageProjection.size() != 32)
                    || !objects.get(0).slot().output().relativePath().equals(publication.transactionRelativePath())
                    || !objects.get(1).slot().output().relativePath().equals(
                            publication.reservation().manifestRelativePath())
                    || objects.stream().anyMatch(value -> value.revision().isEmpty())
                    || Math.addExact(objects.get(0).slot().output().bytes(), objects.get(1).slot().output().bytes())
                            > MAX_CANDIDATE_BYTES) {
                throw new IllegalArgumentException("Original recovery requires both exact metadata acknowledgements");
            }
        }
        @Override public byte[] joinedSha256() { return joinedSha256.clone(); }

        /** Compare actual recovered bytes to the already joined original SDK digest and declared extents. */
        public void requireCandidate(Candidate candidate) {
            if (!java.security.MessageDigest.isEqual(joinedSha256, candidate.joinedSha256())
                    || !observedStageProjection.equals(candidate.observedStageProjection())
                    || !removedDataPaths.equals(candidate.removedDataPaths())
                    || !candidate.outputs(original.publication()).equals(objects.stream()
                            .map(value -> value.slot().output()).toList())) {
                throw new IllegalStateException("Recovered candidate differs from its original joined SDK bytes");
            }
        }
    }

    /** In-memory distinction between an unissued candidate and an already retained original invocation. */
    public record RecoveryDecision(boolean originalInvocation, Optional<RecoverySession> recoverable) {
        public RecoveryDecision {
            Objects.requireNonNull(recoverable);
            if (!originalInvocation && recoverable.isPresent()) {
                throw new IllegalArgumentException("Recovery requires its original invocation");
            }
        }
    }

    /** Current original Coordinator, independent of the prior Worker process. No submission or reserve port. */
    public interface RecoverySession {
        RecoveryPlan plan();
        void requireCurrent();
        org.pangrova.connector.api.metadata.PreparedSourcePublication finish(Candidate candidate,
                List<ExactReceipt> independentlyObserved);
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
