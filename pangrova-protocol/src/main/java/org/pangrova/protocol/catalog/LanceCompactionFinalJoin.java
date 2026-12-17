package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.security.MessageDigest;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Canonical response from a locally joined original Worker; not itself authentication or publication authority. */
@Internal
public record LanceCompactionFinalJoin(String invocationId, String requestSha256,
        LanceCompactionFinalWorkerLease.Target worker, PhysicalReads reads, Outcome outcome) {
    public LanceCompactionFinalJoin {
        if (invocationId == null || !invocationId.matches("[0-9a-f]{32}")) {
            throw new IllegalArgumentException("Invalid original Lance final invocation");
        }
        Sha256Digests.requireSha256(requestSha256, "original final request");
        Objects.requireNonNull(worker);
        Objects.requireNonNull(reads);
        Objects.requireNonNull(outcome);
    }

    /** Cumulative provider ranges from the original physical lease after SDK and reader join. */
    public record PhysicalReads(long requested, long returned, long payloadCalls, long metadataCalls, long failed) {
        public PhysicalReads {
            if (requested <= 0 || returned <= 0 || returned > requested || payloadCalls <= 0
                    || metadataCalls < 0 || failed < 0 || failed > Math.addExact(payloadCalls, metadataCalls)) {
                throw new IllegalArgumentException("Invalid joined original Lance physical reads");
            }
        }
    }

    public sealed interface Outcome permits Frozen, Observation {
        LanceFinalizationRole role();
        void update(MessageDigest digest);
    }

    public record Metadata(String uri, long bytes, String sha256) {
        public Metadata {
            if (uri == null || uri.isBlank()
                    || bytes <= 0 || bytes > LanceCompactionAuthority.MAX_FINAL_METADATA_BYTES) {
                throw new IllegalArgumentException("Invalid bounded original Lance final metadata");
            }
            Sha256Digests.requireSha256(sha256, "original final metadata");
        }

        private void update(MessageDigest digest) {
            frame(digest, uri, Long.toString(bytes), sha256);
        }
    }

    /** Frozen outputs from the same joined producer; physical receipts do not appear until verification. */
    public record Frozen(Metadata manifest, Metadata transaction, RemappedIndex index) implements Outcome {
        public Frozen(Metadata manifest, Metadata transaction) {
            this(manifest, transaction, null);
        }

        public Frozen {
            if (manifest.uri().equals(transaction.uri())) {
                throw new IllegalArgumentException("Final Lance output contains duplicate metadata objects");
            }
        }

        @Override public LanceFinalizationRole role() {
            return LanceFinalizationRole.PRODUCER;
        }

        @Override public void update(MessageDigest digest) {
            manifest.update(digest);
            transaction.update(digest);
            if (index != null) index.update(digest);
        }
    }

    /** Index files proposed by a joined SDK remap, not a second publication or a storage reservation. */
    public record RemappedIndex(UUID successor, int fieldId, List<MaintenanceStageObjectAuthority.Output> members) {
        public RemappedIndex {
            Objects.requireNonNull(successor);
            members = List.copyOf(members);
            if (fieldId < 0 || members.isEmpty() || members.size() > LanceCompactionIndexCandidate.MAX_FILES) {
                throw new IllegalArgumentException("Invalid bounded Lance successor index proposal");
            }
            String previous = "";
            for (var output : members) {
                if (Utf8Order.compareUnsigned(previous, output.uri()) >= 0) {
                    throw new IllegalArgumentException("Original index proposal members are not strictly ordered");
                }
                previous = output.uri();
            }
        }

        private void update(MessageDigest digest) {
            frame(digest, "recorded-btree-output-v1", successor.toString(), Integer.toString(fieldId),
                    Integer.toString(members.size()));
            for (var output : members) {
                frame(digest, output.uri(), Long.toString(output.bytes()), output.sha256());
            }
        }
    }

    /** Independent observer reports Native semantics. The catalog still reconciles original physical receipts. */
    public record Observation(LanceCompactionVerifiedClosure.Observed observed, ObservedIndex index)
            implements Outcome {
        public Observation(LanceCompactionVerifiedClosure.Observed observed) {
            this(observed, null);
        }

        public Observation {
            Objects.requireNonNull(observed);
            var paths = new HashSet<String>();
            requireMembers(observed.retained(), paths);
            requireMembers(observed.generated(), paths);
        }

        @Override public LanceFinalizationRole role() {
            return LanceFinalizationRole.OBSERVER;
        }

        @Override public void update(MessageDigest digest) {
            frame(digest, Long.toString(observed.version()), Long.toString(observed.rows()),
                    Integer.toString(observed.settledGroups()), observed.parentManifestSha256(),
                    observed.schemaSha256(), observed.manifestSha256(), observed.transactionSha256());
            updateMembers(digest, observed.retained());
            updateMembers(digest, observed.generated());
            if (index != null) index.update(digest);
        }
    }

    /** The independent SDK observer's actual successor and exact final object versions. */
    public record ObservedIndex(UUID successor, int fieldId, List<CatalogObjectMembership.ExactReceipt> objects) {
        public ObservedIndex {
            Objects.requireNonNull(successor);
            objects = List.copyOf(objects);
            if (fieldId < 0 || objects.size() < 3 || objects.size() > LanceCompactionIndexCandidate.MAX_FILES + 2) {
                throw new IllegalArgumentException("Invalid bounded Lance indexed observation");
            }
            String previous = "";
            for (var receipt : objects) {
                if (Utf8Order.compareUnsigned(previous, receipt.uri()) >= 0) {
                    throw new IllegalArgumentException("Observed Lance index roster is not strictly ordered");
                }
                previous = receipt.uri();
            }
        }

        private void update(MessageDigest digest) {
            frame(digest, "observed-btree-output-v1", successor.toString(), Integer.toString(fieldId),
                    Integer.toString(objects.size()));
            for (var receipt : objects) {
                var revision = receipt.revision();
                frame(digest, receipt.uri(), revision.provider().name(), revision.scopeSha256(),
                        revision.objectKey(), revision.versionId(), Long.toString(revision.sizeBytes()),
                        receipt.sha256());
            }
        }
    }

    /** Uses the caller's authenticated live peer, never the alleged peer carried in this response. */
    public byte[] verifyOriginal(SourcePrepareInvocation invocation, LanceCompactionFinalWorkerLease lease,
            LanceCompactionAuthority.FinalIdentity identity, String registeredWorker, WorkerExecutionIdentity live) {
        requireJoinedIdentity(invocation, lease, identity, registeredWorker, live);
        if (lease.indexedContributor() != null || (outcome instanceof Frozen frozen && frozen.index() != null)
                || (outcome instanceof Observation observation && observation.index() != null)) {
            throw new IllegalArgumentException("Ordinary finalization cannot accept recorded BTree outputs");
        }
        return digest();
    }

    /** Authenticate one already-issued indexed producer before exposing its exact successor INDEX proposal. */
    public VerifiedIndexProposal verifyIndexedProducer(LanceFinalizationPlanContext.Expected expected,
            LanceCompactionAuthority.StageSource original, String registeredWorker, WorkerExecutionIdentity live) {
        var lease = expected.role().assignment();
        var invocation = expected.role().invocation();
        var identity = expected.identity();
        requireJoinedIdentity(invocation, lease, identity, registeredWorker, live);
        requireIndexedInvocation(expected, original);
        if (!(outcome instanceof Frozen frozen) || frozen.index() == null) {
            throw new IllegalArgumentException("Joined index proposal differs from its recorded indexed invocation");
        }
        var remap = frozen.index();
        var index = LanceCompactionIndexCandidate.freeze(original, identity, remap.successor(),
                remap.fieldId(), remap.members());
        lease.requireIndexedSpill(index.members().stream().mapToLong(MaintenanceStageObjectAuthority.Output::bytes)
                .sum());
        return new VerifiedIndexProposal(index.complete(frozen.manifest(), frozen.transaction()), digest());
    }

    /** Verify the independent assigned observer before reconciling the one original durable publication. */
    public LanceCompactionAuthority.IndexedFinalReceipts verifyIndexedObserver(
            LanceFinalizationPlanContext.Expected expected, LanceCompactionAuthority.StageSource original,
            LanceCompactionAuthority.FinalPublication publication, String registeredWorker,
            WorkerExecutionIdentity live) {
        requireJoinedIdentity(expected.role().invocation(), expected.role().assignment(), expected.identity(),
                registeredWorker, live);
        requireIndexedInvocation(expected, original);
        LanceCompactionAuthority.requireOriginalWorkerPair(expected.role().assignment(),
                Optional.ofNullable(expected.originalProducer()));
        if (!(outcome instanceof Observation observation) || observation.index() == null
                || observation.observed().settledGroups() != 1 || !publication.identity().equals(expected.identity())) {
            throw new IllegalArgumentException("Joined observer differs from its original indexed rewrite");
        }
        var accepted = expected.source();
        if (observation.observed().version() != Math.addExact(accepted.version(), 1)
                || !Sha256Digests.equalSha256(observation.observed().parentManifestSha256(),
                        HexFormat.of().formatHex(accepted.manifestSha256()))
                || !Sha256Digests.equalSha256(observation.observed().schemaSha256(),
                        HexFormat.of().formatHex(accepted.schemaSha256()))) {
            throw new IllegalArgumentException("Indexed observer differs from its original source version or schema");
        }
        var index = observation.index();
        var proof = publication.reopenVerifiedIndexedMetadata(original, index.objects());
        if (!proof.successor().equals(index.successor()) || proof.fieldId() != index.fieldId()
                || !Sha256Digests.equalSha256(observation.observed().manifestSha256(),
                        proof.metadata().manifest().sha256())
                || !Sha256Digests.equalSha256(observation.observed().transactionSha256(),
                        proof.metadata().transaction().sha256())) {
            throw new IllegalArgumentException("Indexed observer differs from its independently reopened successor");
        }
        return proof;
    }

    /** Digest for the existing durable observer witness, only after exact independent validation. */
    public byte[] verifyIndexedObserverDigest(LanceFinalizationPlanContext.Expected expected,
            LanceCompactionAuthority.StageSource original, LanceCompactionAuthority.FinalPublication publication,
            String registeredWorker, WorkerExecutionIdentity live) {
        verifyIndexedObserver(expected, original, publication, registeredWorker, live);
        return digest();
    }

    private static void requireIndexedInvocation(LanceFinalizationPlanContext.Expected expected,
            LanceCompactionAuthority.StageSource original) {
        var originalRequest = expected.role().assignment().digest(
                expected.request(), expected.readPlan(), expected.identity(), original, expected.profile());
        if (original.btreeContributor().isEmpty() || !MessageDigest.isEqual(
                expected.role().invocation().requestSha256(), HexFormat.of().parseHex(originalRequest))) {
            throw new IllegalArgumentException("Joined index proof differs from its recorded indexed invocation");
        }
    }

    /** Joined result proof, not provider acknowledgment or an accepted snapshot. */
    public static final class VerifiedIndexProposal {
        private final LanceCompactionIndexCandidate.CompleteInventory inventory;
        private final byte[] responseSha256;

        private VerifiedIndexProposal(LanceCompactionIndexCandidate.CompleteInventory inventory,
                byte[] responseSha256) {
            this.inventory = inventory;
            this.responseSha256 = responseSha256.clone();
        }

        public LanceCompactionIndexCandidate.CompleteInventory inventory() { return inventory; }
        public byte[] responseSha256() { return responseSha256.clone(); }
    }

    private void requireJoinedIdentity(SourcePrepareInvocation invocation, LanceCompactionFinalWorkerLease lease,
            LanceCompactionAuthority.FinalIdentity identity, String registeredWorker, WorkerExecutionIdentity live) {
        lease.requireLocal(registeredWorker, live);
        if (!worker.equals(lease.target()) || lease.role() != outcome.role()
                || !invocationId.equals(invocation.invocationId())
                || !identity.transactionId().toString().equals(invocation.executionId())
                || !identity.intentSha256().equals(invocation.fingerprint())
                || !MessageDigest.isEqual(invocation.requestSha256(), HexFormat.of().parseHex(requestSha256))
                || reads.requested() > lease.readBytes()) {
            throw new IllegalArgumentException("Joined Lance response differs from its original invocation or grant");
        }
        if (outcome instanceof Frozen frozen && (!identity.manifestUri().equals(frozen.manifest().uri())
                || !identity.transactionUri().equals(frozen.transaction().uri()))) {
            throw new IllegalArgumentException("Frozen Lance output differs from its original metadata reservation");
        }
    }

    private byte[] digest() {
        var digest = Sha256Digests.sha256();
        frame(digest, "pangrova.lance.finalization.join.v1", invocationId, requestSha256, outcome.role().name(),
                worker.workerId(), worker.identity().admissionDomainId(), worker.identity().incarnationId(),
                Long.toString(reads.requested()), Long.toString(reads.returned()), Long.toString(reads.payloadCalls()),
                Long.toString(reads.metadataCalls()), Long.toString(reads.failed()));
        outcome.update(digest);
        return digest.digest();
    }

    private static void requireMembers(List<CatalogObjectMembership.Required> members, HashSet<String> paths) {
        String previous = "";
        for (var member : members) {
            if (member.expectedBytes() <= 0 || !paths.add(member.uri())
                    || Utf8Order.compareUnsigned(previous, member.uri()) >= 0) {
                throw new IllegalArgumentException("Invalid original Lance joined observed roster");
            }
            previous = member.uri();
        }
    }

    private static void updateMembers(MessageDigest digest, List<CatalogObjectMembership.Required> members) {
        frame(digest, Integer.toString(members.size()));
        for (var member : members) frame(digest, member.uri(), Long.toString(member.expectedBytes()));
    }

    private static void frame(MessageDigest digest, String... values) {
        for (var value : values) Sha256Digests.updateUtf8Frame(digest, value);
    }
}
