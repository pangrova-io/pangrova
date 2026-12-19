package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/** Host-side authority for joined indexed rewrites, deliberately outside the shared connector ABI. */
@Internal
public final class LanceIndexedCompactionProof {
    private LanceIndexedCompactionProof() {}

    /** Authenticate one already-issued indexed producer before exposing its exact successor INDEX proposal. */
    public static VerifiedIndexProposal verifyProducer(LanceCompactionFinalJoin joined,
            LanceFinalizationPlanContext.Expected expected,
            LanceCompactionAuthority.StageSource original, String registeredWorker, WorkerExecutionIdentity live) {
        var lease = expected.role().assignment();
        var invocation = expected.role().invocation();
        var identity = expected.identity();
        joined.requireJoinedIdentity(invocation, lease, identity, registeredWorker, live);
        requireIndexedInvocation(expected, original);
        if (!(joined.outcome() instanceof LanceCompactionFinalJoin.Frozen frozen) || frozen.index() == null) {
            throw new IllegalArgumentException("Joined index proposal differs from its recorded indexed invocation");
        }
        var remap = frozen.index();
        var index = LanceCompactionIndexCandidate.freeze(original, identity, remap.successor(),
                remap.fieldId(), remap.members());
        lease.requireIndexedSpill(index.members().stream().mapToLong(MaintenanceStageObjectAuthority.Output::bytes)
                .sum());
        return new VerifiedIndexProposal(index.complete(frozen.manifest(), frozen.transaction()), joined.digest());
    }

    /** Verify the independent assigned observer before reconciling the one original durable publication. */
    public static LanceCompactionAuthority.IndexedFinalReceipts verifyObserver(LanceCompactionFinalJoin joined,
            LanceFinalizationPlanContext.Expected expected, LanceCompactionAuthority.StageSource original,
            LanceCompactionAuthority.FinalPublication publication, String registeredWorker,
            WorkerExecutionIdentity live) {
        joined.requireJoinedIdentity(expected.role().invocation(), expected.role().assignment(), expected.identity(),
                registeredWorker, live);
        requireIndexedInvocation(expected, original);
        LanceCompactionAuthority.requireOriginalWorkerPair(expected.role().assignment(),
                Optional.ofNullable(expected.originalProducer()));
        if (!(joined.outcome() instanceof LanceCompactionFinalJoin.Observation observation)
                || observation.index() == null || observation.observed().settledGroups() != 1
                || !publication.identity().equals(expected.identity())) {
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

    /** Reopen the exact predecessor and frozen objects from the assigned observer's read-only ledger. */
    public static LanceCompactionAuthority.IndexedObserverInput reopenObserverInput(
            LanceFinalizationPlanContext.Expected expected,
            LanceCompactionAuthority.StageSource original, Runnable requireCurrent,
            Supplier<List<CatalogObjectMembership.ExactReceipt>> readVerified) {
        var identity = expected.identity();
        var lease = expected.role().assignment();
        LanceCompactionAuthority.requireOriginalWorkerPair(lease,
                Optional.ofNullable(expected.originalProducer()));
        var retained = expected.source();
        var supplied = original.accepted();
        if (lease.role() != LanceFinalizationRole.OBSERVER
                || !supplied.equals(SourceSnapshotCodec.encode(retained, supplied.getCatalog()))
                || original.btreeContributor().filter(value -> value.equals(lease.indexedContributor())).isEmpty()) {
            throw new IllegalArgumentException("Indexed observer input differs from its original accepted assignment");
        }
        requireCurrent.run();
        var receipts = List.copyOf(readVerified.get());
        var inventory = LanceCompactionIndexCandidate.reopen(original, identity, receipts.stream()
                .map(receipt -> new MaintenanceStageObjectAuthority.Output(receipt.uri(),
                        receipt.revision().sizeBytes(), receipt.sha256())).toList());
        expected.originalProducer().requireIndexedSpill(inventory.index().members().stream()
                .mapToLong(MaintenanceStageObjectAuthority.Output::bytes).sum());
        var scope = new CatalogObjectMembership.Scope(identity.scopeSha256(), identity.root());
        var exact = receipts.stream().sorted(java.util.Comparator.comparing(CatalogObjectMembership.ExactReceipt::uri))
                .toList();
        var required = inventory.outputs().stream().map(value ->
                new CatalogObjectMembership.Required(value.uri(), value.bytes()));
        CatalogObjectMembership.verifyExact(scope, required.iterator(), exact.iterator());
        var manifest = identity.requireObject(receipts, identity.manifestUri(), Optional.empty());
        var transaction = identity.requireObject(receipts, identity.transactionUri(), Optional.empty());
        var metadata = LanceCompactionAuthority.reopenObservedMetadata(expected.request().key(), expected.readPlan(),
                identity, requireCurrent,
                () -> List.of(manifest, transaction));
        var members = exact.stream().filter(receipt -> !receipt.equals(manifest) && !receipt.equals(transaction))
                .toList();
        requireCurrent.run();
        var index = inventory.index();
        return new LanceCompactionAuthority.IndexedObserverInput(
                metadata, index.successor(), index.original().fieldId(), members);
    }

    /** Digest for the existing durable observer witness, only after exact independent validation. */
    public static byte[] verifyObserverDigest(LanceCompactionFinalJoin joined,
            LanceFinalizationPlanContext.Expected expected,
            LanceCompactionAuthority.StageSource original, LanceCompactionAuthority.FinalPublication publication,
            String registeredWorker, WorkerExecutionIdentity live) {
        verifyObserver(joined, expected, original, publication, registeredWorker, live);
        return joined.digest();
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
}
