package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

/** Private exact successor callback; the SDK must never rebase after an uncertain original publication. */
final class PaimonPreparedCompactionCommit implements SnapshotCommit {
    @FunctionalInterface
    interface Candidate {
        PaimonSharedObjectFileIO open(Snapshot snapshot) throws IOException;
    }

    private final PaimonStagedObject.Plan plan;
    private final String baseUuid;

    @FunctionalInterface
    private interface CandidateProof {
        PaimonSnapshotCommitPolicy.VerifiedSelection verify(PaimonSnapshotCommitPolicy.Head head,
                Snapshot snapshot, PaimonSharedObjectFileIO read, Runnable checkpoint) throws IOException;
    }

    private final CandidateProof proof;
    private final PaimonCompactionAuthority.Preparation owner;
    private final Candidate candidate;
    private final Runnable active;
    private PaimonRetainedPublication result;
    private boolean closed;
    private boolean entered;

    PaimonPreparedCompactionCommit(PaimonStagedObject.Plan plan, String baseUuid, Snapshot original,
            PaimonManifestClosure.Selection originalSelection, List<PaimonCompactionStageMessage.FileEffect> stages,
            PaimonCompactionAuthority.Preparation owner, Candidate candidate, Runnable active) {
        this(plan, baseUuid, owner, candidate, active,
                appendProof(plan.root().schemaFingerprint(), original, originalSelection, stages));
    }

    private PaimonPreparedCompactionCommit(PaimonStagedObject.Plan plan, String baseUuid,
            PaimonCompactionAuthority.Preparation owner, Candidate candidate, Runnable active, CandidateProof proof) {
        this.plan = plan;
        this.baseUuid = baseUuid;
        this.owner = owner;
        this.candidate = candidate;
        this.active = active;
        this.proof = proof;
    }

    /** Same catalog publication callback; fixed-key effects have their independent SDK metadata proof. */
    static PaimonPreparedCompactionCommit fixedPrimaryKey(PaimonStagedObject.Plan plan, String baseUuid,
            Snapshot original, PaimonManifestClosure.FixedPrimaryKeySelection originalSelection,
            List<PaimonCompactionStageMessage.Verified> stages, PaimonCompactionAuthority.Preparation owner,
            Candidate candidate, Runnable active) {
        var settled = List.copyOf(stages);
        return new PaimonPreparedCompactionCommit(plan, baseUuid, owner, candidate, active,
                (head, snapshot, read, checkpoint) -> {
                    var fixed = PaimonSnapshotCommitPolicy.fixedPrimaryKeyCompactionMembership(head,
                            plan.root().schemaFingerprint(), snapshot, read,
                            PaimonManifestClosure.Budget.maximum(), checkpoint);
                    PaimonCompactionDelta.inspectFixedPrimaryKey(fixed.table(), original, originalSelection,
                            snapshot, fixed.inventory(), settled, checkpoint);
                    return fixed.sealed();
                });
    }

    /** Independent candidate membership and SDK DV index effects share the original publication owner. */
    static PaimonPreparedCompactionCommit fixedMow(PaimonStagedObject.Plan plan, String baseUuid,
            Snapshot original, PaimonManifestClosure.MowSelection selection,
            List<PaimonCompactionStageMessage.Verified> stages, PaimonCompactionAuthority.Preparation owner,
            Candidate candidate, Runnable active) {
        var settled = List.copyOf(stages);
        return new PaimonPreparedCompactionCommit(plan, baseUuid, owner, candidate, active,
                (head, snapshot, read, checkpoint) -> {
                    var bound = PaimonRetainedSchema.open(head, plan.root().schemaFingerprint(), snapshot, read,
                            PaimonManifestClosure.Budget.maximum());
                    var mow = PaimonSnapshotCommitPolicy.mowReadMembership(head, snapshot, bound, read, checkpoint);
                    PaimonCompactionDelta.inspectMow(mow.table(), original, selection,
                            snapshot, mow.inventory(), settled, checkpoint);
                    return mow.sealed();
                });
    }

    /** Same catalog publication callback with the separately proven dynamic hash-index closure. */
    static PaimonPreparedCompactionCommit dynamicHash(PaimonStagedObject.Plan plan, String baseUuid,
            Snapshot original, PaimonSnapshotCommitPolicy.VerifiedDynamicHash verified,
            List<PaimonCompactionStageMessage.Verified> stages, PaimonCompactionAuthority.Preparation owner,
            Candidate candidate, Runnable active) {
        var settled = List.copyOf(stages);
        return new PaimonPreparedCompactionCommit(plan, baseUuid, owner, candidate, active,
                (head, snapshot, read, checkpoint) -> PaimonSnapshotCommitPolicy.dynamicHashCompactionMembership(
                        head, original, snapshot, verified, read, settled, checkpoint));
    }

    /** Compare authoritative versions of both data and LOOKUP changelog before the same catalog CAS. */
    static PaimonPreparedCompactionCommit lookupMor(PaimonStagedObject.Plan plan, String baseUuid,
            Snapshot original, PaimonSnapshotCommitPolicy.VerifiedLookupMor verified,
            List<org.apache.paimon.table.sink.CommitMessageImpl> stages, PaimonCompactionAuthority.Preparation owner,
            Candidate candidate, Runnable active) {
        var settled = List.copyOf(stages);
        return new PaimonPreparedCompactionCommit(plan, baseUuid, owner, candidate, active,
                (head, snapshot, read, checkpoint) -> PaimonSnapshotCommitPolicy.lookupMorCompactionMembership(
                        head, original, snapshot, verified, read, settled, checkpoint));
    }

    private static CandidateProof appendProof(String schemaFingerprint, Snapshot original,
            PaimonManifestClosure.Selection originalSelection,
            List<PaimonCompactionStageMessage.FileEffect> stages) {
        var settled = List.copyOf(stages);
        return (head, snapshot, read, checkpoint) -> {
            var selection = PaimonSnapshotCommitPolicy.compactionMembership(head,
                    schemaFingerprint, snapshot, read, PaimonManifestClosure.Budget.maximum(), checkpoint);
            var manifest = new PaimonManifestClosure.Selection(selection.receipts().stream()
                    .map(row -> new CatalogObjectMembership.Required(row.uri(), row.bytes())).toList(),
                    selection.dataFiles());
            PaimonCompactionDelta.inspect(original, originalSelection, snapshot, manifest, settled,
                    PaimonCompactionCheckpoint.progress(checkpoint));
            return selection;
        };
    }

    @Override
    public synchronized boolean commit(String suppliedBase, Snapshot snapshot, String branch,
            List<PartitionStatistics> stats) throws Exception {
        if (closed || entered) {
            throw new IllegalStateException("Original Paimon compact callback already entered or closed");
        }
        entered = true;
        active.run();
        var head = PaimonCatalogAppendSession.head(plan.root(), plan.parentRevision(), plan.parentSnapshot());
        PaimonSnapshotCommitPolicy.requireSdkBase(head, baseUuid, suppliedBase, snapshot,
                PaimonAcceptedRequestKind.COMPACT);
        if (!plan.root().branch().equals(branch) || !plan.fingerprint().equals(snapshot.commitUser())
                || snapshot.id() != Math.addExact(plan.parentSnapshot(), 1)) {
            throw new IllegalArgumentException("SDK compact changed the original catalog plan");
        }
        PaimonSnapshotCommitPolicy.requireUnmarked(snapshot);
        PaimonCatalogProposal proposal;
        List<CatalogObjectMembership.Receipt> members;
        try (var read = candidate.open(snapshot)) {
            var selection = proof.verify(head, snapshot, read, active);
            var marked = PaimonSnapshotCommitPolicy.mark(snapshot,
                    PaimonSnapshotCommitPolicy.properties(head, selection.membership(), true));
            var request = new CommitTableRequest(head.tableId().toString(), baseUuid, marked,
                    stats == null ? null : List.copyOf(stats));
            var claim = new PaimonSnapshotCommitPolicy.Claim(plan.fingerprint(),
                    PaimonSnapshotCommitPolicy.requestDigest(request));
            proposal = PaimonSnapshotCommitPolicy.proposal(head, claim, selection.membership(), request,
                    PaimonAcceptedRequestKind.COMPACT);
            members = selection.receipts();
        }
        active.run();
        owner.retain(proposal, members);
        // Retention can outlive this attempt. Leave the same durable proposal for recovery
        // instead of crossing the publication boundary after the original caller stopped.
        active.run();
        result = requirePublished(plan, proposal, owner.publish(proposal));
        if (result.memberCount() != members.size()) {
            throw new IllegalStateException(
                    "Published Paimon compact membership count differs from the original closure");
        }
        return true;
    }

    static void requireProposal(PaimonStagedObject.Plan plan, String baseUuid, PaimonCatalogProposal proposal) {
        var head = PaimonCatalogAppendSession.head(plan.root(), plan.parentRevision(), plan.parentSnapshot());
        var request = JsonSerdeUtil.fromJson(new String(proposal.requestWire(), StandardCharsets.UTF_8),
                CommitTableRequest.class);
        var snapshot = request.getSnapshot();
        PaimonSnapshotCommitPolicy.requireSdkBase(head, baseUuid, request.getBaseSnapshotUuid(), snapshot,
                PaimonAcceptedRequestKind.COMPACT);
        PaimonSnapshotCommitPolicy.requireCompactionHistory(snapshot, true);
        if (!proposal.tableUuid().equals(head.tableId()) || !proposal.branch().equals(head.branch())
                || !proposal.parentRevision().equals(head.revision()) || proposal.parentSnapshot() != head.snapshotId()
                || !proposal.scope().equals(head.scope()) || !proposal.fingerprint().equals(plan.fingerprint())
                || !plan.fingerprint().equals(snapshot.commitUser()) || snapshot.id() != head.snapshotId() + 1
                || snapshot.schemaId() != plan.root().schemaId()
                || !request.getTableId().equals(head.tableId().toString())
                || !Sha256Digests.equalSha256(proposal.requestDigest(),
                        PaimonSnapshotCommitPolicy.requestDigest(request))
                || !PaimonSnapshotCommitPolicy.attests(head, proposal, snapshot)) {
            throw new IllegalArgumentException("Original retained Paimon compact proposal differs from its SDK plan");
        }
    }

    static PaimonRetainedPublication requirePublished(PaimonStagedObject.Plan plan, PaimonCatalogProposal proposal,
            PaimonRetainedPublication accepted) {
        Objects.requireNonNull(accepted);
        if (!accepted.root().equals(plan.root()) || accepted.snapshot() != plan.parentSnapshot() + 1
                || !accepted.fingerprint().equals(plan.fingerprint())
                || !accepted.requestSha256().equals(proposal.requestDigest())
                || !accepted.membershipSha256().equals(proposal.membershipDigest())) {
            throw new IllegalStateException("Paimon compact publication differs from the original prepared successor");
        }
        return accepted;
    }

    synchronized PaimonRetainedPublication result() {
        if (result == null) throw new IllegalStateException("SDK did not publish the original compact successor");
        return result;
    }

    @Override public synchronized void close() { closed = true; }
}
