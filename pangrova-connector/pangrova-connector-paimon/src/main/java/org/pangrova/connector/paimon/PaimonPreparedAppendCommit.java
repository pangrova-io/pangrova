package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.PaimonAppendAuthority;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/**
 * Private Paimon 1.4.1 writer callback. This is the first point where the SDK has assigned its real manifest names.
 * The caller must install an exclusive catalog authority, an independently admitted staging view, and the original
 * fenced journal. Never install on a filesystem catalog or let a REST receiver manufacture a prepare from its body.
 */
final class PaimonPreparedAppendCommit implements SnapshotCommit {
    record Plan(PaimonSnapshotCommitPolicy.Head parent, String baseSnapshotUuid, String schemaFingerprint,
            String fingerprint, PaimonManifestClosure.Budget budget, boolean compactHistory) {
        Plan {
            Objects.requireNonNull(parent);
            Objects.requireNonNull(budget);
            PaimonSnapshotCommitPolicy.requireParentUuid(parent, baseSnapshotUuid);
            if ((parent.snapshotId() == 0 && compactHistory)
                    || !"main".equals(parent.branch()) || !Sha256Digests.isSha256Hex(schemaFingerprint)
                    || !Sha256Digests.isSha256Hex(fingerprint)) {
                throw new IllegalArgumentException("Unsealed catalog-managed Paimon append plan");
            }
        }
    }

    /** Open a dedicated read-only view over independently acknowledged staged and retained versions. */
    @FunctionalInterface interface Staging {
        PaimonSharedObjectFileIO open(Snapshot sdk) throws IOException;
    }

    private final Plan plan;
    private final Staging staging;
    private final PaimonAppendAuthority.Preparations journal;
    private final SnapshotCommit transport;
    private volatile boolean closeRequested;
    private boolean closed;
    private Throwable closeFailure;

    PaimonPreparedAppendCommit(Plan plan, Staging staging, PaimonAppendAuthority.Preparations journal,
            SnapshotCommit transport) {
        this.plan = Objects.requireNonNull(plan);
        this.staging = Objects.requireNonNull(staging);
        this.journal = Objects.requireNonNull(journal);
        this.transport = Objects.requireNonNull(transport);
    }

    @Override
    public synchronized boolean commit(String baseSnapshotUuid, Snapshot snapshot, String branch,
            List<PartitionStatistics> stats) throws Exception {
        requireOpen();
        var parent = plan.parent();
        PaimonSnapshotCommitPolicy.requireSdkBase(parent, plan.baseSnapshotUuid(), baseSnapshotUuid, snapshot);
        if (!parent.branch().equals(branch) || !plan.fingerprint().equals(snapshot.commitUser())
                || snapshot.version() != 3 || snapshot.commitKind() != Snapshot.CommitKind.APPEND
                || parent.snapshotId() == Long.MAX_VALUE || snapshot.id() != parent.snapshotId() + 1) {
            throw new IllegalArgumentException("SDK append changed the original catalog plan");
        }
        PaimonSnapshotCommitPolicy.requireUnmarked(snapshot);
        var prior = journal.restore();
        if (prior.isPresent()) {
            var sealed = restore(prior.orElseThrow());
            var remote = request(snapshot, stats);
            var original = request(PaimonSnapshotCommitPolicy.unmarked(sealed.getSnapshot()), sealed.getStatistics());
            // SDK may encode absent properties as either null or empty. Normalize only that representation.
            remote = request(PaimonSnapshotCommitPolicy.unmarked(remote.getSnapshot()), remote.getStatistics());
            if (!Sha256Digests.equalSha256(PaimonSnapshotCommitPolicy.requestDigest(original),
                    PaimonSnapshotCommitPolicy.requestDigest(remote))) {
                throw new IllegalStateException("A different SDK append is already prepared; do not replan it");
            }
            return publishSdk(sealed);
        }
        CommitTableRequest sealed;
        try (var input = staging.open(snapshot)) {
            var selected = PaimonSnapshotCommitPolicy.appendMembership(parent, plan.schemaFingerprint(),
                    snapshot, input, plan.budget(), plan.compactHistory());
            var withEvidence = PaimonSnapshotCommitPolicy.mark(snapshot,
                    PaimonSnapshotCommitPolicy.properties(parent, selected.membership(), plan.compactHistory()));
            sealed = request(withEvidence, stats);
            var claim = new PaimonSnapshotCommitPolicy.Claim(plan.fingerprint(),
                    PaimonSnapshotCommitPolicy.requestDigest(sealed));
            journal.retain(PaimonSnapshotCommitPolicy.proposal(parent, claim, selected.membership(), sealed),
                    selected.receipts());
        }
        return publishSdk(sealed);
    }

    /** Resolve an uncertain reply from the durable original, not a new SDK candidate, parent, or current object. */
    synchronized boolean retryPrepared() throws Exception {
        requireOpen();
        var prior = journal.restore().orElseThrow(() -> new IllegalStateException("No Paimon prepare to retry"));
        return send(restore(prior));
    }

    private CommitTableRequest restore(PaimonCatalogProposal p) {
        var parent = plan.parent();
        if (!p.tableUuid().equals(parent.tableId()) || !p.branch().equals(parent.branch())
                || !p.parentRevision().equals(parent.revision()) || p.parentSnapshot() != parent.snapshotId()
                || !p.scope().equals(parent.scope()) || !p.fingerprint().equals(plan.fingerprint())) {
            throw new IllegalStateException("Paimon journal restore differs from its original plan");
        }
        var req = JsonSerdeUtil.fromJson(new String(p.requestWire(), StandardCharsets.UTF_8), CommitTableRequest.class);
        PaimonSnapshotCommitPolicy.requireSdkBase(parent, plan.baseSnapshotUuid(), req.getBaseSnapshotUuid(),
                req.getSnapshot());
        PaimonSnapshotCommitPolicy.requireCompactionHistory(req.getSnapshot(), plan.compactHistory());
        if (!Sha256Digests.equalSha256(PaimonSnapshotCommitPolicy.requestDigest(req), p.requestDigest())) {
            throw new IllegalStateException("Retained Paimon wire is not the original typed SDK request");
        }
        return req;
    }

    private CommitTableRequest request(Snapshot snapshot, List<PartitionStatistics> stats) {
        return new CommitTableRequest(plan.parent().tableId().toString(), plan.baseSnapshotUuid(), snapshot,
                stats == null ? null : List.copyOf(stats));
    }

    /** The SDK retries false returns by rebasing; this private exact-parent authority never permits that. */
    private boolean publishSdk(CommitTableRequest sealed) throws Exception {
        if (!send(sealed)) {
            throw new IllegalStateException("Paimon original catalog parent changed");
        }
        return true;
    }

    private boolean send(CommitTableRequest sealed) throws Exception {
        return transport.commit(sealed.getBaseSnapshotUuid(), sealed.getSnapshot(), plan.parent().branch(),
                sealed.getStatistics());
    }

    /** The SDK owns only its borrowed callback. Its quiet close must not own the catalog transport. */
    synchronized SnapshotCommit borrow() {
        requireOpen();
        return new BorrowedCommit(this);
    }

    private void requireOpen() {
        if (closeRequested) throw new IllegalStateException("Paimon catalog commit owner is closed");
    }

    @Override
    public void close() throws Exception {
        // Prevent newly admitted calls even while the owning close waits for the entered commit/replay.
        closeRequested = true;
        synchronized (this) {
            if (!closed) {
                closed = true;
                try {
                    transport.close();
                } catch (Exception | Error failure) {
                    closeFailure = failure;
                    throw failure;
                }
            } else if (closeFailure != null) {
                throw new IllegalStateException("Paimon catalog transport cleanup failed", closeFailure);
            }
        }
    }

    private static final class BorrowedCommit implements SnapshotCommit {
        private final PaimonPreparedAppendCommit owner;
        private boolean closed;

        private BorrowedCommit(PaimonPreparedAppendCommit owner) {
            this.owner = owner;
        }

        @Override
        public synchronized boolean commit(String baseSnapshotUuid, Snapshot snapshot, String branch,
                List<PartitionStatistics> stats) throws Exception {
            if (closed) throw new IllegalStateException("Paimon SDK commit callback is closed");
            return owner.commit(baseSnapshotUuid, snapshot, branch, stats);
        }

        @Override public synchronized void close() { closed = true; }
    }
}
