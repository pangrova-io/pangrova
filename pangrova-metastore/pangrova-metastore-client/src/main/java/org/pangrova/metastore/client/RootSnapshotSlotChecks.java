package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRootSnapshotSlotRequest;
import org.pangrova.protocol.meta.v1.RootFloorAdvanceAttempt;
import org.pangrova.protocol.meta.v1.RootScopeRecoveryAttempt;
import org.pangrova.protocol.meta.v1.RootScopedArchiveAuthority;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotObservation;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotVersion;

import java.time.DateTimeException;
import java.time.Instant;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** Validate a single ReadIndex observation. These records are never an authorization cache. */
final class RootSnapshotSlotChecks {
    static final ByteString WORKER_SCOPE = ByteString.copyFromUtf8("system/worker-registry/v1");
    static final ByteString EXECUTION_SCOPE = ByteString.copyFromUtf8("system/execution-owner/v1");
    static final ByteString SHUFFLE_SCOPE = ByteString.copyFromUtf8("system/shuffle-custody/v1");
    private static final ByteString ZERO = ByteString.copyFrom(new byte[32]);

    private RootSnapshotSlotChecks() {}

    static boolean terminalScope(ByteString scope) {
        return WORKER_SCOPE.equals(scope) || EXECUTION_SCOPE.equals(scope)
                || SourceBootstrapCodec.SOURCE_SCOPE.equals(scope);
    }

    static void requireObservation(ReadRootSnapshotSlotRequest request, RootSnapshotSlotObservation slot,
            Instant deadline) {
        if (request.hasRole() != slot.hasRole() || request.hasGrant() != slot.hasGrant()
                || !request.getGrant().equals(slot.getGrant())) {
            throw invalid("Changed root snapshot slot selector");
        }
        var applied = slot.getApplied();
        ReadObservationChecks.requireReadCut(request.getTargetRoute(), slot.getRoute(), applied,
                slot.getObservedAt(), deadline);
        if (Long.compareUnsigned(applied.getIndex(), request.getRootRoute().getDirectoryRevision()) < 0) {
            throw invalid("Snapshot read precedes the root route");
        }
        boolean root = request.getRootRoute().getScopeId().equals(slot.getRoute().getScopeId());
        boolean selected = request.getIncludeArchiveSelection();
        if (request.hasIncludeArchiveSelection() != selected
                || selected != slot.hasScopedArchive() || selected != slot.hasPolicyRecordSha256()) {
            throw invalid("Missing or unsolicited archive selection");
        }
        if (selected) {
            if (root || !slot.hasRole() || !terminalScope(slot.getRoute().getScopeId())) {
                throw invalid("Archive selection requires a terminal role");
            }
            witness(slot.getScopedArchive(), applied);
            digest(slot.getPolicyRecordSha256());
            // ScopeRecoveryQualified.created.index is the route revision.
            if (Long.compareUnsigned(slot.getScopedArchive().getActivated().getIndex(),
                    slot.getRoute().getDirectoryRevision()) <= 0) {
                throw invalid("Scoped archive activation does not follow provisioning");
            }
        }
        if (slot.hasCurrent()) {
            var current = slot.getCurrent();
            version(slot, current);
            switch (current.getUsageCase()) {
                case ORDINARY -> {
                    if (!root) throw invalid("Ordinary root version for a non-root scope");
                }
                case QUALIFIED -> {
                    var q = current.getQualified();
                    attempt(q.getAttempt(), current);
                    qualification(current, q.getFloor(), q.getActivated(), q.getProofSha256(), applied);
                }
                case QUALIFIED_ADVANCE -> {
                    var q = current.getQualifiedAdvance();
                    attempt(q.getAttempt(), current);
                    qualification(current, q.getFloor(), q.getActivated(), q.getProofSha256(), applied);
                }
                default -> throw invalid("Invalid current snapshot usage");
            }
        }
        if (slot.hasPending()) {
            var pending = slot.getPending();
            version(slot, pending);
            if (pending.hasPending() && request.hasExpectedAttempt()
                    && pending.getPending().equals(request.getExpectedAttempt())) {
                attempt(pending.getPending(), pending);
            } else if (pending.hasPendingAdvance() && request.hasExpectedFloorAdvance()
                    && pending.getPendingAdvance().equals(request.getExpectedFloorAdvance())) {
                attempt(pending.getPendingAdvance(), pending);
            } else {
                throw invalid("Unexpected pending snapshot attempt");
            }
            if (slot.hasCurrent() && !MetaWireCodec.later(slot.getCurrent().getChanged(), pending.getIssued())) {
                throw invalid("Pending snapshot version does not follow current version");
            }
        }
        if (slot.hasOrdinaryScoped()) {
            var ordinary = slot.getOrdinaryScoped();
            version(slot, ordinary);
            if (root) {
                if (!ordinary.hasRootOrdinary()) throw invalid("Invalid ordinary root snapshot version");
            } else {
                if (!ordinary.hasScopedOrdinary()) throw invalid("Missing scoped snapshot witness");
                // This can be historical, including a revoked or superseded
                // version. Never use it in place of a fresh selection.
                witness(ordinary.getScopedOrdinary(), ordinary.getIssued());
            }
        }
    }

    private static void witness(RootScopedArchiveAuthority witness, RaftLogId cut) {
        digest(witness.getQualificationSha256());
        digest(witness.getPolicyConfigSha256());
        covers(witness.getActivated(), cut);
    }

    private static void version(RootSnapshotSlotObservation slot, RootSnapshotSlotVersion version) {
        digest(version.getRecordSha256());
        digest(version.getCertificateSha256());
        covers(version.getIssued(), version.getChanged());
        covers(version.getChanged(), slot.getApplied());
        if (!version.hasActive() || version.getActive() && !version.getIssued().equals(version.getChanged())) {
            throw invalid("Invalid snapshot version state");
        }
        try {
            if (MetaWireCodec.decodeInstant(version.getExpiresAt()).getNano() % 1000 != 0) {
                throw invalid("Invalid snapshot expiry precision");
            }
        } catch (IllegalArgumentException | DateTimeException malformed) {
            throw invalid("Invalid snapshot version expiry");
        }
        if (slot.hasRole()) {
            var role = version.getRole();
            if (!role.hasCapabilities() || role.getCapabilities() == 0 || (role.getCapabilities() & ~3) != 0) {
                throw invalid("Invalid snapshot role capabilities");
            }
        } else {
            var grant = version.getGrant();
            // The selector is the exact live placement. Historical versions in
            // that node's slot can predate a storage replacement and remain
            // observable for CAS. They cannot authorize the new generation.
            var recorded = grant.getTarget();
            var selected = slot.getGrant();
            if (!recorded.getClusterIncarnation().equals(selected.getClusterIncarnation())
                    || !recorded.getGroupId().equals(selected.getGroupId())
                    || !recorded.hasNodeId() || recorded.getNodeId() != selected.getNodeId()
                    || !recorded.hasStorageGeneration() || recorded.getStorageGeneration() == 0) {
                throw invalid("Changed snapshot grant identity");
            }
            digest(grant.getRoleSha256());
            covers(version.getIssued(), grant.getMaximumTarget());
        }
    }

    private static void attempt(RootScopeRecoveryAttempt attempt, RootSnapshotSlotVersion version) {
        if (attempt.getPendingScopeId().isEmpty() || attempt.getPendingScopeId().size() > 128) {
            throw invalid("Invalid recovery scope identity");
        }
        requireRecovery(attempt.getCreated(), version);
    }

    private static void attempt(RootFloorAdvanceAttempt attempt, RootSnapshotSlotVersion version) {
        digest(attempt.getPendingSha256());
        requireRecovery(attempt.getCreated(), version);
    }

    private static void requireRecovery(RaftLogId created, RootSnapshotSlotVersion version) {
        log(created);
        if (!MetaWireCodec.later(created, version.getIssued())
                || version.hasRole() && version.getRole().getCapabilities() != 1) {
            throw invalid("Invalid snapshot recovery version");
        }
    }

    private static void qualification(RootSnapshotSlotVersion version, RaftLogId floor, RaftLogId activated,
            ByteString proof, RaftLogId applied) {
        digest(proof);
        covers(version.getIssued(), floor);
        covers(version.getChanged(), activated);
        covers(activated, applied);
        if (!MetaWireCodec.later(floor, activated)) throw invalid("Invalid root snapshot recovery floor");
    }

    private static void digest(ByteString bytes) {
        if (bytes.size() != 32 || bytes.equals(ZERO)) throw invalid("Invalid root snapshot digest");
    }

    private static void log(RaftLogId value) {
        if (!value.hasTerm() || !value.hasNodeId() || !value.hasIndex() || value.getIndex() == 0) {
            throw invalid("Incomplete root snapshot log identity");
        }
    }

    private static void covers(RaftLogId previous, RaftLogId next) {
        log(previous);
        log(next);
        if (!MetaWireCodec.covers(previous, next)) throw invalid("Inconsistent snapshot log identity");
    }
}
