package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionCoordinatorWorkAction;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Exact local process and grant evidence shared by statement reservation and physical exit. */
final class MetaCoordinatorWork {
    private final ProcessIncarnationStore.Identity process;
    private final int maxAnchors;
    private final Map<String, Admission> deadlines = new HashMap<>();

    // Local deadlines can only shorten a request. The execution group verifies Work, the journal and
    // the original issuer admission together in the transaction that acquires the quality child.
    private record Admission(ExecutionAnchor grant, Instant expiry) {}

    MetaCoordinatorWork(ProcessIncarnationStore.Identity process, int maxAnchors) {
        this.process = Objects.requireNonNull(process, "Coordinator process identity");
        this.maxAnchors = maxAnchors;
    }

    synchronized void reserved(ExecutionAnchor grant, Instant admissionExpiry) {
        if (deadlines.size() >= maxAnchors && !deadlines.containsKey(grant.executionId())) {
            var now = Instant.now();
            deadlines.values().removeIf(value -> !value.expiry().isAfter(now));
            if (deadlines.size() >= maxAnchors) {
                throw new IllegalStateException("Coordinator work exceeds the execution roster");
            }
        }
        deadlines.put(grant.executionId(), new Admission(grant, admissionExpiry));
    }

    synchronized Instant dispatchDeadline(ExecutionAnchor parent, Instant operationDeadline) {
        var entry = deadlines.get(parent.executionId());
        Instant limit = parent.expiresAt();
        if (entry != null && MetaExecutionGrants.sameGrant(parent, entry.grant())
                && entry.expiry().isBefore(limit)) {
            limit = entry.expiry();
        }
        return limit.isBefore(operationDeadline) ? limit : operationDeadline;
    }

    synchronized void exited(ExecutionAnchor grant) {
        var entry = deadlines.get(grant.executionId());
        if (entry != null && MetaExecutionGrants.sameGrant(grant, entry.grant())) {
            deadlines.remove(grant.executionId());
        }
    }

    synchronized void yieldedAll() {
        deadlines.clear();
    }

    ExecutionCoordinatorWorkAction action(ExecutionExpectedOwner expected) {
        if (!process.incarnationId().equals(expected.getOwnerIncarnation())) {
            throw new IllegalStateException("Coordinator work requires this process incarnation");
        }
        return ExecutionCoordinatorWorkAction.newBuilder().setExpected(expected)
                .setDomainId(process.ownershipDomainId()).build();
    }

    // Unlike ExecutionAnchor, the persisted row can have a zero-length lease after a same-tick yield.
    boolean matches(ExecutionAnchor grant, PersistedExecutionOwnership owner) {
        var value = owner.getAnchor();
        return !owner.getRetired() && !owner.hasQualityParent() && owner.getRecoveryDrainState() == 0
                && grant.executionId().equals(value.getExecutionId())
                && grant.ownerId().equals(value.getOwnerId())
                && grant.ownerIncarnation().equals(value.getOwnerIncarnation())
                && process.incarnationId().equals(value.getOwnerIncarnation())
                && grant.fencingToken() == value.getFencingToken()
                && grant.acquiredAt().getEpochSecond() == value.getAcquiredAt().getEpochSecond()
                && grant.acquiredAt().getNano() == value.getAcquiredAt().getNano();
    }

    boolean canReserveAfterRenewal(ExecutionAnchor grant, ExecutionOwnershipObservation previous,
            ExecutionOwnershipObservation current) {
        var before = previous.getOwner();
        var renewed = current.getOwner();
        return current.hasOwner() && MetaWireCodec.later(previous.getApplied(), current.getApplied())
                && MetaExecutionGrants.TenantCharge.of(before).matches(renewed)
                && matches(grant, renewed) && !renewed.hasCoordinatorWork()
                && renewed.getVersion() > before.getVersion()
                && MetaWireCodec.decodeInstant(renewed.getAnchor().getExpiresAt())
                        .isAfter(MetaWireCodec.decodeInstant(before.getAnchor().getExpiresAt()));
    }

    enum ExitSuccessor { RENEWED, EXITED, UNPROVEN }

    /** Only one transition from the original, exact pending marker can explain a rejected exit. */
    ExitSuccessor exitSuccessor(ExecutionAnchor grant, ExecutionOwnershipObservation previous,
            ExecutionOwnershipObservation current) {
        var before = previous.getOwner();
        var after = current.getOwner();
        if (!previous.hasOwner() || !current.hasOwner() || !matches(grant, before) || !ownsMarker(before)
                || before.getCoordinatorWork().getExited() || before.getVersion() == Long.MAX_VALUE
                || !MetaWireCodec.later(previous.getApplied(), current.getApplied())
                || !grant.expiresAt().equals(MetaWireCodec.decodeInstant(before.getAnchor().getExpiresAt()))) {
            return ExitSuccessor.UNPROVEN;
        }
        var next = before.toBuilder().setVersion(before.getVersion() + 1);
        if (after.getCoordinatorWork().getExited()) {
            next.setCoordinatorWork(before.getCoordinatorWork().toBuilder().setExited(true));
            return next.build().equals(after) ? ExitSuccessor.EXITED : ExitSuccessor.UNPROVEN;
        }
        var expiry = after.getAnchor().getExpiresAt();
        next.setAnchor(before.getAnchor().toBuilder().setExpiresAt(expiry));
        return next.build().equals(after) && MetaWireCodec.decodeInstant(expiry).isAfter(grant.expiresAt())
                ? ExitSuccessor.RENEWED : ExitSuccessor.UNPROVEN;
    }

    boolean ownsMarker(PersistedExecutionOwnership owner) {
        var work = owner.getCoordinatorWork();
        return owner.hasCoordinatorWork() && work.getToken() == owner.getAnchor().getFencingToken()
                && process.ownershipDomainId().equals(work.getDomainId())
                && process.incarnationId().equals(work.getIncarnationId());
    }

    // The SDK checks the original action, version step, process, token, domain and exit state.
    // The store also holds the exact read cut and the two lease timestamps outside that action.
    static void requireCommitted(ExecutionOwnerMutationResponse response, ExecutionOwnershipObservation before) {
        var receipt = response.getReceipt();
        var persisted = receipt.getAnchor();
        if (!receipt.hasAnchor() || !persisted.getAnchor().equals(before.getOwner().getAnchor())
                || !MetaExecutionGrants.TenantCharge.of(before.getOwner()).matches(persisted)
                || Long.compareUnsigned(receipt.getAppliedRevision(), before.getApplied().getIndex()) <= 0) {
            throw new IllegalStateException("Coordinator work receipt changed its grant or predates the command");
        }
    }

    void requireExit(ExecutionOwnershipObservation after, ExecutionOwnerMutationResponse response) {
        var current = after.getOwner();
        var confirmed = response.getReceipt().getAnchor();
        if (!MetaExecutionGrants.TenantCharge.of(confirmed).matches(current)
                || current.getVersion() < confirmed.getVersion() || !ownsMarker(current)
                || !current.getCoordinatorWork().getExited()) {
            throw new IllegalStateException("Coordinator physical exit is not confirmed on the current grant");
        }
    }
}
