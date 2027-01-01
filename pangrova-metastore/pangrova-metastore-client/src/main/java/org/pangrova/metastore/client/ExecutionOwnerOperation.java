package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMissing;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;

import java.time.Instant;
import java.util.Optional;

/** One immutable original mutation. Missing on a current read cut does not close an unknown original proposal. */
@Internal
public final class ExecutionOwnerOperation {
    private enum State { UNSENT, ENTERED, SETTLED }

    private final ExecutionOwnerClient client;
    private final ExecutionOwnerMutationRequest original;
    private State state = State.UNSENT;

    ExecutionOwnerOperation(ExecutionOwnerClient client, ExecutionOwnerMutationRequest original) {
        this.client = client;
        this.original = original;
    }

    public ExecutionOwnerMutationRequest original() { return original.toBuilder().build(); }

    /** This action cannot grant, transfer, renew or release execution ownership. */
    public boolean isCoordinatorWork() {
        return original.hasReserveCoordinatorWork() || original.hasExitCoordinatorWork();
    }

    /** A seal records a cleanup decision without granting or retiring the execution. */
    public boolean isShuffleSeal() { return original.hasSealShuffle(); }

    boolean allowsRenewal() { return isCoordinatorWork() || isShuffleSeal(); }

    boolean isQualityRecovery() { return original.hasCloseExpiredScheduledQuality(); }

    boolean isLeadership() { return ExecutionOwnerIntentCodec.leadership(original); }

    boolean isRenewal() { return original.hasRenewOwned(); }

    /** Local rejection leaves the original unsent. Once dispatched, it can only be resolved. */
    public synchronized ExecutionOwnerMutationResponse submit() {
        if (state != State.UNSENT) {
            throw new IllegalStateException("Original execution owner operation already entered");
        }
        var result = client.mutate(original, this::enter);
        if (result.hasReceipt() || result.hasRejected() || result.hasScheduledQualityScan()) settle();
        return result;
    }

    /** Fresh status deadline, exact immutable original bytes. Missing/unavailable leaves it entered. */
    public synchronized ResolveExecutionOwnerResponse resolve(Instant deadline) {
        if (state != State.ENTERED) throw new IllegalStateException("No unresolved execution owner operation");
        var status = client.resolve(original, deadline);
        if (status.hasReceipt()) settle();
        return status;
    }

    /**
     * Resolve the exact ownership operation without reissuing it. Each committed change, including
     * an empty claim, records its receipt atomically. A missing receipt is conclusive only when
     * the same registry's committed clock also excludes late application. Callers must check
     * unresolved() before removing the local fence. Work markers require a separate owner proof.
     */
    public synchronized ResolveExecutionOwnerResponse reconcileOwnership(Instant deadline,
            Optional<CoordinatorMembershipSession> membership) {
        if (isCoordinatorWork()) throw new IllegalStateException("Coordinator work requires ownership evidence");
        var status = resolve(deadline);
        if (status.hasMissing() && pastApplyDeadline(status.getMissing(), membership)) settle();
        return status;
    }

    private boolean pastApplyDeadline(ExecutionOwnerMissing missing,
            Optional<CoordinatorMembershipSession> membership) {
        Instant cutoff = MetaWireCodec.decodeInstant(original.getAbsoluteDeadline());
        return !MetaWireCodec.decodeInstant(missing.getObservedAt()).isBefore(cutoff)
                && membership.isPresent()
                && membership.get().provesExecutionDeadline(client, cutoff, missing.getApplied().getIndex());
    }

    /**
     * Only for cleanup of a statement that cannot be dispatched again. A missing receipt alone
     * never closes the operation. A newer grant version or a committed clock floor can rule
     * out late application. The marker must also prove that the original had no effect.
     * Returning true clears the local fence and never grants execution or confirms physical exit.
     */
    public synchronized boolean reconcileCoordinatorWork(Instant deadline,
            Optional<CoordinatorMembershipSession> membership) {
        if (!isCoordinatorWork()) throw new IllegalStateException("Expected a Coordinator work operation");
        var status = resolve(deadline);
        if (status.hasReceipt()) return true;
        if (!status.hasMissing() || !provedNoEffect(status.getMissing(), deadline, membership)) return false;
        settle();
        return true;
    }

    private boolean provedNoEffect(ExecutionOwnerMissing missing, Instant deadline,
            Optional<CoordinatorMembershipSession> membership) {
        var result = client.read(original.getExecutionId(), deadline);
        if (!result.hasObservation() || !result.getObservation().hasOwner()) return false;
        var observation = result.getObservation();
        if (!MetaWireCodec.covers(missing.getApplied(), observation.getApplied())) return false;
        var action = original.hasReserveCoordinatorWork()
                ? original.getReserveCoordinatorWork() : original.getExitCoordinatorWork();
        var expected = action.getExpected();
        var row = observation.getOwner();
        var grant = row.getAnchor();
        if (row.getVersion() < expected.getVersion() || row.getRetired() || row.getRecoveryDrainState() != 0
                || grant.getFencingToken() != expected.getFencingToken()
                || !grant.getOwnerId().equals(expected.getOwnerId())
                || !grant.getOwnerIncarnation().equals(expected.getOwnerIncarnation())) return false;
        if (row.getVersion() == expected.getVersion()) {
            Instant expiry = MetaWireCodec.decodeInstant(grant.getExpiresAt());
            if (expiry.isAfter(MetaWireCodec.decodeInstant(observation.getObservedAt()))
                    || !pastApplyDeadline(missing, membership)) return false;
        }
        if (original.hasReserveCoordinatorWork()) return !row.hasCoordinatorWork();
        var work = row.getCoordinatorWork();
        return row.hasCoordinatorWork() && !work.getExited() && work.getToken() == expected.getFencingToken()
                && work.getDomainId().equals(action.getDomainId())
                && work.getIncarnationId().equals(expected.getOwnerIncarnation());
    }

    private synchronized void enter() {
        client.claim(this, original.getExecutionId());
        state = State.ENTERED;
    }

    private synchronized void settle() {
        client.releaseClaim(this, original.getExecutionId());
        state = State.SETTLED;
    }

    public synchronized boolean unresolved() { return state == State.ENTERED; }
}
