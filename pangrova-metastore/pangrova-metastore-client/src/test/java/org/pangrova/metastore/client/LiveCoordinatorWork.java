package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.ExecutionCoordinatorWork;
import org.pangrova.protocol.meta.v1.ExecutionCoordinatorWorkAction;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected.Reason;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Actual execution-owner CAS and historical receipts for a single local Coordinator dispatch. */
record LiveCoordinatorWork(ExecutionOwnerClient owners, Instant deadline) {
    private static final String DOMAIN = "12345678-1234-4234-9234-123456789abc";
    private static final String OTHER_DOMAIN = "12345678-1234-4234-9234-123456789abd";

    enum ExitOrder { BEFORE_TERMINAL, AFTER_TERMINAL }

    record Step(ExecutionOwnerMutationRequest original, ExecutionOwnerMutationReceipt receipt) {
        PersistedExecutionOwnership state() { return receipt.getAnchor(); }
        long revision() { return receipt.getAppliedRevision(); }

        void requireKnown(ExecutionOwnerClient owners, Instant statusDeadline) {
            var resolved = owners.resolve(original, statusDeadline);
            assertEquals(receipt, resolved.getReceipt(), resolved::toString);
        }
    }

    record History(Step reservation, Step exit, Step retirement) {
        void requirePersisted(ExecutionOwnerClient owners, Instant deadline) {
            var query = retirement.original().getExecutionId();
            var current = owners.read(query, deadline).getObservation();
            assertEquals(retirement.state(), current.getOwner());
            assertFalse(current.getRetirementReady());
            reservation.requireKnown(owners, deadline);
            exit.requireKnown(owners, deadline);
            retirement.requireKnown(owners, deadline);
        }
    }

    PersistedExecutionOwnership requireMissingJournalDenied(String query) {
        var current = owners.read(query, deadline).getObservation();
        assertTrue(current.hasOwner(), current::toString);
        var grant = current.getOwner();
        assertFalse(grant.hasCoordinatorWork());
        reject(request(grant, "unaccepted").setReserveCoordinatorWork(action(grant, DOMAIN)), Reason.PERMISSION_DENIED);
        return grant;
    }

    Step reserve(PersistedExecutionOwnership grant, long acceptedRevision) {
        requireProtected(grant, "pending");
        var reservation = submit(request(grant, "reserve").setReserveCoordinatorWork(action(grant, DOMAIN)),
                acceptedRevision);
        var anchor = grant.getAnchor();
        var marker = ExecutionCoordinatorWork.newBuilder().setDomainId(DOMAIN).setToken(anchor.getFencingToken())
                .setIncarnationId(anchor.getOwnerIncarnation()).setExited(false);
        var active = reservation.state();
        assertEquals(grant.toBuilder().setVersion(grant.getVersion() + 1).setCoordinatorWork(marker).build(), active);
        // A different operation ID tests the selected work marker, not receipt replay.
        reject(request(active, "duplicate").setReserveCoordinatorWork(action(active, DOMAIN)), Reason.CONFLICT);
        reject(request(active, "wrong-domain").setExitCoordinatorWork(action(active, OTHER_DOMAIN)), Reason.CONFLICT);
        reject(request(active, "stale").setExitCoordinatorWork(action(grant, DOMAIN)), Reason.CONFLICT);
        return reservation;
    }

    Step exit(Step reservation, long previous) {
        var active = reservation.state();
        var exit = submit(request(active, "exit").setExitCoordinatorWork(action(active, DOMAIN)), previous);
        var expected = active.toBuilder().setVersion(active.getVersion() + 1)
                .setCoordinatorWork(active.getCoordinatorWork().toBuilder().setExited(true)).build();
        assertEquals(expected, exit.state());
        reject(request(expected, "second-exit").setExitCoordinatorWork(action(expected, DOMAIN)), Reason.CONFLICT);
        return exit;
    }

    void requireProtected(PersistedExecutionOwnership expected, String stage) {
        var current = owners.read(expected.getAnchor().getExecutionId(), deadline).getObservation();
        assertEquals(expected, current.getOwner());
        assertFalse(current.getRetirementReady(), current::toString);
        reject(retireRequest(expected, stage), Reason.PROTECTED);
    }

    History retire(Step reservation, Step exit, long terminalRevision) {
        var state = exit.state();
        var ready = owners.read(state.getAnchor().getExecutionId(), deadline).getObservation();
        assertEquals(state, ready.getOwner());
        assertTrue(ready.getRetirementReady(), ready::toString);
        var retired = submit(retireRequest(state, "finished"), terminalRevision);
        assertTrue(Long.compareUnsigned(retired.revision(), exit.revision()) > 0);
        var expected = state.toBuilder().setVersion(state.getVersion() + 1).setRetired(true);
        expected.getAnchorBuilder().setExpiresAt(retired.state().getAnchor().getExpiresAt());
        assertEquals(expected.build(), retired.state());
        return new History(reservation, exit, retired);
    }

    private Step submit(ExecutionOwnerMutationRequest.Builder request, long previous) {
        var operation = owners.begin(request.build(), deadline);
        var result = operation.submit();
        assertTrue(result.hasReceipt(), result::toString);
        var step = new Step(operation.original(), result.getReceipt());
        assertTrue(Long.compareUnsigned(step.revision(), previous) > 0, result::toString);
        return step;
    }

    private void reject(ExecutionOwnerMutationRequest.Builder request, Reason reason) {
        var result = owners.begin(request.build(), deadline).submit();
        assertEquals(reason, result.getRejected().getReason(), result::toString);
    }

    private static ExecutionOwnerMutationRequest.Builder request(PersistedExecutionOwnership current, String stage) {
        var id = current.getAnchor().getExecutionId();
        return ExecutionOwnerMutationRequest.newBuilder().setExecutionId(id)
                .setOperationId(ByteString.copyFromUtf8(id + "-" + stage));
    }

    private static ExecutionOwnerMutationRequest.Builder retireRequest(PersistedExecutionOwnership current,
            String stage) {
        return request(current, "retire-" + stage)
                .setRetireOwner(ExecutionRetireOwner.newBuilder().setExpected(expected(current)));
    }

    private static ExecutionCoordinatorWorkAction.Builder action(PersistedExecutionOwnership current, String domain) {
        return ExecutionCoordinatorWorkAction.newBuilder().setExpected(expected(current)).setDomainId(domain);
    }

    private static ExecutionExpectedOwner.Builder expected(PersistedExecutionOwnership current) {
        var anchor = current.getAnchor();
        return ExecutionExpectedOwner.newBuilder().setOwnerId(anchor.getOwnerId())
                .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(anchor.getFencingToken())
                .setVersion(current.getVersion());
    }
}
