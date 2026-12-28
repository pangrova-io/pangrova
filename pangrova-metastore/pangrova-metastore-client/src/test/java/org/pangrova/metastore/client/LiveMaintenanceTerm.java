package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.ExecutionAcquireMaintenance;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionReleaseMaintenance;
import org.pangrova.protocol.meta.v1.ExecutionRenewMaintenance;
import org.pangrova.protocol.meta.v1.MaintenanceTerm;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Two independently admitted processes contend for a single execution-group maintenance term. */
record LiveMaintenanceTerm(MaintenanceTerm released, ExecutionOwnerMutationRequest original) {
    static LiveMaintenanceTerm verify(ExecutionOwnerClient first, ExecutionOwnerClient second) {
        assertTrue(first.readMaintenanceTerm(deadline()).getObservation().hasMissing());
        var acquire = first.begin(acquisition("first"), deadline());
        var term = acquire.submit().getReceipt().getMaintenance();
        assertTrue(term.getEpoch() > 0);
        assertEquals(term, second.readMaintenanceTerm(deadline()).getObservation().getTerm());
        conflict(second, acquisition("competing"));
        var renewal = first.begin(renew("renew", term), deadline()).submit().getReceipt().getMaintenance();
        assertEquals(term.getEpoch(), renewal.getEpoch());
        assertEquals(term.getAcquiredAt(), renewal.getAcquiredAt());
        assertTrue(first.begin(release("release", term), deadline()).submit().getReceipt().getMaintenance()
                .getReleased());
        var next = second.begin(acquisition("successor"), deadline()).submit().getReceipt().getMaintenance();
        assertTrue(next.getEpoch() > term.getEpoch());
        assertNotEquals(term.getHolder(), next.getHolder());
        conflict(first, renew("stale", term));
        conflict(first, release("foreign", next));
        assertEquals(next, first.readMaintenanceTerm(deadline()).getObservation().getTerm());
        var end = second.begin(release("finish", next), deadline()).submit().getReceipt().getMaintenance();
        assertTrue(end.getReleased());
        return new LiveMaintenanceTerm(end, acquire.original());
    }

    void requirePersisted(ExecutionOwnerClient first) {
        assertEquals(released, first.readMaintenanceTerm(deadline()).getObservation().getTerm());
        var former = first.resolve(original, deadline()).getReceipt().getMaintenance();
        assertEquals(original.getOwner(), former.getHolder());
        assertTrue(former.getEpoch() > 0 && former.getEpoch() < released.getEpoch());
        assertEquals(released, first.readMaintenanceTerm(deadline()).getObservation().getTerm());
    }

    private static Instant deadline() {
        return Instant.now().plusSeconds(10);
    }

    private static void conflict(ExecutionOwnerClient client, ExecutionOwnerMutationRequest request) {
        var response = client.begin(request, deadline()).submit();
        assertEquals(ExecutionOwnerRejected.Reason.CONFLICT, response.getRejected().getReason(), response::toString);
    }

    private static ExecutionOwnerMutationRequest.Builder action(String operation) {
        return ExecutionOwnerMutationRequest.newBuilder()
                .setOperationId(ByteString.copyFromUtf8("maintenance-" + operation));
    }

    private static ExecutionOwnerMutationRequest acquisition(String operation) {
        return action(operation).setAcquireMaintenance(
                ExecutionAcquireMaintenance.newBuilder().setLeaseMillis(15000)).build();
    }

    private static ExecutionOwnerMutationRequest renew(String operation, MaintenanceTerm term) {
        return action(operation).setRenewMaintenance(
                ExecutionRenewMaintenance.newBuilder().setEpoch(term.getEpoch()).setLeaseMillis(15000)).build();
    }

    private static ExecutionOwnerMutationRequest release(String operation, MaintenanceTerm term) {
        return action(operation).setReleaseMaintenance(
                ExecutionReleaseMaintenance.newBuilder().setEpoch(term.getEpoch())).build();
    }
}
