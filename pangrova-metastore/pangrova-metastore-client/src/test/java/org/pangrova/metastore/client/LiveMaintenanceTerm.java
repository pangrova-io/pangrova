package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.ExecutionAcquireLeadership;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionReleaseLeadership;
import org.pangrova.protocol.meta.v1.ExecutionRenewLeadership;
import org.pangrova.protocol.meta.v1.LeadershipPurpose;
import org.pangrova.protocol.meta.v1.LeadershipTerm;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Two independently admitted processes contend for a single execution-group maintenance term. */
record LiveMaintenanceTerm(LeadershipTerm released, ExecutionOwnerMutationRequest original) {
    static LiveMaintenanceTerm verify(ExecutionOwnerClient first, ExecutionOwnerClient second) {
        assertTrue(first.readLeadershipTerm(LeadershipPurpose.MAINTENANCE_CONTROL, deadline()).getObservation()
                .hasMissing());
        var acquire = first.begin(acquisition("first"), deadline());
        var term = acquire.submit().getReceipt().getLeadership();
        assertTrue(term.getEpoch() > 0);
        assertEquals(term, second.readLeadershipTerm(LeadershipPurpose.MAINTENANCE_CONTROL, deadline())
                .getObservation().getTerm());
        conflict(second, acquisition("competing"));
        var renewal = first.begin(renew("renew", term), deadline()).submit().getReceipt().getLeadership();
        assertEquals(term.getEpoch(), renewal.getEpoch());
        assertEquals(term.getAcquiredAt(), renewal.getAcquiredAt());
        assertTrue(first.begin(release("release", term), deadline()).submit().getReceipt().getLeadership()
                .getReleased());
        var next = second.begin(acquisition("successor"), deadline()).submit().getReceipt().getLeadership();
        assertTrue(next.getEpoch() > term.getEpoch());
        assertNotEquals(term.getHolder(), next.getHolder());
        conflict(first, renew("stale", term));
        conflict(first, release("foreign", next));
        assertEquals(next, first.readLeadershipTerm(LeadershipPurpose.MAINTENANCE_CONTROL, deadline())
                .getObservation().getTerm());
        var end = second.begin(release("finish", next), deadline()).submit().getReceipt().getLeadership();
        assertTrue(end.getReleased());
        return new LiveMaintenanceTerm(end, acquire.original());
    }

    void requirePersisted(ExecutionOwnerClient first) {
        assertEquals(released, first.readLeadershipTerm(LeadershipPurpose.MAINTENANCE_CONTROL, deadline())
                .getObservation().getTerm());
        var former = first.resolve(original, deadline()).getReceipt().getLeadership();
        assertEquals(original.getOwner(), former.getHolder());
        assertTrue(former.getEpoch() > 0 && former.getEpoch() < released.getEpoch());
        assertEquals(released, first.readLeadershipTerm(LeadershipPurpose.MAINTENANCE_CONTROL, deadline())
                .getObservation().getTerm());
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

    static ExecutionOwnerMutationRequest acquisition(String operation) {
        return action(operation).setAcquireLeadership(
                ExecutionAcquireLeadership.newBuilder().setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL)
                        .setLeaseMillis(15000)).build();
    }

    static ExecutionOwnerMutationRequest renew(String operation, LeadershipTerm term) {
        return action(operation).setRenewLeadership(
                ExecutionRenewLeadership.newBuilder().setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL)
                        .setEpoch(term.getEpoch()).setLeaseMillis(15000)).build();
    }

    static ExecutionOwnerMutationRequest release(String operation, LeadershipTerm term) {
        return action(operation).setReleaseLeadership(
                ExecutionReleaseLeadership.newBuilder().setPurpose(LeadershipPurpose.MAINTENANCE_CONTROL)
                        .setEpoch(term.getEpoch())).build();
    }
}
