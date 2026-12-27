package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Two independently enrolled Coordinators share one durable tenant reservation. */
final class LiveTenantCapacity {
    private static final String FIRST = "permit-first";
    private static final String SECOND = "permit-second";

    private LiveTenantCapacity() {}

    static void verify(ExecutionOwnerClient first, ExecutionOwnerClient second, MetaClientConfig coordinatorTls,
            MetaRoute execution) throws Exception {
        var action = acquire(FIRST, "initial");
        var originalDeadline = deadline();
        var original = first.begin(action, originalDeadline).original();
        var missing = first.resolve(original, deadline());
        assertTrue(missing.hasMissing(), missing::toString);
        var grant = LostExecutionOwnerReply.verify(coordinatorTls, execution, action, original);
        requireConflict(first, action, originalDeadline, original);
        var current = first.read(FIRST, deadline()).getObservation();
        assertEquals(grant.getAnchor(), current.getOwner());
        assertTrue(current.getRetirementReady());
        var blocked = second.begin(acquire(SECOND, "contended"), deadline()).submit();
        assertEquals(ExecutionOwnerRejected.Reason.TENANT_CAPACITY, blocked.getRejected().getReason(),
                blocked::toString);
        var absent = second.read(SECOND, deadline()).getObservation();
        assertTrue(absent.hasMissing());
        assertFalse(absent.getRetirementReady());
        var anchor = current.getOwner().getAnchor();
        var old = ExecutionExpectedOwner.newBuilder().setOwnerId(anchor.getOwnerId())
                .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(anchor.getFencingToken())
                .setVersion(current.getOwner().getVersion());
        var request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(FIRST)
                .setOperationId(ByteString.copyFromUtf8("retire-first"))
                .setRetireOwner(ExecutionRetireOwner.newBuilder().setExpected(old)).build();
        var retirement = first.begin(request, deadline());
        var done = retirement.submit();
        assertTrue(done.getReceipt().getAnchor().getRetired(), done::toString);
        assertEquals(done.getReceipt(), first.resolve(retirement.original(), deadline()).getReceipt());
        assertEquals(grant, first.resolve(original, deadline()).getReceipt());
        assertEquals(done.getReceipt().getAnchor(), first.read(FIRST, deadline()).getObservation().getOwner());
        var reused = second.begin(acquire(SECOND, "admitted"), deadline()).submit();
        assertTrue(reused.hasReceipt(), reused::toString);
    }

    private static void requireConflict(ExecutionOwnerClient client, ExecutionOwnerMutationRequest action,
            Instant originalDeadline, ExecutionOwnerMutationRequest original) {
        // Keep operation, owner and deadline fixed. The SDK recomputes a valid digest for a different permit.
        var changed = action.toBuilder();
        changed.getAcquireFreshBuilder().getTenantPermitBuilder().setMaxConcurrentQueries(2);
        var conflict = client.begin(changed.build(), originalDeadline);
        assertEquals(original.getOperationId(), conflict.original().getOperationId());
        assertNotEquals(original.getIntentSha256(), conflict.original().getIntentSha256());
        requireDenied(client, conflict.original());
        requireDenied(client, client.begin(action, originalDeadline.plusMillis(1)).original());
        var rejected = conflict.submit();
        assertEquals(ExecutionOwnerRejected.Reason.CONFLICT, rejected.getRejected().getReason(), rejected::toString);
    }

    private static void requireDenied(ExecutionOwnerClient client, ExecutionOwnerMutationRequest changed) {
        var denied = client.resolve(changed, deadline());
        assertEquals(CurrentAnchorUnavailable.Reason.PERMISSION_DENIED, denied.getUnavailable().getReason(),
                denied::toString);
    }

    static void requirePersisted(ExecutionOwnerClient client) {
        var retired = client.read(FIRST, deadline()).getObservation();
        assertTrue(retired.getOwner().getRetired(), retired::toString);
        assertFalse(retired.getRetirementReady());
        var active = client.read(SECOND, deadline()).getObservation();
        assertTrue(active.hasOwner(), active::toString);
        assertFalse(active.getOwner().getRetired());
    }

    private static ExecutionOwnerMutationRequest acquire(String id, String operation) {
        return ExecutionOwnerMutationRequest.newBuilder().setExecutionId(id)
                .setOperationId(ByteString.copyFromUtf8("tenant-" + operation))
                .setAcquireFresh(ExecutionAcquireFresh.newBuilder().setLeaseMillis(60_000)
                        .setTenantPermit(ExecutionTenantPermit.newBuilder()
                                .setTenantId("tenant-a").setMaxConcurrentQueries(1))).build();
    }

    static Instant deadline() {
        return Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS);
    }
}
