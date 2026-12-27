package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Two independently enrolled Coordinators share one durable tenant reservation. */
final class LiveTenantCapacity {
    private static final String FIRST = "permit-first";
    private static final String SECOND = "permit-second";

    private LiveTenantCapacity() {}

    static void verify(ExecutionOwnerClient first, ExecutionOwnerClient second) {
        var grant = first.begin(acquire(FIRST, "initial"), deadline()).submit();
        assertTrue(grant.hasReceipt(), grant::toString);
        var current = first.read(FIRST, deadline()).getObservation();
        assertEquals(grant.getReceipt().getAnchor(), current.getOwner());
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
        var done = first.begin(request, deadline()).submit();
        assertTrue(done.getReceipt().getAnchor().getRetired(), done::toString);
        var reused = second.begin(acquire(SECOND, "admitted"), deadline()).submit();
        assertTrue(reused.hasReceipt(), reused::toString);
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

    private static Instant deadline() {
        return Instant.now().plusSeconds(5).truncatedTo(ChronoUnit.MICROS);
    }
}
