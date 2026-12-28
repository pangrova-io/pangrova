package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.LiveCoordinatorWork.Step;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionAcquireQualityRead;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected.Reason;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** One live ordinary query lends its occupied tenant slot to one independently fenced quality read. */
record LiveQualityRead(Step grant, Step retirement) {
    static final String PARENT = "quality-parent";
    private static final String CHILD = "quality-read";
    private static final String TENANT = "tenant-a";
    private static final long LEASE = 30_000L;

    static void requireDenied(LiveCoordinatorWork work, PersistedExecutionOwnership parent, String stage) {
        reject(work, parent, stage, parent.getAnchor().getFencingToken(), TENANT, Reason.PERMISSION_DENIED);
    }

    static Step acquire(LiveCoordinatorWork work, Step reservation) {
        var parent = reservation.state();
        var anchor = parent.getAnchor();
        assertEquals(PARENT, anchor.getExecutionId());
        assertEquals(TENANT, parent.getQueryTenant());
        assertTrue(parent.hasCoordinatorWork());
        assertFalse(parent.getCoordinatorWork().getExited());
        assertFalse(parent.hasQualityParent());
        long token = anchor.getFencingToken();
        assertTrue(token > 1);
        reject(work, parent, "stale", token - 1, TENANT, Reason.CONFLICT);
        reject(work, parent, "foreign", token, "tenant-b", Reason.PERMISSION_DENIED);

        var grant = work.submit(acquire(parent, CHILD, token, TENANT), reservation.revision());
        var child = grant.state();
        assertEquals(CHILD, child.getAnchor().getExecutionId());
        assertEquals(anchor.getOwnerId(), child.getAnchor().getOwnerId());
        assertEquals(anchor.getOwnerIncarnation(), child.getAnchor().getOwnerIncarnation());
        assertEquals(PARENT, child.getQualityParent().getExecutionId());
        assertEquals(token, child.getQualityParent().getFencingToken());
        assertEquals(TENANT, child.getQueryTenant());
        assertFalse(child.hasCoordinatorWork());
        assertFalse(child.getRetired());
        assertTrue(child.getAnchor().getFencingToken() > token);
        assertEquals(MetaWireCodec.decodeInstant(child.getAnchor().getAcquiredAt()).plusMillis(LEASE),
                MetaWireCodec.decodeInstant(child.getAnchor().getExpiresAt()));
        grant.requireKnown(work.owners(), work.deadline());
        reject(work, parent, "second", token, TENANT, Reason.CONFLICT);
        reject(work, child, "nested", child.getAnchor().getFencingToken(), TENANT, Reason.PERMISSION_DENIED);
        assertEquals(child, work.requireMissingJournalDenied(CHILD));
        System.out.println("PASS quality child requires live Work, rejects stale token, wrong tenant, "
                + "second child, nested borrowing and child Work, tokens " + token + " -> "
                + child.getAnchor().getFencingToken());
        return grant;
    }

    static LiveQualityRead retire(LiveCoordinatorWork work, Step exit, Step grant) {
        assertTrue(exit.state().getCoordinatorWork().getExited());
        work.requireProtected(exit.state(), "child-pending");
        var ready = work.owners().read(CHILD, work.deadline()).getObservation();
        assertEquals(grant.state(), ready.getOwner());
        assertTrue(ready.getRetirementReady(), ready::toString);
        var retired = work.submit(LiveCoordinatorWork.retireRequest(grant.state(), "drained"), exit.revision());
        var expected = grant.state().toBuilder().setVersion(grant.state().getVersion() + 1).setRetired(true);
        expected.getAnchorBuilder().setExpiresAt(retired.state().getAnchor().getExpiresAt());
        assertEquals(expected.build(), retired.state());
        var history = new LiveQualityRead(grant, retired);
        history.requirePersisted(work.owners(), work.deadline());
        requireDenied(work, exit.state(), "after-exit");
        System.out.println("PASS terminal parent with exited Work remained protected until child retirement at "
                + retired.revision());
        return history;
    }

    void requirePersisted(ExecutionOwnerClient owners, Instant deadline) {
        grant.requireKnown(owners, deadline);
        retirement.requireKnown(owners, deadline);
        var current = owners.read(CHILD, deadline).getObservation();
        assertEquals(retirement.state(), current.getOwner());
        assertFalse(current.getRetirementReady());
    }

    private static void reject(LiveCoordinatorWork work, PersistedExecutionOwnership parent, String suffix,
            long token, String tenant, Reason reason) {
        String child = CHILD + "-" + suffix;
        work.reject(acquire(parent, child, token, tenant), reason);
        var read = work.owners().read(child, work.deadline()).getObservation();
        assertTrue(read.hasMissing(), read::toString);
        assertFalse(read.getRetirementReady());
    }

    private static ExecutionOwnerMutationRequest.Builder acquire(PersistedExecutionOwnership parent,
            String child, long token, String tenant) {
        var request = ExecutionAcquireQualityRead.newBuilder().setParentExecutionId(parent.getAnchor().getExecutionId())
                .setParentFencingToken(token).setTenantId(tenant).setLeaseMillis(LEASE);
        return ExecutionOwnerMutationRequest.newBuilder().setExecutionId(child)
                .setOperationId(ByteString.copyFromUtf8(child + "-acquire")).setAcquireQualityRead(request);
    }
}
