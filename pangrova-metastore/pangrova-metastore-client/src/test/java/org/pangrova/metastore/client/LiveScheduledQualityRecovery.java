package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.RetainedCondition;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.protocol.meta.v1.ExecutionClaimExpired;
import org.pangrova.protocol.meta.v1.ExecutionCloseExpiredScheduledQuality;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.MaintenanceTerm;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A verified draft is recoverable only under a successor term and after the real execution lease expires. */
record LiveScheduledQualityRecovery(ExecutionOwnerClient owners, SourceIssuerAuthorityClient sessions,
        QueryJournalAuthorityClient reader, LiveJournalTransfer transfer, LocalJournalObjects objects,
        EventFields fields, LiveJournalTransfer.Prepared prepared) {
    private static final Duration LIMIT = Duration.ofSeconds(10);

    void requireProtected(MaintenanceTerm old, MaintenanceTerm current, Instant deadline) {
        var rejected = close("stale", old, deadline).submit();
        assertEquals(ExecutionOwnerRejected.Reason.PERMISSION_DENIED, rejected.getRejected().getReason(),
                rejected::toString);
        var early = close("early", current, deadline);
        var empty = early.submit();
        assertTrue(empty.hasScheduledQualityScan(), empty::toString);
        assertFalse(empty.getScheduledQualityScan().hasNext());
        assertFalse(early.unresolved());
        var status = owners.resolve(early.original(), deadline);
        assertTrue(status.hasMissing(), status::toString);
        System.out.println("PASS obsolete maintenance epoch refused and early scheduled scan has no durable receipt");
    }

    Closed verifyAfterExpiry(MaintenanceTerm previous) throws InterruptedException, IOException {
        var expires = fields.owner().anchor().expiresAt();
        var remaining = Duration.between(Instant.now(), expires).toNanos();
        assertTrue(remaining > 0);
        // A relative timeout uses the monotonic clock. The lease uses wall time, which can drift
        // during the minute-long wait. Require both clocks to stay within the original test budget.
        long limit = System.nanoTime() + remaining + LIMIT.toNanos();
        var timer = new CountDownLatch(1);
        do {
            long budget = limit - System.nanoTime();
            assertTrue(budget > 0, "Wall clock did not reach the original execution expiry");
            assertFalse(timer.await(Math.min(remaining, budget), TimeUnit.NANOSECONDS));
            remaining = Duration.between(Instant.now(), expires).toNanos();
        } while (remaining > 0);
        assertFalse(Instant.now().isBefore(expires));
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var term = owners.begin(LiveMaintenanceTerm.acquisition("quality-sweep"), deadline)
                .submit().getReceipt().getMaintenance();
        assertTrue(term.getEpoch() > previous.getEpoch());
        assertEquals(previous.getHolder(), term.getHolder());
        var protectedClaim = claim("protected", deadline);
        assertTrue(protectedClaim.hasClaimedExpired(), protectedClaim::toString);
        assertEquals(0, protectedClaim.getClaimedExpired().getAnchorsCount());
        var operation = close("verified", term, deadline);
        var reply = operation.submit();
        assertTrue(reply.getReceipt().hasScheduledQuality(), reply::toString);
        var receipt = reply.getReceipt();
        var closed = receipt.getScheduledQuality().getClosed();
        assertEquals(fields.owner().anchor().executionId(), closed.getExecutionId());
        var id = fields.eventId();
        assertEquals(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).array()), closed.getEventId());
        assertEquals(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(prepared.commit().selector().draftSha256())),
                closed.getDraftSha256());
        assertEquals(prepared.verified(), closed.getVerifiedRevision());
        assertEquals(receipt, owners.resolve(operation.original(), deadline).getReceipt());
        requireClosed(deadline);
        var blocked = owners.begin(LiveQueryJournal.tenantRequest("quality-still-charged"), deadline).submit();
        assertEquals(ExecutionOwnerRejected.Reason.TENANT_CAPACITY, blocked.getRejected().getReason(), blocked::toString);
        System.out.println("PASS scheduled closure at epoch " + term.getEpoch() + " matched VERIFIED revision "
                + prepared.verified() + " and exact Resolve receipt at " + receipt.getAppliedRevision()
                + ", original NOT_ACCEPTED, conflicting fingerprint rejected and tenant slot retained");
        var next = retireClaim(deadline);
        requireClosed(deadline);
        assertTrue(owners.begin(LiveMaintenanceTerm.release("quality-swept", term), deadline)
                .submit().getReceipt().getMaintenance().getReleased());
        return new Closed(fields, prepared, operation.original(), receipt, objects, next);
    }

    record Closed(EventFields fields, LiveJournalTransfer.Prepared prepared, ExecutionOwnerMutationRequest original,
            ExecutionOwnerMutationReceipt receipt, LocalJournalObjects objects, ExecutionAnchor next) {
        void verifyRestart(MetaRoute source, MetaRoute execution, MetaClient coordinator, MetaClient issuer,
                MetaClient provider) throws IOException {
            var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
            var owners = coordinator.executionOwner(execution, original.getOwner(), 8);
            var proof = owners.resolve(original, deadline);
            assertTrue(proof.hasReceipt(), proof::toString);
            assertEquals(receipt, proof.getReceipt());
            var current = owners.read(fields.owner().anchor().executionId(), deadline).getObservation();
            assertTrue(current.getOwner().getRetired(), current::toString);
            var transfer = new LiveJournalTransfer(execution, coordinator, provider, objects);
            new LiveScheduledQualityRecovery(owners, issuer.sourceIssuerAuthority(source),
                    issuer.queryJournalAuthority(execution), transfer, objects, fields, prepared).requireClosed(deadline);
            System.out.println("PASS restarted Rust recovered the exact scheduled closure receipt at "
                    + receipt.getAppliedRevision() + ", NOT_ACCEPTED, key conflict and fenced retirement");
        }
    }

    private void requireClosed(Instant deadline) throws IOException {
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        var actor = sessions.currentIssuerActor(deadline, workflow);
        var provider = transfer.provider();
        var storage = provider.currentProviderActor(deadline, workflow);
        var original = reader.readAcceptance(sessions, fields.subject(), fields.idempotencySha256(),
                fields.requestFingerprint(), actor, provider, storage, deadline, workflow);
        assertEquals(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_NOT_ACCEPTED,
                assertInstanceOf(RetainedCondition.class, original, original::toString).condition());
        assertNotEquals(fields.requestFingerprint(), fields.admissionSha256());
        var other = reader.readAcceptance(sessions, fields.subject(), fields.idempotencySha256(),
                fields.admissionSha256(), actor, provider, storage, deadline, workflow);
        assertEquals(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_CONFLICT,
                assertInstanceOf(RetainedCondition.class, other, other::toString).condition());
        objects.requireOriginal(fields, prepared.reference());
        objects.requireObjectCount(3);
    }

    private ExecutionOwnerOperation close(String id, MaintenanceTerm term, Instant deadline) {
        return owners.begin(action("close-" + id).setCloseExpiredScheduledQuality(
                ExecutionCloseExpiredScheduledQuality.newBuilder().setMaintenanceEpoch(term.getEpoch())).build(),
                deadline);
    }

    private ExecutionOwnerMutationReceipt claim(String id, Instant deadline) {
        return owners.begin(action("claim-" + id).setClaimExpired(ExecutionClaimExpired.newBuilder()
                .setLeaseMillis(15000).setMaxBatch(1)).build(), deadline).submit().getReceipt();
    }

    private ExecutionAnchor retireClaim(Instant deadline) {
        var claim = claim("recovered", deadline);
        assertEquals(1, claim.getClaimedExpired().getAnchorsCount(), claim::toString);
        var anchor = claim.getClaimedExpired().getAnchors(0);
        assertEquals(fields.owner().anchor().executionId(), anchor.getExecutionId());
        assertTrue(anchor.getFencingToken() > fields.owner().anchor().fencingToken());
        var current = owners.read(anchor.getExecutionId(), deadline).getObservation();
        assertTrue(current.getRetirementReady(), current::toString);
        assertEquals(anchor, current.getOwner().getAnchor());
        var expected = ExecutionExpectedOwner.newBuilder().setOwnerId(anchor.getOwnerId())
                .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(anchor.getFencingToken())
                .setVersion(current.getOwner().getVersion());
        var retire = action("retire").setExecutionId(anchor.getExecutionId())
                .setRetireOwner(ExecutionRetireOwner.newBuilder().setExpected(expected)).build();
        var retired = owners.begin(retire, deadline).submit();
        assertTrue(retired.getReceipt().getAnchor().getRetired(), retired::toString);
        var next = LiveQueryJournal.acquireTenant(owners, "quality-after-retire", deadline);
        assertTrue(next.fencingToken() > anchor.getFencingToken());
        System.out.println("PASS expired claim blocked before closure, re-fenced after closure and retired, "
                + "tenant admitted " + next.executionId());
        return next;
    }

    private static ExecutionOwnerMutationRequest.Builder action(String id) {
        return ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("quality-" + id));
    }
}
