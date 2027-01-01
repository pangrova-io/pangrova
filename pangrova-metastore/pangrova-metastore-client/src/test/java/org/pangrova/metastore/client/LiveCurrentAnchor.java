package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;

import java.time.Duration;
import java.time.Instant;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A Coordinator must observe the current grant even after its own original lease has expired. */
final class LiveCurrentAnchor {
    private static final String ID = "read-anchor-expiry";
    private static final Duration LIMIT = Duration.ofSeconds(5);

    private LiveCurrentAnchor() {}

    static void verify(MetaRoute execution, MetaClient coordinator, MetaClient worker,
            ExecutionOwnerClient first, ExecutionOwnerClient successor) throws InterruptedException {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        assertTrue(coordinator.readCurrentExecutionAnchor(execution, ID, end, OptionalLong.empty()).isEmpty());
        var draft = LiveQueryJournal.tenantRequest(ID).toBuilder();
        draft.getAcquireFreshBuilder().setLeaseMillis(1_000);
        var grant = first.begin(draft.build(), end).submit();
        assertTrue(grant.hasReceipt(), grant::toString);
        var receipt = grant.getReceipt();
        var original = requireLive(execution, coordinator, receipt, end);
        var applied = OptionalLong.of(receipt.getAppliedRevision());
        requireUnavailable(execution, worker, applied, end, CurrentAnchorUnavailable.Reason.PERMISSION_DENIED);
        requireUnavailable(execution, coordinator, OptionalLong.of(-1L), end, CurrentAnchorUnavailable.Reason.UNAVAILABLE);

        var remaining = Duration.between(Instant.now(), original.expiresAt()).toNanos();
        assertTrue(remaining > 0);
        assertFalse(new CountDownLatch(1).await(remaining, TimeUnit.NANOSECONDS));
        assertFalse(Instant.now().isBefore(original.expiresAt()));
        assertTrue(coordinator.readCurrentExecutionAnchor(execution, ID, end, applied).isEmpty());

        var old = ExecutionExpectedOwner.newBuilder().setOwnerId(original.ownerId())
                .setOwnerIncarnation(original.ownerIncarnation()).setFencingToken(original.fencingToken())
                .setVersion(receipt.getAnchor().getVersion());
        var replacement = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(ID)
                .setOperationId(ByteString.copyFromUtf8("read-anchor-replacement"))
                .setReplaceExpired(ExecutionReplaceExpired.newBuilder().setExpected(old).setLeaseMillis(60_000));
        var replaced = successor.begin(replacement.build(), end).submit();
        assertTrue(replaced.hasReceipt(), replaced::toString);
        var selected = requireLive(execution, coordinator, replaced.getReceipt(), end);
        assertNotEquals(original.ownerId(), selected.ownerId());
        assertTrue(selected.fencingToken() > original.fencingToken());
    }

    private static ExecutionAnchor requireLive(MetaRoute route, MetaClient coordinator,
            ExecutionOwnerMutationReceipt receipt, Instant end) {
        var observed = coordinator.readCurrentExecutionAnchor(route, ID, end,
                OptionalLong.of(receipt.getAppliedRevision())).orElseThrow();
        var anchor = receipt.getAnchor().getAnchor();
        assertEquals(new ExecutionAnchor(ID, anchor.getOwnerId(), anchor.getOwnerIncarnation(),
                anchor.getFencingToken(), MetaWireCodec.decodeInstant(anchor.getAcquiredAt()),
                MetaWireCodec.decodeInstant(anchor.getExpiresAt())), observed);
        return observed;
    }

    private static void requireUnavailable(MetaRoute route, MetaClient peer, OptionalLong revision,
            Instant end, CurrentAnchorUnavailable.Reason expected) {
        var request = CurrentAnchorReplyCodec.request(route, ID, end, revision);
        var budget = MetaCallDeadline.start(end, LIMIT);
        var result = ExecutionOwnerServiceGrpc.newBlockingStub(peer.channel())
                .withDeadlineAfter(budget.remainingNanos(), TimeUnit.NANOSECONDS).readCurrentExecutionAnchor(request);
        assertTrue(result.hasUnavailable(), result::toString);
        assertEquals(expected, result.getUnavailable().getReason(), result::toString);
    }
}
