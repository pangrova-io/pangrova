package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.NotThreadSafe;
import org.pangrova.metastore.client.ExecutionOwnerOperation;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.meta.v1.ExecutionCloseExpiredScheduledQuality;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ScheduledQualityCursor;
import org.pangrova.protocol.meta.v1.ScheduledQualityPage;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

/** Confined to the leadership scheduler. Each turn submits or resolves at most one bounded page. */
@NotThreadSafe
final class MetaScheduledExecutionRecovery {
    private static final Duration BUDGET = Duration.ofSeconds(2);
    private final Function<MetaCallDeadline, MetaExecutionAnchorStore.Authority> authority;
    private long epoch;
    private ScheduledQualityCursor after;
    private ExecutionOwnerOperation pending;

    MetaScheduledExecutionRecovery(Function<MetaCallDeadline, MetaExecutionAnchorStore.Authority> authority) {
        this.authority = Objects.requireNonNull(authority, "authority");
    }

    void advance(long currentEpoch) {
        if (currentEpoch <= 0) throw new IllegalArgumentException("Missing maintenance term");
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var budget = MetaCallDeadline.start(deadline, BUDGET);
        var selected = authority.apply(budget);
        selected.requireReady().accept(budget);
        if (pending != null) {
            if (!pending.original().getOwner().equals(selected.fence())) {
                throw new IllegalStateException("Scheduled recovery belongs to a different registration");
            }
            var status = pending.reconcileOwnership(deadline, selected.membership());
            if (pending.unresolved()) throw new IllegalStateException("Scheduled recovery remains unresolved");
            pending = null;
            if (status.hasReceipt()) accept(status.getReceipt().getScheduledQuality());
            return;
        }
        if (epoch != currentEpoch) {
            epoch = currentEpoch;
            after = null;
        }
        var action = ExecutionCloseExpiredScheduledQuality.newBuilder().setMaintenanceEpoch(epoch);
        if (after != null) action.setAfter(after);
        var request = ExecutionOwnerMutationRequest.newBuilder()
                .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                .setCloseExpiredScheduledQuality(action).build();
        var operation = selected.client().begin(request, deadline);
        budget.requireLive();
        try {
            var result = operation.submit();
            if (result.hasReceipt()) {
                accept(result.getReceipt().getScheduledQuality());
            } else if (result.hasScheduledQualityScan()) {
                var scan = result.getScheduledQualityScan();
                after = scan.hasNext() ? scan.getNext() : null;
            } else {
                throw new IllegalStateException("Scheduled recovery did not complete: " + result.getResultCase());
            }
        } finally {
            if (operation.unresolved()) pending = operation;
        }
    }

    private void accept(ScheduledQualityPage page) {
        after = page.hasNext() ? page.getNext() : null;
    }
}
