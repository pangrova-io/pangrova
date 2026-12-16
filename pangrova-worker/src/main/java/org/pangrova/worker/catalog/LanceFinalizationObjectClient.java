package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceCompactionStageExchange;
import org.pangrova.protocol.catalog.enums.LanceCompactionStageOperation;
import org.pangrova.protocol.catalog.LanceFinalizationObjectExchange;
import org.pangrova.protocol.catalog.LanceFinalizationPlanContext;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Session;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** Opens only the already issued final metadata pair through the existing Worker stage channel. */
@Internal
public final class LanceFinalizationObjectClient {
    private final CompactionStageChannel channel;

    public LanceFinalizationObjectClient(CompactionStageChannel channel) {
        this.channel = Objects.requireNonNull(channel);
    }

    /** The producer still uses its own admitted provider and the original bounded readback accounting. */
    public CatalogLanceFinalizationOwner.Produce producer(LanceCompactionFinalCommand locator,
            LanceFinalizationPlanContext.Expected context, ObjectStoreAccessor accessor,
            ObjectLocation location, Runnable current) {
        requireOriginal(locator, context, LanceFinalizationRole.PRODUCER);
        var objects = new RemoteObjects(locator, current);
        var original = new LanceCompactionFinalTransfer.OriginalSlots(context.identity(), objects, objects::inventory);
        return CatalogLanceFinalizationOwner.Produce.original(original, accessor, location, current);
    }

    /** The observer receives only the independently verified immutable original pair. */
    public CatalogLanceFinalizationOwner.Observe observer(LanceCompactionFinalCommand locator,
            LanceFinalizationPlanContext.Expected context, Runnable current) {
        requireOriginal(locator, context, LanceFinalizationRole.OBSERVER);
        var objects = new RemoteObjects(locator, current);
        return new CatalogLanceFinalizationOwner.Observe(() -> LanceCompactionAuthority.reopenObservedMetadata(
                context.request().key(), context.readPlan(), context.identity(), objects::requireActive,
                objects::verifiedOutputs));
    }

    private static void requireOriginal(LanceCompactionFinalCommand locator,
            LanceFinalizationPlanContext.Expected context, LanceFinalizationRole role) {
        locator.requireOriginal(context.role().assignment().role(), context.role().invocation());
        if (locator.role() != role || !locator.run().equals(context.identity().transactionId())
                || !locator.intentSha256().equals(context.identity().intentSha256())) {
            throw new IllegalArgumentException("Final metadata session differs from its original assigned role");
        }
    }

    private final class RemoteObjects implements Session {
        private final LanceCompactionFinalCommand locator;
        private final Runnable current;
        private final ConnectorServiceLease.HostContext host = ConnectorServiceLease.captureHostContext();

        RemoteObjects(LanceCompactionFinalCommand locator, Runnable current) {
            this.locator = Objects.requireNonNull(locator);
            this.current = Objects.requireNonNull(current);
        }

        @Override public void requireActive() { action(LanceCompactionStageOperation.ACTIVE, null); }
        @Override public List<Recorded> reserveAll(List<Output> outputs) {
            return rows(LanceCompactionStageOperation.RESERVE, outputs);
        }
        @Override public void start(Slot slot) { action(LanceCompactionStageOperation.START, slot); }

        @Override public void acknowledge(Slot slot, ExactObjectRevision revision) {
            action(LanceCompactionStageOperation.ACKNOWLEDGE,
                    new LanceCompactionStageExchange.Acknowledged(slot, revision));
        }

        @Override public ExactObjectRevision acknowledged(Slot slot) {
            return call(LanceCompactionStageOperation.OBSERVED, slot, ExactObjectRevision.class);
        }

        @Override public CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision original,
                String digest) {
            return call(LanceCompactionStageOperation.CONFIRM,
                    new LanceCompactionStageExchange.Confirmed(slot, original, digest),
                    CatalogObjectMembership.ExactReceipt.class);
        }

        @Override public List<CatalogObjectMembership.ExactReceipt> verifiedOutputs() {
            return List.of(call(LanceCompactionStageOperation.VERIFIED, null,
                    CatalogObjectMembership.ExactReceipt[].class));
        }

        private List<Recorded> inventory() { return rows(LanceCompactionStageOperation.OPEN, null); }

        private List<Recorded> rows(LanceCompactionStageOperation operation, Object data) {
            return Arrays.stream(call(operation, data, LanceCompactionStageExchange.SlotState[].class))
                    .map(LanceCompactionStageExchange.SlotState::recorded).toList();
        }

        private void action(LanceCompactionStageOperation operation, Object data) {
            if (!call(operation, data, Boolean.class)) {
                throw new IllegalStateException("Original Lance final metadata operation did not complete");
            }
        }

        private <T> T call(LanceCompactionStageOperation operation, Object data, Class<T> type) {
            return host.call(() -> {
                current.run();
                var reply = channel.exchange(LanceFinalizationObjectExchange.PATH,
                        new LanceFinalizationObjectExchange.Call(locator, operation, CompactionStageFrames.value(data)),
                        type, LanceFinalizationObjectExchange.MAX_REPLY_BYTES);
                current.run();
                return reply;
            });
        }
    }
}
