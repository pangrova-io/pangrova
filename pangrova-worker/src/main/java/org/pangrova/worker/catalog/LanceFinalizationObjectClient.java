package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalIdentity;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalPublication;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Role;
import org.pangrova.protocol.catalog.LanceCompactionStageExchange;
import org.pangrova.protocol.catalog.LanceCompactionStageExchange.Operation;
import org.pangrova.protocol.catalog.LanceFinalizationObjectExchange;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Session;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;

import java.time.Instant;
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
            FinalizationDispatch dispatch, FinalIdentity identity, ObjectStoreAccessor accessor,
            ObjectLocation location, Runnable current) {
        requireOriginal(locator, dispatch, identity, Role.PRODUCER);
        var objects = new RemoteObjects(locator, current);
        var original = new LanceCompactionFinalTransfer.OriginalSlots(identity, objects, objects::inventory);
        return CatalogLanceFinalizationOwner.Produce.original(original, accessor, location, current);
    }

    /** The observer receives only the independently verified immutable original pair. */
    public CatalogLanceFinalizationOwner.Observe observer(LanceCompactionFinalCommand locator,
            FinalizationDispatch dispatch, FinalIdentity identity, Runnable current) {
        var started = requireOriginal(locator, dispatch, identity, Role.OBSERVER);
        var objects = new RemoteObjects(locator, current);
        var original = new FinalPublication(dispatch.reservation(), started, objects, objects::inventory);
        return new CatalogLanceFinalizationOwner.Observe(() -> {
            var outputs = original.objects().verifiedOutputs();
            if (outputs.size() != 2 || !identity.manifestUri().equals(outputs.get(0).uri())
                    || !identity.transactionUri().equals(outputs.get(1).uri())) {
                throw new IllegalStateException("Original Lance observer requires the exact verified metadata pair");
            }
            return original.verifyMetadata(outputs.get(0), outputs.get(1));
        });
    }

    private static Instant requireOriginal(LanceCompactionFinalCommand locator, FinalizationDispatch dispatch,
            FinalIdentity identity, Role role) {
        var reservation = dispatch.reservation();
        var started = Instant.ofEpochSecond(0, identity.timestampEpochNanos());
        if (locator.role() != role || dispatch.lease().role() != role
                || !locator.run().equals(identity.transactionId())
                || !locator.intentSha256().equals(identity.intentSha256())
                || !identity.equals(FinalIdentity.from(reservation, started))) {
            throw new IllegalArgumentException("Final metadata session differs from its original assigned role");
        }
        return started;
    }

    private final class RemoteObjects implements Session {
        private final LanceCompactionFinalCommand locator;
        private final Runnable current;
        private final ConnectorServiceLease.HostContext host = ConnectorServiceLease.captureHostContext();

        RemoteObjects(LanceCompactionFinalCommand locator, Runnable current) {
            this.locator = Objects.requireNonNull(locator);
            this.current = Objects.requireNonNull(current);
        }

        @Override public void requireActive() { action(Operation.ACTIVE, null); }
        @Override public List<Recorded> reserveAll(List<Output> outputs) { return rows(Operation.RESERVE, outputs); }
        @Override public void start(Slot slot) { action(Operation.START, slot); }

        @Override public void acknowledge(Slot slot, ExactObjectRevision revision) {
            action(Operation.ACKNOWLEDGE, new LanceCompactionStageExchange.Acknowledged(slot, revision));
        }

        @Override public ExactObjectRevision acknowledged(Slot slot) {
            return call(Operation.OBSERVED, slot, ExactObjectRevision.class);
        }

        @Override public CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision original,
                String digest) {
            return call(Operation.CONFIRM, new LanceCompactionStageExchange.Confirmed(slot, original, digest),
                    CatalogObjectMembership.ExactReceipt.class);
        }

        @Override public List<CatalogObjectMembership.ExactReceipt> verifiedOutputs() {
            return List.of(call(Operation.VERIFIED, null, CatalogObjectMembership.ExactReceipt[].class));
        }

        private List<Recorded> inventory() { return rows(Operation.OPEN, null); }

        private List<Recorded> rows(Operation operation, Object data) {
            return Arrays.stream(call(operation, data, LanceCompactionStageExchange.SlotState[].class))
                    .map(LanceCompactionStageExchange.SlotState::recorded).toList();
        }

        private void action(Operation operation, Object data) {
            if (!call(operation, data, Boolean.class)) {
                throw new IllegalStateException("Original Lance final metadata operation did not complete");
            }
        }

        private <T> T call(Operation operation, Object data, Class<T> type) {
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
