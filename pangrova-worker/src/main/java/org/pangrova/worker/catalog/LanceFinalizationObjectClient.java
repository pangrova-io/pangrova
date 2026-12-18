package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceIndexedFinalObjects;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceCompactionStageExchange;
import org.pangrova.protocol.catalog.enums.LanceCompactionStageOperation;
import org.pangrova.protocol.catalog.LanceFinalizationObjectExchange;
import org.pangrova.protocol.catalog.LanceFinalizationPlanContext;
import org.pangrova.protocol.catalog.LanceIndexedCompactionProof;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.net.URI;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/** Opens the already issued final object ledger through the existing Worker stage channel. */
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
        requireOrdinary(context);
        var objects = new RemoteObjects(locator, context.identity(), current, null);
        var original = new LanceCompactionFinalTransfer.OriginalSlots(context.identity(), objects, objects::inventory);
        return CatalogLanceFinalizationOwner.Produce.original(original, accessor, location, current);
    }

    /** Indexed production recovers the exact original provider slots before considering any SDK remap. */
    CatalogLanceFinalizationOwner.ProduceIndexed indexedProducer(LanceCompactionFinalCommand locator,
            LanceFinalizationPlanContext.Expected context, ObjectStoreAccessor accessor, ObjectLocation location,
            Runnable current, java.util.function.Supplier<LanceCompactionAuthority.StageSource> original) {
        requireOriginal(locator, context, LanceFinalizationRole.PRODUCER);
        var objects = indexed(locator, context, current);
        var fresh = CatalogLanceFinalizationOwner.Produce.indexed(context.identity(), original, objects,
                accessor, location, current);
        return new CatalogLanceFinalizationOwner.ProduceIndexed(fresh, accounting -> {
            try {
                return LanceCompactionFinalTransfer.resumeIndexed(objects, original.get(), context.identity(),
                        accessor, location, current, accounting);
            } catch (java.io.IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        });
    }

    /** The observer receives only the independently verified immutable original pair. */
    public CatalogLanceFinalizationOwner.Observe observer(LanceCompactionFinalCommand locator,
            LanceFinalizationPlanContext.Expected context, Runnable current) {
        requireOriginal(locator, context, LanceFinalizationRole.OBSERVER);
        requireOrdinary(context);
        var objects = new RemoteObjects(locator, context.identity(), current, null);
        return new CatalogLanceFinalizationOwner.Observe(() -> LanceCompactionAuthority.reopenObservedMetadata(
                context.request().key(), context.readPlan(), context.identity(), objects::requireActive,
                objects::verifiedOutputs));
    }

    /** Resolve an indexed observer's exact read-only inputs over its existing authenticated slot channel. */
    public LanceCompactionAuthority.IndexedObserverInput indexedObserverInput(
            LanceCompactionFinalCommand locator, LanceFinalizationPlanContext.Expected context,
            LanceCompactionAuthority.StageSource original, Runnable current) {
        requireOriginal(locator, context, LanceFinalizationRole.OBSERVER);
        var objects = indexed(locator, context, current);
        return LanceIndexedCompactionProof.reopenObserverInput(
                context, original, objects::requireActive, objects::verifiedOutputs);
    }

    /** Indexed objects stay on the original invocation; there is no ordinary transfer fallback. */
    public LanceIndexedFinalObjects indexed(LanceCompactionFinalCommand locator,
            LanceFinalizationPlanContext.Expected context, Runnable current) {
        requireOriginal(locator, context, context.role().assignment().role());
        if (context.role().assignment().indexedContributor() == null) {
            throw new IllegalArgumentException("Indexed final objects require the original bound BTree assignment");
        }
        return new RemoteObjects(locator, context.identity(), current,
                context.role().assignment().indexedContributor());
    }

    private static void requireOrdinary(LanceFinalizationPlanContext.Expected context) {
        if (context.role().assignment().indexedContributor() != null) {
            throw new IllegalArgumentException("Ordinary final objects cannot serve an indexed assignment");
        }
    }

    static List<Recorded> requireIndexedReservations(LanceCompactionAuthority.FinalIdentity identity,
            List<Output> expected, List<Recorded> returned) {
        var actual = List.copyOf(returned);
        if (actual.size() != expected.size()) {
            throw new IllegalStateException("Indexed finalization reservation omitted an original output");
        }
        var outputs = new HashSet<>(expected);
        var slots = new HashSet<java.util.UUID>();
        for (var row : actual) {
            var slot = row.slot();
            var uri = slot.output().uri();
            if (!slots.add(slot.id()) || !outputs.remove(slot.output()) || !uri.startsWith(identity.root() + "/")
                    || !Sha256Digests.equalSha256(slot.originalAttemptSha256(), identity.intentSha256())
                    || !Sha256Digests.equalSha256(slot.target().scopeSha256(), identity.scopeSha256())
                    || slot.target().provider() != StorageType.S3
                    || !("/" + slot.target().objectKey()).equals(URI.create(uri).getRawPath())) {
                throw new IllegalStateException("Indexed finalization reservation differs from its original roster");
            }
        }
        return actual;
    }

    private static void requireOriginal(LanceCompactionFinalCommand locator,
            LanceFinalizationPlanContext.Expected context, LanceFinalizationRole role) {
        locator.requireOriginal(context.role().assignment().role(), context.role().invocation());
        if (locator.role() != role || !locator.run().equals(context.identity().transactionId())
                || !locator.intentSha256().equals(context.identity().intentSha256())) {
            throw new IllegalArgumentException("Final metadata session differs from its original assigned role");
        }
    }

    private final class RemoteObjects implements LanceIndexedFinalObjects {
        private final LanceCompactionFinalCommand locator;
        private final LanceCompactionAuthority.FinalIdentity identity;
        private final Runnable current;
        private final LanceCompactionAuthority.StageSource.BTreeContributor contributor;
        private final ConnectorServiceLease.HostContext host = ConnectorServiceLease.captureHostContext();

        RemoteObjects(LanceCompactionFinalCommand locator, LanceCompactionAuthority.FinalIdentity identity,
                Runnable current, LanceCompactionAuthority.StageSource.BTreeContributor contributor) {
            this.locator = Objects.requireNonNull(locator);
            this.identity = Objects.requireNonNull(identity);
            this.current = Objects.requireNonNull(current);
            this.contributor = contributor;
        }

        @Override public void requireActive() { action(LanceCompactionStageOperation.ACTIVE, null); }
        @Override public List<Recorded> reserveAll(List<Output> outputs) {
            if (contributor != null) {
                throw new IllegalStateException("Cannot use the ordinary finalization reservation");
            }
            return rows(LanceCompactionStageOperation.RESERVE, outputs);
        }

        @Override public List<Recorded> reserveIndexedAll(LanceCompactionIndexCandidate.CompleteInventory proposal) {
            requireIndexedProducer();
            var index = proposal.index();
            if (!identity.equals(index.finalIdentity()) || !contributor.equals(index.original())) {
                throw new IllegalArgumentException("Indexed finalization changed the original publication");
            }
            var manifest = proposal.outputs().stream()
                    .filter(output -> output.uri().equals(identity.manifestUri())).findFirst().orElseThrow();
            var transaction = proposal.outputs().stream()
                    .filter(output -> output.uri().equals(identity.transactionUri())).findFirst().orElseThrow();
            var declaration = new LanceFinalizationObjectExchange.IndexedReserve(
                    metadata(manifest), metadata(transaction), new LanceCompactionFinalJoin.RemappedIndex(
                            index.successor(), index.original().fieldId(), index.members()));
            return requireIndexedReservations(identity, proposal.outputs(),
                    rows(LanceCompactionStageOperation.RESERVE, declaration));
        }

        @Override public List<Recorded> reopenIndexedFinalOutputs() {
            requireIndexedProducer();
            return inventory();
        }

        private void requireIndexedProducer() {
            if (contributor == null || locator.role() != LanceFinalizationRole.PRODUCER) {
                throw new IllegalStateException("Only the original indexed producer may reopen writable slots");
            }
        }

        private LanceCompactionFinalJoin.Metadata metadata(Output output) {
            return new LanceCompactionFinalJoin.Metadata(output.uri(), output.bytes(), output.sha256());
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
