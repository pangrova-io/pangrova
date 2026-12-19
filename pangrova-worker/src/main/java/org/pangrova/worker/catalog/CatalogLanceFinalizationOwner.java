package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceIndexedFinalObjects;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceFinalizationPlanContext;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.task.admission.LanceMaintenanceTaskPort;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.SeekableByteChannel;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.util.HashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Uses Worker-local catalog and Native ownership only after a trusted host resolves the issued role. */
@Internal
public final class CatalogLanceFinalizationOwner implements LanceFinalizationHandler {
    /** The serving host authenticates the Coordinator certificate and resolves the original current task. */
    @FunctionalInterface
    public interface OriginalResolver {
        Issued requireIssued(X509Certificate coordinator, LanceCompactionFinalCommand locator) throws IOException;
    }

    public record Stage(CompactionStage.Attempt attempt, MaintenanceStageObjectAuthority.Settled receipt) {}

    /** Single-pass exact receipts, opened only under the actual local admission and Native scope. */
    @FunctionalInterface
    public interface StageFeed {
        void visit(Runnable requireCurrent, Consumer<Stage> consume) throws IOException;
    }

    /** Scoped frozen bytes only: exposes neither the SDK handle nor a provider's write permission. */
    @FunctionalInterface
    public interface FrozenReader {
        void read(int index, long offset, byte[] target);

        /** Provides only bounded reads of one frozen SDK output until the original role is closed. */
        default SeekableByteChannel open(int index, long bytes) {
            return new LanceFrozenMetadataChannel(this, index, bytes);
        }
    }

    /** Uses the original two-slot publication route while the local SDK scope is still open. */
    @FunctionalInterface
    public interface FrozenTransfer {
        void transfer(FrozenReader reader, LanceCompactionFinalJoin.Frozen frozen,
                LanceCompactionFinalTransfer.ReadAccounting readAccounting);
    }

    public sealed interface Completion permits Produce, Observe, ObserveIndexed, ProduceIndexed {}

    public record Produce(FrozenTransfer transfer) implements Completion {
        public Produce { Objects.requireNonNull(transfer); }

        /** Transfers only the already reserved metadata slots, with reopens charged to the original I/O grant. */
        public static Produce original(LanceCompactionAuthority.FinalPublication publication,
                ObjectStoreAccessor accessor, ObjectLocation location, Runnable current) {
            return original(LanceCompactionFinalTransfer.OriginalSlots.from(publication), accessor, location, current);
        }

        static Produce original(LanceCompactionFinalTransfer.OriginalSlots publication,
                ObjectStoreAccessor accessor, ObjectLocation location, Runnable current) {
            Objects.requireNonNull(publication);
            Objects.requireNonNull(accessor);
            Objects.requireNonNull(location);
            Objects.requireNonNull(current);
            return new Produce((reader, frozen, readAccounting) -> {
                var metadata = new LanceCompactionFinalTransfer.FrozenMetadata() {
                    private LanceCompactionFinalJoin.Metadata member(int index) {
                        return switch (index) {
                            case 0 -> frozen.manifest();
                            case 1 -> frozen.transaction();
                            default -> throw new IllegalArgumentException("Unexpected frozen Lance metadata output");
                        };
                    }

                    @Override public MaintenanceStageObjectAuthority.Output output(int index) {
                        var value = member(index);
                        return new MaintenanceStageObjectAuthority.Output(value.uri(), value.bytes(), value.sha256());
                    }

                    @Override public SeekableByteChannel open(int index) {
                        return reader.open(index, member(index).bytes());
                    }
                };
                try {
                    LanceCompactionFinalTransfer.transfer(publication, accessor, location, metadata, current,
                            readAccounting);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
        }

        /** Connects the Native frozen files to the original indexed final-object ledger. */
        static Produce indexed(LanceCompactionAuthority.FinalIdentity identity,
                Supplier<LanceCompactionAuthority.StageSource> original,
                LanceIndexedFinalObjects session, ObjectStoreAccessor accessor,
                ObjectLocation location, Runnable current) {
            return new Produce((reader, frozen, readAccounting) -> {
                var remap = Objects.requireNonNull(frozen.index(), "Original SDK BTree output is absent");
                var proposal = LanceCompactionIndexCandidate.freeze(original.get(), identity, remap.successor(),
                        remap.fieldId(), remap.members()).complete(frozen.manifest(), frozen.transaction());
                // Native keeps manifest/transaction at 0/1; the slot ledger orders the entire roster by URI.
                var nativeOrdinals = new HashMap<String, Integer>();
                nativeOrdinals.put(frozen.manifest().uri(), 0);
                nativeOrdinals.put(frozen.transaction().uri(), 1);
                for (int i = 0; i < remap.members().size(); i++) {
                    nativeOrdinals.put(remap.members().get(i).uri(), i + 2);
                }
                var metadata = new LanceCompactionFinalTransfer.FrozenMetadata() {
                    @Override public MaintenanceStageObjectAuthority.Output output(int index) {
                        return proposal.outputs().get(index);
                    }

                    @Override public SeekableByteChannel open(int index) {
                        var output = output(index);
                        int ordinal = nativeOrdinals.get(output.uri());
                        return ordinal < 2 ? reader.open(ordinal, output.bytes())
                                : LanceFrozenMetadataChannel.indexed(reader, ordinal, output, remap);
                    }
                };
                try {
                    LanceCompactionFinalTransfer.transferIndexed(session, proposal, accessor, location, metadata,
                            current, readAccounting);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
        }
    }

    record ProduceIndexed(Produce fresh, CatalogLanceFinalizationResources.IndexedRecovery recovery)
            implements Completion {
        ProduceIndexed {
            Objects.requireNonNull(fresh);
            Objects.requireNonNull(recovery);
        }
    }

    public record Observe(Supplier<LanceCompactionAuthority.FinalMetadataReceipts> verified) implements Completion {
        public Observe { Objects.requireNonNull(verified); }
    }

    public record ObserveIndexed(Supplier<LanceCompactionAuthority.IndexedObserverInput> verified)
            implements Completion {
        public ObserveIndexed { Objects.requireNonNull(verified); }
    }

    /** Resolved from the actual current issued role; no copy of this capability is accepted from network JSON. */
    public record Issued(LanceFinalizationPlanContext.Expected context,
            TaskAdmissionSealRequest seal, StageFeed stages,
            Completion completion, Supplier<LanceCompactionAuthority.StageSource> originalSource,
            Runnable requireLiveRegistration, Runnable requireDurable) {
        public Issued {
            Objects.requireNonNull(context);
            Objects.requireNonNull(seal);
            Objects.requireNonNull(completion);
            Objects.requireNonNull(originalSource);
            Objects.requireNonNull(requireLiveRegistration);
            Objects.requireNonNull(requireDurable);
            Objects.requireNonNull(stages);
            requireRole(context.role().assignment().role(), completion);
        }
    }

    static void requireRole(LanceFinalizationRole role, Completion completion) {
        boolean producer = completion instanceof Produce || completion instanceof ProduceIndexed;
        if (producer != (role == LanceFinalizationRole.PRODUCER)) {
            throw new IllegalArgumentException("Lance finalization differs from its original bounded assigned role");
        }
    }

    private final CatalogLanceFinalizationResources catalog;
    private final NodeMemoryPool memory;
    private final MemoryArbitrator arbitrator;
    private final String workerId;
    private final LanceMaintenanceTaskPort tasks;
    private final OriginalResolver resolver;
    private final Optional<LanceFinalizationSpill> spill;
    private final LanceFinalizationObserverReplies observerReplies =
            new LanceFinalizationObserverReplies(Clock.systemUTC(), CompactionStageFrames.MAX_REPLY_BYTES);

    CatalogLanceFinalizationOwner(CatalogLanceFinalizationResources catalog, NodeMemoryPool memory,
            MemoryArbitrator arbitrator, String workerId, LanceMaintenanceTaskPort tasks,
            OriginalResolver resolver) {
        this(catalog, memory, arbitrator, workerId, tasks, resolver, Optional.empty());
    }

    CatalogLanceFinalizationOwner(CatalogLanceFinalizationResources catalog, NodeMemoryPool memory,
            MemoryArbitrator arbitrator, String workerId, LanceMaintenanceTaskPort tasks,
            OriginalResolver resolver, Optional<LanceFinalizationSpill> spill) {
        this.catalog = Objects.requireNonNull(catalog);
        this.memory = Objects.requireNonNull(memory);
        this.arbitrator = Objects.requireNonNull(arbitrator);
        this.workerId = Objects.requireNonNull(workerId);
        this.tasks = Objects.requireNonNull(tasks);
        this.resolver = Objects.requireNonNull(resolver);
        this.spill = Objects.requireNonNull(spill);
    }

    @Override
    public LanceCompactionFinalJoin execute(X509Certificate caller, LanceCompactionFinalCommand locator)
            throws IOException {
        var issued = resolver.requireIssued(caller, locator);
        var context = issued.context();
        var assignment = context.role().assignment();
        locator.requireOriginal(assignment.role(), context.role().invocation());
        locator.requireSeal(issued.seal(), assignment);
        var original = CatalogLanceFinalizationResources.Original.from(context, issued.seal().getAttempt());
        issued.requireLiveRegistration().run();
        if (assignment.role() == LanceFinalizationRole.OBSERVER) {
            var prior = observerReplies.reopen(locator, issued.seal());
            if (prior.isPresent()) {
                requireCurrentRole(issued);
                return prior.orElseThrow();
            }
        }
        var admission = tasks.admitRecordedLanceFinalization(issued.seal());
        Runnable current = () -> {
            issued.requireLiveRegistration().run();
            admission.requireOriginal();
        };
        LanceCompactionFinalJoin observed;
        try (var scope = catalog.open(original, memory, arbitrator, workerId, tasks.currentOwner(),
                issued.originalSource(), current, issued.requireDurable(), admission::joined)) {
            admission.onCancel(scope::cancel);
            current.run();
            if (issued.completion() instanceof ProduceIndexed writer) {
                var originalSpill = spill.orElseThrow(() ->
                        new IllegalStateException("Indexed finalization lacks its configured local spill owner"));
                return scope.freezeOrReopenIndexed(issued.stages(), originalSpill, writer.recovery(),
                        (reader, frozen, accounting) -> writer.fresh().transfer()
                                .transfer(reader::read, frozen, accounting));
            }
            if (issued.completion() instanceof Produce writer) {
                return scope.freezeAndTransfer(
                        issued.stages(), (reader, frozen, accounting) ->
                                writer.transfer().transfer(reader::read, frozen, accounting));
            }
            if (issued.completion() instanceof ObserveIndexed indexed) {
                observed = scope.observeIndexed(issued.stages(), indexed.verified());
            } else {
                observed = scope.observe(issued.stages(), ((Observe) issued.completion()).verified().get());
            }
            current.run();
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
        requireCurrentRole(issued);
        observerReplies.retainClosed(locator, issued.seal(), observed);
        requireCurrentRole(issued);
        return observed;
    }

    @Override
    public Optional<LanceCompactionFinalJoin> reopenReply(X509Certificate caller, LanceCompactionFinalCommand locator)
            throws IOException {
        if (locator.role() != LanceFinalizationRole.OBSERVER) return Optional.empty();
        var issued = resolver.requireIssued(caller, locator);
        var assignment = issued.context().role().assignment();
        locator.requireOriginal(assignment.role(), issued.context().role().invocation());
        locator.requireSeal(issued.seal(), assignment);
        requireCurrentRole(issued);
        var result = observerReplies.reopen(locator, issued.seal());
        requireCurrentRole(issued);
        return result;
    }

    private void requireCurrentRole(Issued issued) {
        issued.requireLiveRegistration().run();
        var current = tasks.currentOwner();
        var assignment = issued.context().role().assignment();
        assignment.requireLocal(workerId, current.workerExecutionIdentity());
        current.verifyCurrentOwner(issued.seal().getAttempt());
        tasks.verifyAdmissionDeadline(issued.seal().getDeadlineEpochMs());
    }
}
