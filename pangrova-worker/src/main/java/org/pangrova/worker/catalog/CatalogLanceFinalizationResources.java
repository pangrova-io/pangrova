package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;
import org.pangrova.protocol.catalog.LanceFinalizationReadPlan;
import org.pangrova.protocol.catalog.LanceFinalizationPlanContext;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** Worker-local construction only. No default dispatch and no remote publication or receipt authority. */
final class CatalogLanceFinalizationResources {
    private final WorkerCatalogRegistry catalogs;
    private final ConnectorPluginInventory plugins;

    CatalogLanceFinalizationResources(WorkerCatalogRegistry catalogs, ConnectorPluginInventory plugins) {
        this.catalogs = Objects.requireNonNull(catalogs);
        this.plugins = Objects.requireNonNull(plugins);
    }

    /** Both budgets are already granted by the caller's original qualified execution; do not infer them per group. */
    record Original(CompactionPlanningRequest request, LanceFinalizationReadPlan readPlan,
            LanceCompactionFinalWorkerLease lease, LanceOrdinaryRewriteGroup.Profile profile,
            LanceCompactionAuthority.FinalIdentity identity, SourcePrepareInvocation invocation, TaskAttemptId issued) {
        static Original from(LanceFinalizationPlanContext.Expected context, TaskAttemptId issued) {
            var request = context.request();
            var identity = context.identity();
            var invocation = context.role().invocation();
            var lease = context.role().assignment();
            var plan = context.plan();
            if (!request.run().equals(plan.run()) || !request.table().equals(plan.table())
                    || !request.budget().equals(plan.budget())
                    || !identity.transactionId().equals(request.run().runId())
                    || !invocation.executionId().equals(identity.transactionId().toString())
                    || !invocation.fingerprint().equals(identity.intentSha256())
                    || !invocation.executionId().equals(issued.getQueryOrJobId())
                    || !issued.hasExecutionOwner() || !issued.hasWorkerExecutionIdentity()
                    || !issued.getWorkerExecutionIdentity().equals(lease.target().identity().toProto())
                    || issued.getControlEpoch() != lease.controlEpoch()
                    || issued.getExecutionOwner().getFencingToken() != lease.owner().fencingToken()
                    || !issued.getExecutionOwner().getOwnerId().equals(lease.owner().ownerId())
                    || !issued.getExecutionOwner().getOwnerIncarnation().equals(lease.owner().ownerIncarnation())) {
                throw new IllegalArgumentException("Finalization changed the original recorded maintenance request");
            }
            return new Original(request, context.readPlan(), lease, context.profile(),
                    identity, invocation, issued);
        }
    }

    Scope open(Original original, NodeMemoryPool node, MemoryArbitrator arbitrator, String registeredWorker,
            WorkerAdmissionFences.CurrentOwner currentOwner,
            Supplier<LanceCompactionAuthority.StageSource> originalSource, Runnable requireLiveRegistration,
            Runnable requireOriginalDurableSeal, Runnable confirmLocalRetirement) {
        Runnable requireOwned = () -> {
            requireLiveRegistration.run();
            original.lease().requireLocal(registeredWorker, currentOwner.workerExecutionIdentity());
            currentOwner.verifyCurrentOwner(original.issued());
        };
        requireOwned.run();
        var request = original.request();
        var service = plugins.acquireService(request.catalog().getConnectorProvider(),
                LanceCompactionCatalogFormat.class)
                .orElseThrow(() -> new IllegalStateException("Original Lance maintenance format is not installed"));
        try {
            var declaration = catalogs.acquirePrivateDeclaration(request.catalog(), request.tenant(), raw -> {
                if (!request.matchesDeployment(raw)) throw new IllegalArgumentException("Original declaration changed");
            });
            try {
                var exposed = declaration.declaration();
                var host = ConnectorServiceLease.captureHostContext();
                Runnable requireDurable = () -> host.call(() -> {
                    requireOwned.run();
                    requireOriginalDurableSeal.run();
                    requireOwned.run();
                    return null;
                });
                requireDurable.run();
                var source = service.call(format ->
                        format.openPlanningSource(exposed.declaration(), request, actual -> host.call(() -> {
                            if (!request.equals(actual)) {
                                throw new IllegalArgumentException("Finalization source request changed");
                            }
                            requireOwned.run();
                            var opened = originalSource.get();
                            requireOwned.run();
                            return opened;
                        })));
                requireOwned.run();
                var lease = original.lease();
                String digest = lease.digest(request, original.readPlan(), original.identity(), source,
                        original.profile());
                if (!MessageDigest.isEqual(original.invocation().requestSha256(), HexFormat.of().parseHex(digest))) {
                    throw new IllegalStateException("Lance finalization request differs from its durable issuance");
                }
                var storage = NativeStorageScopeResolver.ordinaryMaintenance(
                        request.catalog(), request.tenant(), source.accepted().getDatasetUri(), exposed);
                var run = new LanceFinalizationSession.Run(original.readPlan(), source, original.identity(),
                        original.profile(), storage, lease.deadlineEpochMs(), lease.readBytes(), lease.memoryBytes(),
                        lease.role() == LanceFinalizationRole.OBSERVER
                                ? LanceFinalizationRole.OBSERVER : LanceFinalizationRole.PRODUCER);
                return new Scope(LanceFinalizationSession.open(run, requireOwned, node, arbitrator),
                        service, declaration, original, requireOwned, requireDurable, confirmLocalRetirement);
            } catch (RuntimeException | Error failure) {
                suppress(failure, declaration::close);
                throw failure;
            }
        } catch (RuntimeException | Error failure) {
            suppress(failure, service::close);
            throw failure;
        }
    }

    private static final class ProviderReadJoin implements LanceCompactionFinalTransfer.ReadAccounting {
        private final LanceFinalizationSession reader;
        private int expectedRanges;
        private int joined;
        private boolean active;

        private ProviderReadJoin(LanceFinalizationSession reader, LanceCompactionFinalJoin.Frozen frozen) {
            this.reader = reader;
            this.expectedRanges = LanceFinalizationRangeJoin.expectedRanges(frozen);
        }

        private ProviderReadJoin(LanceFinalizationSession reader) {
            this.reader = reader;
        }

        @Override public void prepareRecovery(long[] exactExtents) {
            if (active || expectedRanges != 0 || joined != 0) {
                throw new IllegalStateException("Original recovery range accounting is already active");
            }
            int count = LanceFinalizationRangeJoin.expectedRanges(exactExtents);
            reader.bindRecoveredReadExtents(exactExtents);
            expectedRanges = count;
        }

        @Override public void begin(long bytes) {
            if (active || joined >= expectedRanges) {
                throw new IllegalStateException("The original provider range is already owned");
            }
            reader.beginProviderRead(bytes);
            active = true;
        }

        @Override public void finish(long verifiedBytes) {
            if (!active) throw new IllegalStateException("No original provider range to join");
            reader.finishProviderRead(verifiedBytes);
            active = false;
            ++joined;
        }

        @Override public void abort() {
            reader.abortProviderRead();
            active = false;
        }

        private void requireComplete() {
            if (active || expectedRanges == 0 || joined != expectedRanges) {
                throw new IllegalStateException("Every original final object range must join");
            }
        }
    }

    private static void suppress(Throwable initial, Runnable close) {
        try {
            close.run();
        } catch (RuntimeException | Error failure) {
            initial.addSuppressed(failure);
        }
    }

    @FunctionalInterface
    interface FrozenTransfer {
        void transfer(LanceFinalizationSession reader, LanceCompactionFinalJoin.Frozen frozen,
                LanceCompactionFinalTransfer.ReadAccounting readAccounting);
    }

    @FunctionalInterface
    interface IndexedRecovery {
        Optional<LanceCompactionFinalTransfer.ResumedIndexed> reopen(LanceCompactionFinalTransfer.ReadAccounting read);
    }

    /** Source declaration and plugin are retained until Native and original provider ranges actually join. */
    static final class Scope implements AutoCloseable {
        private final LanceFinalizationSession nativeScope;
        private final CatalogLancePlanningResources.Lifetime lifetime;
        private final Original original;
        private final Runnable requireOwned;
        private final Runnable requireDurable;

        private Scope(LanceFinalizationSession nativeScope, ConnectorServiceLease<?> service,
                WorkerCatalogRegistry.DeclarationLease declaration, Original original, Runnable requireOwned,
                Runnable requireDurable, Runnable confirmLocalRetirement) {
            this.nativeScope = nativeScope;
            this.original = original;
            this.requireOwned = requireOwned;
            this.requireDurable = requireDurable;
            this.lifetime = new CatalogLancePlanningResources.Lifetime(
                    nativeScope::cancel, nativeScope::close, service::close, declaration::close,
                    confirmLocalRetirement);
        }

        LanceCompactionFinalJoin freezeAndTransfer(CatalogLanceFinalizationOwner.StageFeed stages,
                FrozenTransfer transfer) {
            return run(stages, reader -> {
                reader.freeze();
                var frozen = new LanceCompactionFinalJoin.Frozen(
                        metadata(reader.output(0)), metadata(reader.output(1)));
                var accounting = new ProviderReadJoin(reader, frozen);
                transfer.transfer(reader, frozen, accounting);
                accounting.requireComplete();
                return frozen;
            });
        }

        LanceCompactionFinalJoin freezeOrReopenIndexed(CatalogLanceFinalizationOwner.StageFeed stages,
                LanceFinalizationSpill spill, IndexedRecovery recovery, FrozenTransfer transfer) {
            return run(stages, reader -> {
                var recovering = new ProviderReadJoin(reader);
                var resumed = recovery.reopen(recovering);
                if (resumed.isPresent()) {
                    recovering.requireComplete();
                    return resumed.orElseThrow().inventory().frozen();
                }
                var inventory = reader.freezeIndexed(spill, original.lease(), LanceCompactionIndexCandidate.MAX_FILES);
                var members = new java.util.ArrayList<MaintenanceStageObjectAuthority.Output>(inventory.indexFiles());
                for (int index = 0; index < inventory.indexFiles(); index++) {
                    var member = metadata(reader.output(index + 2));
                    members.add(new MaintenanceStageObjectAuthority.Output(member.uri(), member.bytes(),
                            member.sha256()));
                }
                var uuid = java.nio.ByteBuffer.wrap(inventory.successor());
                var remap = new LanceCompactionFinalJoin.RemappedIndex(
                        new java.util.UUID(uuid.getLong(), uuid.getLong()), inventory.fieldId(), members);
                var frozen = new LanceCompactionFinalJoin.Frozen(
                        metadata(reader.output(0)), metadata(reader.output(1)), remap);
                var accounting = new ProviderReadJoin(reader, frozen);
                transfer.transfer(reader, frozen, accounting);
                accounting.requireComplete();
                return frozen;
            });
        }

        LanceCompactionFinalJoin observe(CatalogLanceFinalizationOwner.StageFeed stages,
                LanceCompactionAuthority.FinalMetadataReceipts metadata) {
            return run(stages, reader -> new LanceCompactionFinalJoin.Observation(reader.observe(metadata)));
        }

        LanceCompactionFinalJoin observeIndexed(CatalogLanceFinalizationOwner.StageFeed stages,
                java.util.function.Supplier<LanceCompactionAuthority.IndexedObserverInput> input) {
            return run(stages, reader -> reader.observeIndexed(input.get()));
        }

        private LanceCompactionFinalJoin run(CatalogLanceFinalizationOwner.StageFeed stages,
                Function<LanceFinalizationSession, LanceCompactionFinalJoin.Outcome> action) {
            return lifetime.run(() -> {
                nativeScope.begin();
                try {
                    // Every settlement read reopens journal authority at its Coordinator endpoint.
                    // Retain the local before/after fence without querying the same remote seal twice per group.
                    stages.visit(requireOwned, stage -> nativeScope.reopen(stage.attempt(), stage.receipt()));
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
                requireDurable.run();
                var outcome = action.apply(nativeScope);
                var reads = nativeScope.join();
                requireDurable.run();
                return new LanceCompactionFinalJoin(original.invocation().invocationId(),
                        HexFormat.of().formatHex(original.invocation().requestSha256()), original.lease().target(),
                        new LanceCompactionFinalJoin.PhysicalReads(reads.requested(), reads.returned(),
                                reads.payloads(), reads.metadata(), reads.failures()), outcome);
            });
        }

        private LanceCompactionFinalJoin.Metadata metadata(LanceFinalizationNativeCalls.FrozenOutput output) {
            return new LanceCompactionFinalJoin.Metadata(original.identity().root() + "/" + output.path(),
                    output.bytes(), HexFormat.of().formatHex(output.sha256()));
        }

        void cancel() { lifetime.cancel(); }
        @Override public void close() { lifetime.close(); }
    }
}
