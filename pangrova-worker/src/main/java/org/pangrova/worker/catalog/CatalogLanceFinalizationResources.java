package org.pangrova.worker.catalog;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceFinalizationReadPlan;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Function;

/** Worker-local construction only. No default dispatch and no remote publication or receipt authority. */
final class CatalogLanceFinalizationResources {
    private final WorkerCatalogRegistry catalogs;
    private final ConnectorPluginInventory plugins;
    private final BiFunction<SourceCatalogDeclaration, String, ManagedSourceCatalog> authorities;

    CatalogLanceFinalizationResources(WorkerCatalogRegistry catalogs, ConnectorPluginInventory plugins,
            BiFunction<SourceCatalogDeclaration, String, ManagedSourceCatalog> authorities) {
        this.catalogs = Objects.requireNonNull(catalogs);
        this.plugins = Objects.requireNonNull(plugins);
        this.authorities = Objects.requireNonNull(authorities);
    }

    /** Both budgets are already granted by the caller's original qualified execution; do not infer them per group. */
    record Original(LanceCompactionAuthority.FinalizationDispatch dispatch,
            LanceCompactionAuthority.FinalIdentity identity, SourcePrepareInvocation invocation, TaskAttemptId issued) {
        Original {
            var request = dispatch.request();
            var admission = dispatch.admission();
            var lease = dispatch.lease();
            var plan = admission.plan();
            if (!request.run().equals(plan.run()) || !request.table().equals(plan.table())
                    || !request.budget().equals(plan.budget())
                    || !request.key().equals(admission.source().table().key())
                    || !request.principal().equals(admission.principal())
                    || !identity.transactionId().equals(request.run().runId())
                    || !invocation.executionId().equals(identity.transactionId().toString())
                    || !invocation.fingerprint().equals(identity.intentSha256())
                    || !dispatch.reservation().fingerprint().equals(identity.intentSha256())
                    || !dispatch.privateEndpoint().toASCIIString().equals(invocation.workerEndpoint())
                    || !invocation.executionId().equals(issued.getQueryOrJobId())
                    || !issued.hasExecutionOwner() || !issued.hasWorkerExecutionIdentity()
                    || !issued.getWorkerExecutionIdentity().equals(lease.target().identity().toProto())
                    || issued.getControlEpoch() != lease.controlEpoch()
                    || issued.getExecutionOwner().getFencingToken() != lease.owner().fencingToken()
                    || !issued.getExecutionOwner().getOwnerId().equals(lease.owner().ownerId())
                    || !issued.getExecutionOwner().getOwnerIncarnation().equals(lease.owner().ownerIncarnation())) {
                throw new IllegalArgumentException("Finalization changed the original recorded maintenance request");
            }
        }

        CompactionPlanningRequest request() { return dispatch.request(); }
        LanceCompactionAuthority.Admission admission() { return dispatch.admission(); }
        LanceCompactionFinalWorkerLease lease() { return dispatch.lease(); }
        LanceOrdinaryRewriteGroup.Profile profile() { return dispatch.profile(); }
    }

    Scope open(Original original, NodeMemoryPool node, MemoryArbitrator arbitrator, String registeredWorker,
            WorkerAdmissionFences.CurrentOwner currentOwner, Runnable requireLiveRegistration) {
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
                var authority = authorities.apply(exposed.declaration(), request.tenant());
                var host = ConnectorServiceLease.captureHostContext();
                Runnable requireDurable = () -> host.call(() -> {
                    requireOwned.run();
                    validateIssuance(original, authority, registeredWorker, currentOwner.workerExecutionIdentity());
                    return null;
                });
                requireDurable.run();
                var source = service.call(format ->
                        format.openPlanningSource(exposed.declaration(), request, actual -> host.call(
                                () -> reopen(original, authority, actual, requireOwned))));
                requireOwned.run();
                var lease = original.lease();
                String digest = lease.digest(request, original.admission(), original.identity(), source,
                        original.profile());
                if (!MessageDigest.isEqual(original.invocation().requestSha256(), HexFormat.of().parseHex(digest))) {
                    throw new IllegalStateException("Lance finalization request differs from its durable issuance");
                }
                var storage = NativeStorageScopeResolver.create(
                        request.catalog(), request.tenant(), exposed.resolved());
                var run = new LanceFinalizationSession.Run(LanceFinalizationReadPlan.from(original.admission()), source,
                        original.identity(),
                        original.profile(), storage, lease.deadlineEpochMs(), lease.readBytes(), lease.memoryBytes(),
                        lease.role() == LanceCompactionFinalWorkerLease.Role.OBSERVER
                                ? LanceFinalizationSession.Role.OBSERVER : LanceFinalizationSession.Role.PRODUCER);
                return new Scope(LanceFinalizationSession.open(run, requireOwned, node, arbitrator),
                        service, declaration, original, requireDurable);
            } catch (RuntimeException | Error failure) {
                suppress(failure, declaration::close);
                throw failure;
            }
        } catch (RuntimeException | Error failure) {
            suppress(failure, service::close);
            throw failure;
        }
    }

    private static void validateIssuance(Original original, ManagedSourceCatalog authority,
            String workerId, WorkerExecutionIdentity peer) {
        if (!(authority instanceof LanceCompactionAuthority.Provider provider)) {
            throw new IllegalStateException("Original Lance invocation authority is unavailable");
        }
        var locator = LanceCompactionFinalCommand.from(original.lease().role(), original.invocation());
        provider.lanceCompactionAuthority().reopenFinalization(original.dispatch(), locator, workerId, peer);
    }

    private static LanceCompactionAuthority.StageSource reopen(Original original, ManagedSourceCatalog authority,
            CompactionPlanningRequest actual, Runnable requireOwned) {
        requireOwned.run();
        if (!original.request().equals(actual) || !(authority instanceof LanceCompactionAuthority.Provider provider)) {
            throw new IllegalArgumentException("Missing original Lance read-only plan authority");
        }
        var live = authority.snapshot(authority.load(actual.key()).orElseThrow());
        var admitted = original.admission().source().table();
        if (live.table().revision() != admitted.revision()) {
            throw new IllegalStateException("Finalization lost the original current catalog revision");
        }
        return provider.lanceCompactionAuthority().openPlanningSource(
                new LanceCompactionAuthority.PlanningAdmission(actual, live));
    }

    private static final class ProviderReadJoin implements LanceCompactionFinalTransfer.ReadAccounting {
        private final LanceFinalizationSession reader;
        private int joined;
        private boolean active;

        private ProviderReadJoin(LanceFinalizationSession reader) {
            this.reader = reader;
        }

        @Override public void begin(long bytes) {
            if (active || joined >= 2) throw new IllegalStateException("The original provider range is already owned");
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
            if (active || joined != 2) throw new IllegalStateException("Both original metadata reads must join");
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

    /** Source declaration and plugin are retained until Native and original provider ranges actually join. */
    static final class Scope implements AutoCloseable {
        private final LanceFinalizationSession nativeScope;
        private final CatalogLancePlanningResources.Lifetime lifetime;
        private final Original original;
        private final Runnable requireOwned;

        private Scope(LanceFinalizationSession nativeScope, ConnectorServiceLease<?> service,
                WorkerCatalogRegistry.DeclarationLease declaration, Original original, Runnable requireOwned) {
            this.nativeScope = nativeScope;
            this.original = original;
            this.requireOwned = requireOwned;
            this.lifetime = new CatalogLancePlanningResources.Lifetime(
                    nativeScope::cancel, nativeScope::close, service::close, declaration::close);
        }

        LanceCompactionFinalJoin freezeAndTransfer(CatalogLanceFinalizationOwner.StageFeed stages,
                FrozenTransfer transfer) {
            return run(stages, reader -> {
                reader.freeze();
                var frozen = new LanceCompactionFinalJoin.Frozen(
                        metadata(reader.output(0)), metadata(reader.output(1)));
                var accounting = new ProviderReadJoin(reader);
                transfer.transfer(reader, frozen, accounting);
                accounting.requireComplete();
                return frozen;
            });
        }

        LanceCompactionFinalJoin observe(CatalogLanceFinalizationOwner.StageFeed stages,
                LanceCompactionAuthority.FinalMetadataReceipts metadata) {
            return run(stages, reader -> new LanceCompactionFinalJoin.Observation(reader.observe(metadata)));
        }

        private LanceCompactionFinalJoin run(CatalogLanceFinalizationOwner.StageFeed stages,
                Function<LanceFinalizationSession, LanceCompactionFinalJoin.Outcome> action) {
            return lifetime.run(() -> {
                nativeScope.begin();
                try {
                    stages.visit(requireOwned, stage -> nativeScope.reopen(stage.attempt(), stage.receipt()));
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
                var outcome = action.apply(nativeScope);
                var reads = nativeScope.join();
                requireOwned.run();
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
