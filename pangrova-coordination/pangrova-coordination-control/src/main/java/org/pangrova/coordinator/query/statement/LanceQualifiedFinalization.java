package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDrain;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceCompactionFinalAssignment;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceFinalizationSettlementExchange;
import org.pangrova.protocol.catalog.LanceFinalizationCatalogExchange;
import org.pangrova.protocol.catalog.LanceFinalizationPlanContext;
import org.pangrova.protocol.catalog.LanceFinalizationObjectExchange;
import org.pangrova.protocol.catalog.LanceFinalizationSourceExchange;
import org.pangrova.protocol.catalog.LanceOriginalSourceInventory;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Binds the qualified private publisher to the already recorded compaction run and planner SPI. */
@Internal
public final class LanceQualifiedFinalization {
    private final LanceFinalizationPeerEnrollments peers;
    private final LanceFinalizationPrivateClient transport;
    private final LanceFinalizationTaskLifecycle lifecycle;
    private final LanceFinalizationDispatchScopes scopes;

    /** Each planner, producer and observer has a separate physical task window in the same run. */
    public interface Journal extends LanceRecordedPlanningDispatch.Journal {
        void issue(FinalizationDispatch dispatch, TaskStateEvent event) throws IOException;
        void release(FinalizationDispatch dispatch, TaskStateEvent event, byte[] joined) throws IOException;
    }

    /** Uses the original task window before its independently authenticated Worker dispatch. */
    public LanceQualifiedFinalization(LanceFinalizationPeerEnrollments peers, HttpClient mutualTlsClient,
            String internalAuth, Clock clock, Journal journal, TaskDispatcher tasks, Duration exitWait,
            int maximumDispatches) {
        this.peers = Objects.requireNonNull(peers);
        lifecycle = new LanceFinalizationTaskLifecycle(journal, tasks, exitWait);
        scopes = new LanceFinalizationDispatchScopes(maximumDispatches, clock);
        transport = new LanceFinalizationPrivateClient(mutualTlsClient, internalAuth, peers::requireAuthenticated,
                clock);
    }

    /** Returns only the original live task seal after the authenticated Worker reopens its V51 issuance. */
    public TaskAdmissionSealRequest readOriginalTask(IssuedCompactionStages.Peer peer,
            LanceCompactionFinalCommand locator) throws IOException {
        return originalForWorker(peer, locator).scope().seal();
    }

    /** Resolves the exact live task catalog without transferring any SDK options or authority. */
    public LanceFinalizationCatalogExchange.Resolved readOriginalCatalog(
            IssuedCompactionStages.Peer peer, LanceCompactionFinalCommand locator) throws IOException {
        var opened = originalForWorker(peer, locator);
        var dispatch = opened.scope().dispatch();
        var invocation = opened.invocation().invocation();
        var catalog = LanceFinalizationCatalogExchange.Opened.from(locator,
                dispatch.request().tenant(), dispatch.request().catalog(),
                new LanceFinalizationCatalogExchange.RoleInput(dispatch.lease(), invocation));
        var plan = LanceFinalizationPlanContext.from(dispatch, opened.scope().publication().identity());
        scopes.requireActive(locator, opened.scope());
        return new LanceFinalizationCatalogExchange.Resolved(catalog, plan);
    }

    /** Reopens exactly one durably settled stage for the originally assigned Worker. */
    public LanceFinalizationSettlementExchange.Reply readOriginalSettlement(IssuedCompactionStages.Peer peer,
            LanceFinalizationSettlementExchange.Call call) throws IOException {
        var locator = call.locator();
        var original = originalForWorker(peer, locator).scope();
        Runnable requireActive = () -> scopes.requireActive(locator, original);
        var next = original.receipts().read(call.page(), requireActive);
        if (next.isEmpty()) return new LanceFinalizationSettlementExchange.Reply(call, 0, null);
        var settlement = next.orElseThrow();
        var groups = settlement.page().groups();
        var admission = original.dispatch().admission();
        if (call.groupIndex() >= groups.size() || settlement.receipts().size() != groups.size()
                || !admission.plan().equals(settlement.page().cursor().plan())) {
            throw new IllegalArgumentException("Requested group is not in the original settled page");
        }
        var expected = settlement.receipts().get(call.groupIndex());
        var exact = original.authority().reopenSettledStageObjects(admission, settlement.page().cursor().ordinal(),
                expected);
        if (!expected.equals(exact.receipt())) {
            throw new IllegalStateException("Reopened stage differs from its original settlement receipt");
        }
        var stage = LanceFinalizationSettlementExchange.Stage.from(admission, groups.get(call.groupIndex()),
                exact);
        requireActive.run();
        return new LanceFinalizationSettlementExchange.Reply(call, groups.size(), stage);
    }

    /** Retains mutation on the exact original publication session, limited to its assigned producer. */
    public Object originalFinalObjects(IssuedCompactionStages.Peer peer, LanceFinalizationObjectExchange.Call call)
            throws IOException {
        var original = originalForWorker(peer, call.locator()).scope();
        var lease = original.dispatch().lease();
        var indexed = lease.indexedContributor() == null ? null : finalSource(original);
        var result = LanceFinalizationOriginalObjects.execute(original.publication(), lease.role(), call, indexed);
        scopes.requireActive(call.locator(), original);
        return result;
    }

    /** Reopens the original immutable source only for its live, independently registered finalization role. */
    public LanceFinalizationSourceExchange.Opened readOriginalSource(IssuedCompactionStages.Peer peer,
            LanceCompactionFinalCommand locator) throws IOException {
        var live = originalForWorker(peer, locator).scope();
        var answer = LanceOriginalSourceInventory.from(finalSource(live));
        scopes.requireActive(locator, live);
        return new LanceFinalizationSourceExchange.Opened(locator, answer);
    }

    private static LanceCompactionAuthority.StageSource finalSource(LanceFinalizationDispatchScopes.Original live)
            throws IOException {
        var dispatch = live.dispatch();
        var recorded = Optional.ofNullable(dispatch.lease().indexedContributor());
        var retained = live.authority().openPlanningSource(new LanceCompactionAuthority.PlanningAdmission(
                dispatch.request(), dispatch.admission().source(), recorded.isPresent()));
        if (!recorded.equals(retained.btreeContributor())) {
            throw new IOException("Original Lance finalization source differs from the assigned BTree contributor");
        }
        return retained;
    }

    private record ReopenedWorkerScope(LanceFinalizationDispatchScopes.Original scope,
            LanceCompactionAuthority.FinalizationIssued invocation) {}

    private ReopenedWorkerScope originalForWorker(IssuedCompactionStages.Peer peer,
            LanceCompactionFinalCommand locator) throws IOException {
        var original = scopes.reopen(locator);
        var registered = peers.requireOriginalRegistration(original.dispatch());
        if (!registered.workerId().equals(peer.id()) || !registered.workerExecutionIdentity().equals(peer.identity())) {
            throw new IllegalArgumentException("Finalization task is assigned to another registered Worker");
        }
        var invocation = original.authority().reopenFinalization(
                original.dispatch(), locator, peer.id(), peer.identity());
        locator.requireOriginal(original.dispatch().lease().role(), invocation.invocation());
        if (!original.dispatch().privateEndpoint().toString().equals(invocation.invocation().workerEndpoint())) {
            throw new IllegalStateException("Original Lance finalization endpoint differs from durable issuance");
        }
        scopes.requireActive(locator, original);
        return new ReopenedWorkerScope(original, invocation);
    }

    private LanceFinalizationSequence.AuthenticatedReply dispatch(LanceCompactionAuthority authority,
            FinalizationDispatch dispatch, org.pangrova.connector.api.metadata.SourcePrepareInvocation issued,
            Runnable current, CompactionSettlementReplay.BoundedSource settled,
            LanceCompactionAuthority.FinalPublication publication) throws IOException {
        current.run();
        var worker = peers.requireOriginalRegistration(dispatch);
        var event = LanceFinalizationTaskIssuance.freeze(dispatch, issued, worker);
        lifecycle.issue(dispatch, event);
        var locator = LanceCompactionFinalCommand.from(dispatch.lease().role(), issued);
        var seal = TaskAdmissionSealRequest.parseFrom(event.issuance().admissionSeal());
        var receipts = new LanceFinalizationDispatchScopes.ReceiptPages(settled.newCursor()::next);
        var original = new LanceFinalizationDispatchScopes.Original(authority, dispatch, seal, current, receipts,
                publication);
        LanceFinalizationSequence.AuthenticatedReply reply;
        try (var scope = scopes.hold(locator, original)) {
            reply = transport.execute(dispatch, issued);
        }
        var released = lifecycle.retainJoined(dispatch, event);
        return reply.withDrain(new FinalizationDrain(seal, released));
    }

    /** Original immutable per-role grant. It does not allocate, renew or select an execution owner. */
    public record Grants(ExecutionAnchor owner, long controlEpoch, long deadlineEpochMs,
            long producerReadBytes, long observerReadBytes, long memoryBytes, long indexedProducerSpillBytes) {
        public Grants(ExecutionAnchor owner, long controlEpoch, long deadlineEpochMs, long producerReadBytes,
                long observerReadBytes, long memoryBytes) {
            this(owner, controlEpoch, deadlineEpochMs, producerReadBytes, observerReadBytes, memoryBytes, 0);
        }

        long requireIndexedSpill(CompactionPlanningRequest request) {
            long protocolLimit = org.pangrova.protocol.catalog.LanceScalarIndexProposal.MAX_INDEX_BYTES;
            if (indexedProducerSpillBytes <= 0 || indexedProducerSpillBytes > request.budget().maxOutputBytesPerGroup()
                    || indexedProducerSpillBytes > protocolLimit) {
                throw new IllegalStateException("Original indexed finalization has no bounded producer spill grant");
            }
            return indexedProducerSpillBytes;
        }
    }

    /** Selects the qualified pair once under the original recorded planner; retries retain that exact pair. */
    public WorkerCompactionPlanningLease.PublicationInvoker originalPublisher(
            LanceCompactionAuthority authority, Supplier<ConnectorServiceLease<LanceCompactionCatalogFormat>> format,
            CompactionPlanningRequest original, SourceSnapshot admitted, LanceOrdinaryRewriteGroup.Profile profile,
            Optional<LanceCompactionAuthority.StageSource.BTreeContributor> contributor,
            Grants grants, Runnable requireOwned) {
        requireOwned.run();
        if (!original.run().runId().toString().equals(grants.owner().executionId())
                || grants.deadlineEpochMs() > original.deadlineEpochMs()
                || !admitted.table().key().equals(original.key())
                || !admitted.reference().datasetUri().equals(original.table().location())) {
            throw new IllegalArgumentException("Lance finalization must retain the original recorded run and source");
        }
        org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(admitted.reference().datasetUri());
        return (plan, settled, checkpoint) -> {
            if (!(settled instanceof CompactionSettlementReplay.BoundedSource receiptSource)) {
                throw new IllegalArgumentException("Lance finalization requires the original sealed settlement source");
            }
            Runnable current = () -> {
                checkpoint.run();
                requireOwned.run();
            };
            current.run();
            var admission = admitted(original, admitted, plan);
            var counts = originalCounts(authority, admission, settled, contributor, current);
            var publication = authority.openPublicationObjects(admission, settled);
            var reservation = publication.reservation();
            var assignment = originalAssignment(authority, admission, reservation, original, grants,
                    contributor.orElse(null), current);
            var pair = new LanceFinalizationWorkers.Pair(
                    new LanceFinalizationWorkers.Target(assignment.producer().target(),
                            origin(assignment.producerEndpoint())),
                    new LanceFinalizationWorkers.Target(assignment.observer().target(),
                            origin(assignment.observerEndpoint())));
            assignment.requireOwner(grants.owner());
            if (assignment.producer().controlEpoch() != grants.controlEpoch()
                    || assignment.producer().deadlineEpochMs() != grants.deadlineEpochMs()
                    || assignment.producer().readBytes() != grants.producerReadBytes()
                    || assignment.observer().readBytes() != grants.observerReadBytes()
                    || assignment.producer().memoryBytes() != grants.memoryBytes()) {
                throw new IllegalStateException("Recovered Lance final roles changed the original resource grant");
            }
            Runnable currentPeer = () -> {
                current.run();
                peers.requireCurrentFor(pair, admitted.reference().datasetUri(), contributor.isPresent());
            };
            var sequence = new LanceFinalizationSequence(authority,

                    (bound, observed) -> {
                        try (var service = format.get()) {
                            return service.call(active -> active.finalizationReplacement(bound, observed));
                        }
                    }, (assigned, issued) -> dispatch(authority, assigned, issued, currentPeer, receiptSource,
                            publication));
            var produce = new FinalizationDispatch(admission, reservation, original, profile, assignment.producer(),
                    assignment.producerEndpoint(), Optional.empty());
            var observe = new FinalizationDispatch(admission, reservation, original, profile, assignment.observer(),
                    assignment.observerEndpoint(), Optional.of(assignment.producer()));
            try {
                sequence.execute(pair, produce, observe, settled, current);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            return new CompactionMaintenance.Publication(counts[0], counts[1], false);
        };
    }

    /** For the admitted recorded contributor only; preserve the independently enrolled pair across recovery. */
    LanceCompactionFinalAssignment originalAssignment(LanceCompactionAuthority authority,
            LanceCompactionAuthority.Admission admission, SourcePublicationReservation reservation,
            CompactionPlanningRequest request, Grants grants,
            LanceCompactionAuthority.StageSource.BTreeContributor originalBTree, Runnable current) {
        current.run();
        boolean indexed = originalBTree != null;
        long spill = indexed ? grants.requireIndexedSpill(request) : 0;
        var originalLocation = admission.source().reference().datasetUri();
        var assignment = authority.finalAssignment(admission, reservation, request, Optional.empty())
                .orElseGet(() -> {
                    var selected = peers.selectFor(originalLocation, indexed).orElseThrow(() ->
                            new IllegalStateException(
                                    "No independently qualified Lance pair for the original provider"));
                    current.run();
                    peers.requireCurrentFor(selected, originalLocation, indexed);
                    return authority.finalAssignment(admission, reservation, request,
                            Optional.of(assignment(grants, selected, originalBTree, spill))).orElseThrow();
                });
        if (!Objects.equals(assignment.producer().indexedContributor(), originalBTree)
                || assignment.producer().indexedSpillBytes() != spill) {
            throw new IllegalStateException("Recovered Lance final roles changed their original indexed spill grant");
        }
        return assignment;
    }

    private static LanceCompactionFinalAssignment assignment(Grants grants, LanceFinalizationWorkers.Pair pair,
            LanceCompactionAuthority.StageSource.BTreeContributor btree, long spill) {
        return new LanceCompactionFinalAssignment(
                lease(grants, pair, LanceFinalizationRole.PRODUCER, grants.producerReadBytes(), btree, spill),
                pair.producer().origin().resolve(LanceCompactionFinalCommand.PATH),
                lease(grants, pair, LanceFinalizationRole.OBSERVER, grants.observerReadBytes(), btree, 0),
                pair.observer().origin().resolve(LanceCompactionFinalCommand.PATH));
    }

    private static URI origin(URI endpoint) {
        return URI.create(endpoint.getScheme() + "://" + endpoint.getRawAuthority());
    }

    private static LanceCompactionFinalWorkerLease lease(Grants grants, LanceFinalizationWorkers.Pair pair,
            LanceFinalizationRole role, long readBytes, LanceCompactionAuthority.StageSource.BTreeContributor btree,
            long spill) {
        return new LanceCompactionFinalWorkerLease(grants.owner(), grants.controlEpoch(), grants.deadlineEpochMs(),
                pair.producer().worker(), pair.observer().worker(), role, readBytes, grants.memoryBytes(),
                btree, spill);
    }

    private static LanceCompactionAuthority.Admission admitted(CompactionPlanningRequest request,
            SourceSnapshot original, CompactionPlan plan) {
        if (!request.run().equals(plan.run()) || !request.table().equals(plan.table())
                || !request.budget().equals(plan.budget())) {
            throw new IllegalArgumentException("Lance publication differs from the original recorded plan");
        }
        return new LanceCompactionAuthority.Admission(request.principal(), plan, original);
    }

    static long[] originalCounts(LanceCompactionAuthority authority,
            LanceCompactionAuthority.Admission admission,
            CompactionMaintenance.SettlementSource settled,
            Optional<LanceCompactionAuthority.StageSource.BTreeContributor> contributor, Runnable current) {
        long[] counts = {0, 0};
        settled.visit(settlement -> {
            current.run();
            var page = settlement.page();
            if (!page.cursor().plan().equals(admission.plan())
                    || page.groups().size() != settlement.receipts().size()) {
                throw new IllegalArgumentException("Incomplete original Lance settlement");
            }
            for (int index = 0; index < page.groups().size(); index++) {
                var group = page.groups().get(index);
                var receipt = settlement.receipts().get(index);
                var original = new org.pangrova.connector.api.compaction.CompactionStage.Attempt(
                        admission.plan(), group, receipt.identity().attemptId());
                var recorded = LanceOrdinaryRewriteGroup.fromRecordedAttempt(original).btreeContributor();
                if (!contributor.equals(Optional.ofNullable(recorded))
                        || (recorded != null && (counts[0] != 0 || page.groups().size() != 1))) {
                    throw new IllegalStateException(
                            "Lance rewrite requires an independently qualified finalizer for its exact contributor");
                }
                if (!receipt.identity().equals(original.identity())) {
                    throw new IllegalArgumentException("Lance settlement changed its original stage identity");
                }
                var exact = authority.reopenSettledStageObjects(admission, page.cursor().ordinal(), receipt);
                if (!exact.receipt().equals(receipt)) {
                    throw new IllegalStateException("Lance finalization changed its original settled receipt");
                }
                counts[0] = Math.addExact(counts[0], group.inputFiles());
                counts[1] = Math.addExact(counts[1], exact.data().size());
            }
        });
        if (counts[0] == 0 || counts[1] == 0) {
            throw new IllegalStateException("Empty Lance compaction must settle through its original no-rewrite owner");
        }
        return counts;
    }
}
