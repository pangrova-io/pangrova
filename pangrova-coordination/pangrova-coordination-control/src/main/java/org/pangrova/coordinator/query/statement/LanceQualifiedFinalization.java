package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Role;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;

import java.io.IOException;
import java.io.UncheckedIOException;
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
    private final LanceFinalizationSequence.PrivateDispatch client;

    /** Uses the original Coordinator journal before its independently authenticated Worker dispatch. */
    public LanceQualifiedFinalization(LanceFinalizationPeerEnrollments peers, HttpClient mutualTlsClient,
            String internalAuth, Clock clock, QueryStateJournal journal, TaskDispatcher tasks, Duration exitWait) {
        this.peers = Objects.requireNonNull(peers);
        var lifecycle = new LanceFinalizationTaskLifecycle(journal, tasks, exitWait);
        var transport = new LanceFinalizationPrivateClient(mutualTlsClient, internalAuth, peers::requireAuthenticated,
                clock);
        this.client = (dispatch, issued) -> {
            var worker = peers.requireOriginalRegistration(dispatch);
            var event = LanceFinalizationTaskIssuance.freeze(dispatch, issued, worker);
            lifecycle.issue(event);
            var reply = transport.execute(dispatch, issued);
            lifecycle.retainJoined(event);
            return reply;
        };
    }

    /** Original immutable per-role grant. It does not allocate, renew or select an execution owner. */
    public record Grants(ExecutionAnchor owner, long controlEpoch, long deadlineEpochMs,
            long producerReadBytes, long observerReadBytes, long memoryBytes) {}

    /** Selects the qualified pair once under the original recorded planner; retries retain that exact pair. */
    public WorkerCompactionPlanningLease.PublicationInvoker originalPublisher(
            LanceCompactionAuthority authority, Supplier<ConnectorServiceLease<LanceCompactionCatalogFormat>> format,
            CompactionPlanningRequest original, SourceSnapshot admitted, LanceOrdinaryRewriteGroup.Profile profile,
            Grants grants, Runnable requireOwned) {
        requireOwned.run();
        if (!original.run().runId().toString().equals(grants.owner().executionId())
                || grants.deadlineEpochMs() > original.deadlineEpochMs()
                || !admitted.table().key().equals(original.key())
                || !admitted.table().datasetUri().startsWith("s3://")) {
            throw new IllegalArgumentException("Lance finalization must retain the original recorded S3 run");
        }
        var pair = peers.select().orElseThrow(() -> new IllegalStateException("No independently qualified Lance pair"));
        var producer = lease(grants, pair, Role.PRODUCER, grants.producerReadBytes());
        var observer = lease(grants, pair, Role.OBSERVER, grants.observerReadBytes());
        var sequence = new LanceFinalizationSequence(authority,
                (admission, observed) -> {
                    try (var service = format.get()) {
                        return service.call(active -> active.finalizationReplacement(admission, observed));
                    }
                }, client);
        return (plan, settled, checkpoint) -> {
            Runnable current = () -> {
                checkpoint.run();
                requireOwned.run();
                peers.requireCurrent(pair);
            };
            current.run();
            var admission = admitted(original, admitted, plan);
            var counts = originalCounts(authority, admission, settled, current);
            var publication = authority.openPublicationObjects(admission, settled);
            var produce = new FinalizationDispatch(admission, publication.reservation(), original, profile, producer,
                    pair.producer().origin().resolve(LanceCompactionFinalCommand.PATH), Optional.empty());
            var observe = new FinalizationDispatch(admission, publication.reservation(), original, profile, observer,
                    pair.observer().origin().resolve(LanceCompactionFinalCommand.PATH), Optional.of(producer));
            try {
                sequence.execute(pair, produce, observe, settled, current);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            return new CompactionMaintenance.Publication(counts[0], counts[1], false);
        };
    }

    private static LanceCompactionFinalWorkerLease lease(Grants grants, LanceFinalizationWorkers.Pair pair,
            Role role, long readBytes) {
        return new LanceCompactionFinalWorkerLease(grants.owner(), grants.controlEpoch(), grants.deadlineEpochMs(),
                pair.producer().worker(), pair.observer().worker(), role, readBytes, grants.memoryBytes());
    }

    private static LanceCompactionAuthority.Admission admitted(CompactionPlanningRequest request,
            SourceSnapshot original, CompactionPlan plan) {
        if (!request.run().equals(plan.run()) || !request.table().equals(plan.table())
                || !request.budget().equals(plan.budget())) {
            throw new IllegalArgumentException("Lance publication differs from the original recorded plan");
        }
        return new LanceCompactionAuthority.Admission(request.principal(), plan, original);
    }

    private static long[] originalCounts(LanceCompactionAuthority authority,
            LanceCompactionAuthority.Admission admission,
            CompactionMaintenance.SettlementSource settled, Runnable current) {
        long[] counts = {0, 0};
        settled.visit(settlement -> {
            current.run();
            var page = settlement.page();
            if (page.groups().size() != settlement.receipts().size()) {
                throw new IllegalArgumentException("Incomplete original Lance settlement");
            }
            for (int index = 0; index < page.groups().size(); index++) {
                var exact = authority.reopenSettledStageObjects(admission, page.cursor().ordinal(),
                        settlement.receipts().get(index));
                counts[0] = Math.addExact(counts[0], page.groups().get(index).inputFiles());
                counts[1] = Math.addExact(counts[1], exact.data().size());
            }
        });
        if (counts[0] == 0 || counts[1] == 0) {
            throw new IllegalStateException("Empty Lance compaction must settle through its original no-rewrite owner");
        }
        return counts;
    }
}
