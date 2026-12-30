package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.coordinator.query.statement.CompactionSettlementReplay;
import org.pangrova.coordinator.query.statement.MaintenanceLeaseGuard;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission;
import org.pangrova.coordinator.query.statement.WorkerCompactionSuccessor;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.CompactionObjectLedger.Phase;
import org.pangrova.metastore.client.CompactionWindow;
import org.pangrova.metastore.client.PaimonCompactionPublication;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCompactionStageRequest;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.time.Duration;
import java.util.Optional;

/** Replays only the original already sealed metadata. It has no SQL, Worker, staging or provider-write entry. */
record MetaPaimonSealedRecovery(MetaPaimonCompactions factory, DistributedLease leases, Duration ttl) {
    enum Outcome { NONE, PUBLISHED, RETIRED_UNSUBMITTED }

    Outcome finish(TableMaintenanceRun row, ExecutionAnchor claim, Runnable claimLive) {
        var policy = factory.deployment().preparedRecovery();
        boolean alreadyRetired = row.state() == MaintenanceRunState.FAILED
                && "RETIRED_BEFORE_METADATA_SUBMISSION".equals(row.details().get("compaction_recovery"));
        if (policy.isEmpty() || (!alreadyRetired && row.state() != MaintenanceRunState.RUNNING) || !row.isWorkerCompaction()) return Outcome.NONE;
        if (!WorkerCompactionRecoveryRuntime.successor(claim, row)) throw denied();
        claimLive.run();
        var recorded = WorkerCompactionRunAdmission.reopen(row);
        var run = new ConnectorMaintenanceRun(row.tableId(), row.runId(), row.details().get("lease_holder"),
                Long.parseLong(row.details().get("lease_epoch")), row.versionBefore());
        var pages = factory.pages();
        var first = pages.firstSettled(run).orElse(null);
        if (first == null || !"PAIMON".equals(first.page().cursor().plan().table().format())) return Outcome.NONE;
        var plan = first.page().cursor().plan();
        var attempt = first.attempts().get(0);
        var group = new CompactionWindow(run.tableId(), run.runId(), run.epoch(), 0, attempt.group().ordinal());
        var stages = new MetaCompactionStages(pages.runtime(), pages.windows(), pages.objects(), pages.admission(), pages);
        var task = stages.original(group, attempt.attemptId()).orElseThrow().request();
        var bound = PaimonCompactionStageRequest.admitted(task);
        var work = CompactionStageCodec.decodeTask(task);
        var request = new CompactionPlanningRequest(run, bound.key(), plan.table(), plan.budget(), work.catalog(),
                task.getSecurity(), recorded.deadline().toEpochMilli());
        if (!bound.attempt().equals(attempt) || bound.pageOrdinal() != 0
                || !plan.budget().equals(recorded.budget()) || !row.actor().equals(request.principal())
                || !request.tenant().equals(row.details().get("maintenance_tenant"))
                || !recorded.securitySha256().equals(request.securitySha256())
                || !recorded.catalogSha256().equals(request.catalogSha256())
                || !recorded.tableSha256().equals(request.tableSha256())) throw denied();
        if (!policy.orElseThrow().qualifies(request.catalog(), request.tenant())) return Outcome.NONE;
        // This is an independent current Meta ACL, original source head and immutable deployment check.
        // A settled page alone is NOT permission to prepare metadata on a successor.
        var candidate = factory.sealedSource(request, Optional.empty());
        var ledger = candidate.session().read();
        if (ledger.isEmpty()) return Outcome.NONE;
        var observed = ledger.orElseThrow().ledger();
        boolean abandon = observed.phase() == Phase.WRITING && observed.slots().isEmpty();
        if (abandon && !policy.orElseThrow().qualifiesUnsubmittedRetirement(request.catalog(),request.tenant())
                || !abandon && (alreadyRetired || observed.phase() != Phase.SEALED)) return Outcome.NONE;
        var lease = leases.tryAcquire("table-maintenance:" + row.tableId(),
                claim.ownerId() + ":" + WorkerCompactionSuccessor.tableAttempt(claim), ttl).orElse(null);
        if (lease == null) throw new IllegalStateException("Original Paimon table lease is still held");
        try (var guard = new MaintenanceLeaseGuard(leases, lease, ttl)) {
            if (lease.epoch() <= run.epoch() || lease.holderId().equals(run.holder())) throw denied();
            Runnable live = () -> {
                claimLive.run();
                guard.requireHeld();
            };
            live.run();
            var authority = factory.sealedSource(request, Optional.of(new MetaCompactionObjectSession.Recovery(claim, lease, live)));
            var session = authority.session();
            var retained = session.ledger();
            if (!retained.equals(observed)) throw denied();
            if (abandon) {
                var call=session.call();
                var client=new PaimonCompactionPublication(session.runtime().compactionPage(),session.header(),
                        call.owner(),call.successor(),call.deadline(),call.workflow());
                // Meta atomically verifies ALL original settled pages, slots, proposal parts and this successor.
                // No SDK call, object access, publication or cleanup is possible from this branch.
                client.retireUnsubmitted();
                return Outcome.RETIRED_UNSUBMITTED;
            }
            String seal=retained.proof().orElseThrow();
            var owner = authority.reopenRecorded(request.key(), request.principal(), run);
            bound.requireOriginal(owner, request.deployment());
            var completed = authority.completedStages(owner);
            var settled = CompactionSettlementReplay.reopen(plan, pages::loadWindow, live);
            var counts = new long[2];
            settled.visit(item -> {
                var page = item.page();
                if (page.groups().isEmpty() || !completed.page(page).receipts().equals(item.receipts())) throw denied();
                for (int i = 0; i < item.receipts().size(); i++) {
                    counts[0] = Math.addExact(counts[0], page.groups().get(i).inputFiles());
                    counts[1] = Math.addExact(counts[1], item.receipts().get(i).outputFiles());
                }
            });
            if (counts[0] == 0 || counts[1] == 0) throw denied();
            var call = session.call();
            var client = new PaimonCompactionPublication(session.runtime().compactionPage(), session.header(),
                    call.owner(), call.successor(), call.deadline(), call.workflow());
            var proposal = client.restore(authority.plan(), seal);
            // SDK verification sees the original immutable bytes, not an object accessor or an issuer.
            try (var sdk = factory.plugins().acquireService("paimon", PaimonCatalogFormat.class).orElseThrow()) {
                sdk.call(format -> {
                    format.verifyCompactionProposal(owner, proposal);
                    return null;
                });
            }
            live.run();
            if (!session.ledger().equals(retained)) throw denied();
            MetaPaimonPreparation.publish(session, Optional.of(seal));
            var published = authority.published(owner).orElseThrow();
            if (!proposal.requestDigest().equals(published.requestSha256())
                    || !proposal.membershipDigest().equals(published.membershipSha256())
                    || !authority.plan().root().equals(published.root())
                    || published.snapshot() != Math.addExact(authority.plan().parentSnapshot(), 1L)) throw denied();
            return Outcome.PUBLISHED;
        } finally {
            leases.release(lease.leaseKey(), lease.holderId(), lease.epoch());
        }
    }

    private static SecurityException denied() {
        return new SecurityException("Paimon successor differs from the original sealed worker run");
    }
}
