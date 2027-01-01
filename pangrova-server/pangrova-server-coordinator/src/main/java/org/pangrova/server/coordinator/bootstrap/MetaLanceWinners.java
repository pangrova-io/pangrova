package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.LanceApproval;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Original;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners;
import org.pangrova.protocol.v2.SecurityContext;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

/** Bind every elected task to its exact sealed output and closed file prefix before Native finalization. */
final class MetaLanceWinners {
    private static final Duration BUDGET = Duration.ofSeconds(5);

    record Verified(LanceOrdinaryPublication publication, List<String> winnerSealSha256,
                    SecurityContext security, String nextPayloadSha256) {
        Verified {
            winnerSealSha256 = List.copyOf(winnerSealSha256);
            if (winnerSealSha256.size() != publication.winners().size()) {
                throw new IllegalArgumentException("Expected one Lance seal for every elected task");
            }
        }
    }

    private MetaLanceWinners() {}

    static Verified require(CoordinatorMetaRuntime runtime, LanceApproval approval, WriteCommitEntry intent) {
        var lease = MetaLanceInsert.accepted(approval);
        var base = approval.source();
        if (!intent.authorizationReceipt().equals(approval.receipt()) || !intent.writeMode().equals("INSERT")
                || !intent.tenantId().equals(base.key().tenant()) || intent.baseSnapshotId() != base.version()
                || intent.copyFile() != null || intent.cdcSource() != null
                || !intent.catalogName().equals(approval.catalog().getDescriptor().name())
                || !intent.tableName().equals(base.key().table().toString())) {
            throw new SecurityException("Lance journal differs from the issued declaration");
        }
        var reservation = new SourcePublicationReservation(base, intent.queryId(), intent.commitFingerprint(),
                "_pangrova/prepared/" + intent.commitFingerprint() + ".manifest", lease.snapshot(), lease.scope(),
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var projection = new LanceOrdinaryTerminalWinners.Intent(intent.queryId(), intent.tenantId(),
                intent.catalogName(), intent.tableName(), intent.ownerId(), intent.ownerIncarnation(),
                intent.executionFencingToken(), intent.writeMode(), intent.baseSnapshotId(),
                intent.writeOutputBinding(), intent.fragments());
        var outputs = LanceOrdinaryTerminalWinners.require(projection, reservation);
        if (outputs.size() != lease.winnerCount()) throw new SecurityException("Changed Lance winner cohort");
        var seals = new HashMap<String, String>();
        var winners = new ArrayList<LanceOrdinaryPublication.Winner>();
        var client = runtime.sourcePublicationAuthority().ordinarySlots();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var actor = runtime.sourceActor(deadline);
        var fragments = intent.fragments();
        SecurityContext security = null;
        var manifest = lease.manifest();
        for (var output : outputs) {
            manifest.ifPresent(output::requireBaseReceipt);
            var task = lease.winner(output.taskId(), fragments.get(winners.size()));
            if (security == null) security = task.getSecurity();
            if (!security.equals(task.getSecurity()) || !security.getTenantId().equals(intent.tenantId())
                    || !security.getPrincipal().equals(intent.principal())) {
                throw new SecurityException("Changed Lance winner security context");
            }
            var issued = Issued.require(new Original(task.toByteArray(), intent.writeOutputBinding(),
                    base, intent.authorizationReceipt()));
            var expected = output.requireAdmission(issued.seal(), issued.inventory());
            if (!expected.allocation().equals(issued.inventory()) || !expected.fingerprint().equals(issued.fingerprint())
                    || !intent.principal().equals(issued.principal())
                    || expected.maximumFileBytes() != issued.maximumFileBytes()
                    || expected.deadlineMs() != issued.deadlineEpochMs()
                    || !issued.matchesCatalog(approval.catalog().getDescriptor().sourceDeclaration())
                    || seals.put(output.taskId(), expected.fingerprint()) != null) {
                throw new SecurityException("Changed Lance output admission");
            }
            var transaction = output.expectedTransaction();
            if (!lease.scope().equals(transaction.revision().scopeSha256())) {
                throw new SecurityException("Lance transaction storage scope changed");
            }
            var data = client.verifiedData(actor, issued, transaction, output.empty(), deadline, workflow);
            winners.add(output.retained(data, transaction));
        }
        var publication = outputs.get(0).publication(reservation, winners, intent.timestampMs(), manifest);
        approval.requireCurrent();
        workflow.requireLive();
        return new Verified(publication, publication.winners().stream()
                .map(winner -> seals.get(winner.attempt().getTaskId())).toList(), security,
                lease.nextPayloadSha256(publication.rows()));
    }
}
