package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metastore.client.CompactionObjectLedger.Phase;
import org.pangrova.metastore.client.PaimonCompactionPublication;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.CompletedStages;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.Preparation;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject.Plan;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Reopening a sealed proposal reads its original wire bytes. An uncertain start never permits another SDK call. */
final class MetaPaimonPreparation extends MetaPaimonSlots implements Preparation {
    private final MetaPaimonCompactionAuthority authority;
    private final CompletedStages stages;
    private final PaimonCatalogFormat format;

    MetaPaimonPreparation(MetaPaimonCompactionAuthority authority, CompletedStages stages, PaimonCatalogFormat format) {
        super(authority.session(), authority.plan());
        this.authority = authority;
        this.stages = stages;
        this.format = format;
    }

    private static PaimonCompactionPublication client(MetaCompactionObjectSession session) {
        var call = session.call();
        return new PaimonCompactionPublication(session.runtime().compactionPage(), session.header(), call.owner(),
                call.successor(), call.deadline(), call.workflow());
    }

    @Override public CompletedStages completed() { return stages; }

    @Override public Optional<PaimonCatalogProposal> restore() {
        stages.requireActive();
        var ledger = session.ledger();
        if (ledger.phase() == Phase.ADMITTED) return Optional.empty();
        if (ledger.phase() != Phase.SEALED) throw new IllegalStateException("Paimon preparation is unresolved");
        var proposal = client(session).restore(plan, ledger.proof().orElseThrow());
        format.verifyCompactionProposal(stages.recorded(), proposal);
        return Optional.of(proposal);
    }

    @Override public void begin() {
        stages.requireActive();
        startWriter();
    }

    @Override public void retain(PaimonCatalogProposal proposal, List<Receipt> members) {
        stages.requireActive();
        format.verifyCompactionProposal(stages.recorded(), proposal);
        client(session).seal(proposal, members);
    }

    static void publish(MetaCompactionObjectSession session, Optional<String> proof) {
        client(session).publish(proof);
    }

    @Override public PaimonRetainedPublication publish(PaimonCatalogProposal proposal) {
        if (!proposal.equals(restore().orElseThrow())) throw new SecurityException("Paimon sealed proposal changed");
        publish(session, Optional.of(session.ledger().proof().orElseThrow()));
        return authority.published(stages.recorded()).orElseThrow();
    }

    static PaimonRetainedPublication accepted(Plan plan, TableMaintenanceRun run) {
        var details = run.details();
        var reference = UUID.fromString(details.get("paimon_reference"));
        PaimonWriteTaskContract.requireReference(reference);
        var result = new PaimonRetainedPublication(plan.root(), reference,
                Long.parseLong(details.get("paimon_snapshot_id")), plan.fingerprint(),
                details.get("paimon_request_sha256"), details.get("paimon_membership_sha256"),
                Long.parseLong(details.get("paimon_members")));
        if (reference.equals(plan.parentRevision()) || result.snapshot() != plan.parentSnapshot() + 1
                || !PaimonCompactionAuthority.version(result).token().equals(run.versionAfter())) {
            throw new IllegalStateException("Paimon publication differs from its terminal receipt");
        }
        return result;
    }
}
