package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.metastore.client.CompactionObjectLedger.Group;
import org.pangrova.metastore.client.CompactionWindow;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.Admission;
import org.pangrova.protocol.catalog.PaimonCompactionStageRequest;
import org.pangrova.protocol.catalog.PaimonHostCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject.Plan;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.util.List;
import java.util.Optional;

/** The exact same admission drives planning, dispatch, settled physical outputs and the final SDK proposal. */
record MetaPaimonCompactionAuthority(Admission admission, MetaPaimonParent parent,
        MetaCompactionObjectSession session, CoordinatorCompactionDeployment deployment, MetaCompactionPages pages)
        implements PaimonHostCompactionAuthority, PaimonCompactionAuthority.Provider {
    @Override public PaimonCompactionAuthority paimonCompactionAuthority() { return this; }

    @Override public MowQualification paimonMowCompactionQualification() {
        return new PaimonMowPlacement(deployment.paimonMow()).catalogPolicy();
    }

    @Override public LookupMorQualification paimonLookupMorCompactionQualification() {
        return lookupPolicy(deployment);
    }

    static LookupMorQualification lookupPolicy(CoordinatorCompactionDeployment deployment) {
        return deployment.paimonLookupMor().isEmpty() ? LookupMorQualification.NONE
                : new PaimonLookupMorPlacement(deployment.paimonLookupMor()).catalogPolicy();
    }

    @Override public DynamicHashQualification paimonDynamicHashCompactionQualification() {
        return new PaimonDynamicHashPlacement(deployment.paimonDynamicHash()).catalogPolicy();
    }

    private void require(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        if (!admission.key().equals(key) || !admission.principal().equals(principal) || !admission.run().equals(run)) {
            throw new SecurityException("Paimon maintenance owner changed");
        }
    }

    @Override public Admission inspect(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        require(key, principal, run);
        var row = session.read();
        session.commit(row.isPresent() ? row.orElseThrow().ledger() : session.header(), true);
        return admission;
    }

    @Override public Admission reopen(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return reopenRecorded(key, principal, run).admission();
    }

    @Override public Recorded admit(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        require(key, principal, run);
        if (session.recovery().isPresent()) throw new SecurityException("Recovery cannot admit another plan");
        return new Recorded(admission, session.admit());
    }

    @Override public Recorded reopenRecorded(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        require(key, principal, run);
        return new Recorded(admission, session.admittedAt());
    }

    private void verify(Recorded owner) {
        if (!owner.admission().equals(admission) || !session.admittedAt().equals(owner.admittedAt())) {
            throw new SecurityException("Paimon maintenance admission changed");
        }
    }

    @Override public List<Receipt> originalMembers(Recorded owner, long start, int limit) {
        verify(owner);
        return parent.page(start, limit);
    }

    @Override public Optional<Receipt> originalMember(Recorded owner, String uri) {
        verify(owner);
        return parent.member(uri);
    }

    Plan plan() {
        var head = admission.publication();
        return new Plan(head.root(), head.revision(), head.snapshot(), admission.fingerprint());
    }

    private CompactionWindow window(CompactionStage.Attempt attempt, long page) {
        var run = admission.run();
        if (!run.equals(attempt.plan().run())) throw new SecurityException("Paimon stage belongs to another run");
        return new CompactionWindow(run.tableId(), run.runId(), run.epoch(), page, attempt.group().ordinal());
    }

    private MetaPaimonStage issued(Recorded owner, CompactionStage.Attempt attempt, long ordinal,
            Optional<PaimonCompactionStageRequest> active) {
        var target = window(attempt, ordinal);
        var stages = new MetaCompactionStages(pages.runtime(), pages.windows(), pages.objects(),
                pages.admission(), pages);
        var original = stages.original(target, attempt.attemptId()).orElseThrow().request();
        var bound = PaimonCompactionStageRequest.admitted(original);
        if (!attempt.equals(bound.attempt()) || bound.pageOrdinal() != ordinal
                || active.isPresent() && !active.orElseThrow().matchesCanonicalBytes(original.toByteArray())) {
            throw new SecurityException("Paimon stage differs from the original task");
        }
        bound.requireOriginal(owner, admission.declaration().deployment());
        var group = new Group(attempt.group().ordinal(), attempt.attemptId(), bound.attemptSha256());
        var row = session.header().stage(ordinal, group);
        var stage = new MetaCompactionObjectSession(session.runtime(), row, session.recovery());
        return new MetaPaimonStage(stage, plan(), owner, parent, attempt, deployment);
    }

    @Override public StageReservations openStage(Recorded owner, PaimonCompactionStageRequest request) {
        if (session.recovery().isPresent()) throw new SecurityException("Recovery cannot issue a physical stage");
        verify(owner);
        var stage = issued(owner, request.attempt(), request.pageOrdinal(), Optional.of(request));
        stage.requireActive();
        return stage;
    }

    @Override public CompletedStages completedStages(Recorded owner) {
        verify(owner);
        pages.requireAllPaimonDrains(admission.run());
        return new CompletedStages() {
            private CompletedPage current;

            @Override public Recorded recorded() { return owner; }
            @Override public void requireActive() { verify(owner); }

            @Override public synchronized CompletedPage page(CompactionPlanPage expected) {
                requireActive();
                var state = pages.load(expected.cursor()).orElseThrow();
                if (!state.issued().page().equals(expected) || !expected.cursor().plan().run().equals(admission.run())) {
                    throw new SecurityException("Paimon page differs from the original plan");
                }
                current = new CompletedPage(expected, state.issued().attempts(), state.settled().orElseThrow());
                return current;
            }

            @Override public synchronized List<CompletedObject> outputs(CompactionStage.Attempt attempt,
                    CompactionStage.Receipt receipt) {
                requireActive();
                int index = current == null ? -1 : current.attempts().indexOf(attempt);
                if (index < 0 || !current.receipts().get(index).equals(receipt)) {
                    throw new SecurityException("Paimon output differs from the drained page");
                }
                return issued(owner, attempt, current.page().cursor().ordinal(), Optional.empty()).completed(receipt);
            }
        };
    }

    @Override public Preparation prepare(Recorded owner, PaimonCatalogFormat format) {
        return new MetaPaimonPreparation(this, completedStages(owner), format);
    }

    private Optional<TableMaintenanceRun> terminal(Recorded owner, MaintenanceRunState expected) {
        if (!admission.equals(owner.admission())
                || !session.read().orElseThrow().admittedAt().equals(owner.admittedAt())) {
            throw new SecurityException("Foreign Paimon settlement");
        }
        var run = new MetaTableMaintenanceStore(session.runtime()).findRun(admission.run().runId()).orElseThrow();
        if (run.state() == MaintenanceRunState.RUNNING) return Optional.empty();
        if (!run.tableId().equals(admission.run().tableId()) || !run.runId().equals(admission.run().runId())
                || !run.versionBefore().equals(admission.run().versionBefore())
                || !admission.fingerprint().equals(run.details().get("paimon_compaction_fingerprint"))) {
            throw new SecurityException("Paimon terminal decision differs from its admission");
        }
        if (run.state()==MaintenanceRunState.FAILED && "RETIRED_BEFORE_METADATA_SUBMISSION".equals(run.details().get("compaction_recovery"))) {
            if (!run.versionAfter().isEmpty() || run.details().containsKey("paimon_reference") || run.details().containsKey("paimon_snapshot_id")) {
                throw new SecurityException("Unsubmitted Paimon retirement cannot publish a version");
            }
            return Optional.empty();
        }
        if (run.state() == MaintenanceRunState.SKIPPED) {
            if (!run.versionBefore().equals(run.versionAfter()) || run.details().containsKey("paimon_reference")
                    || run.details().containsKey("paimon_snapshot_id")) throw new SecurityException("Changed Paimon no-rewrite");
            return expected == MaintenanceRunState.SKIPPED ? Optional.of(run) : Optional.empty();
        }
        if (run.state() != expected) throw new SecurityException("Paimon terminal decision differs from its admission");
        return Optional.of(run);
    }

    private void requireEmpty(CompactionPlanPage empty) {
        var state = pages.load(empty.cursor()).orElseThrow();
        if (!empty.cursor().plan().run().equals(admission.run()) || empty.cursor().ordinal() != 0
                || !empty.groups().isEmpty() || empty.next().isPresent() || !state.issued().page().equals(empty)
                || !state.settled().orElseThrow().isEmpty()) {
            throw new SecurityException("Incomplete original Paimon empty plan");
        }
    }

    @Override public void completeNoRewrite(Recorded owner, CompactionPlanPage empty) {
        verify(owner);
        requireEmpty(empty);
        MetaPaimonPreparation.publish(session, Optional.empty());
    }

    @Override public boolean noRewriteCompleted(Recorded owner, CompactionPlanPage empty) {
        requireEmpty(empty);
        return terminal(owner, MaintenanceRunState.SKIPPED).isPresent();
    }

    @Override public Optional<PaimonRetainedPublication> published(Recorded owner) {
        return terminal(owner, MaintenanceRunState.SUCCEEDED).map(run ->
                MetaPaimonPreparation.accepted(plan(), run));
    }
}
