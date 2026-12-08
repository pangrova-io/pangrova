package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalTaskRequests;
import org.pangrova.protocol.v2.TaskRequest;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Optional;
import java.util.UUID;

/** Original Paimon maintenance admission on the same locked catalog head and lease authorities. */
@Internal
public final class JdbcPaimonCompactionAuthority implements PaimonCompactionAuthority {
    private final SourceCatalogDeployment deployment;
    private final JdbcPaimonCatalogSelection selection;

    /** Reuses the serving catalog's deployment and authoritative source selection. */
    public JdbcPaimonCompactionAuthority(DataSource db, SourceCatalogDeployment deployment) {
        this.deployment = Objects.requireNonNull(deployment);
        this.selection = new JdbcPaimonCatalogSelection(db, deployment);
    }

    @Override
    public Recorded admit(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return selection.read(key.tenant(), (c, declaration) ->
                JdbcPaimonCompactionAdmissions.record(c, current(c, declaration, key, principal, run)));
    }

    @Override
    public Recorded reopenRecorded(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return selection.read(key.tenant(), (c, declaration) ->
                JdbcPaimonCompactionAdmissions.reopen(c, original(c, declaration, key, principal, run)));
    }

    @Override
    public Admission reopen(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return selection.read(key.tenant(), (c, declaration) -> original(c, declaration, key, principal, run));
    }

    @Override
    public List<CatalogObjectMembership.Receipt> originalMembers(Recorded recorded, long start, int limit) {
        Objects.requireNonNull(recorded);
        var admission = recorded.admission();
        var expected = admission.publication();
        if (start < 0 || start > expected.memberCount() || limit < 1 || limit > MAX_ORIGINAL_MEMBERS_PER_PAGE) {
            throw new IllegalArgumentException("Invalid original Paimon compaction membership page");
        }
        var key = admission.key();
        return selection.read(key.tenant(), (c, declaration) -> {
            var current = selection.activeTable(c, key).orElseThrow(() ->
                    new IllegalStateException("No active retained Paimon table for maintenance"));
            var head = JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(), current, false);
            JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, admission.principal(),
                    admission.run(), true);
            // Compare the immutable projection and recorded owner, not current HEAD or a
            // caller's original wire on every page. Admission already binds the wire digest.
            var source = JdbcPaimonAcceptedRequests.requireRevision(c, head.root(),
                    PaimonCompactionAuthority.retainedRevision(admission.run().versionBefore()));
            JdbcPaimonInitialSchemas.requireAcceptedSeed(c, source, head.seed());
            if (!source.equals(expected) || !head.seed().equals(admission.seed())
                    || !declaration.equals(admission.declaration())
                    || !JdbcPaimonCompactionAdmissions.reopen(c, admission).equals(recorded)) {
                throw new IllegalStateException("Paimon member page differs from the recorded maintenance source");
            }
            return JdbcPaimonAcceptedRequests.members(c, source, start, limit);
        });
    }

    /**
     * Borrow the original issued Worker request from the authenticated Worker resource
     * assembly. This authority does not supply a Worker identity, dispatch or drain receipt.
     */
    @Override
    public StageReservations openStage(Recorded recorded, TaskRequest request) {
        Objects.requireNonNull(recorded);
        CanonicalTaskRequests.validateForAdmission(request);
        var work = CompactionStageCodec.decodeTask(request);
        var owner = recorded.admission();
        var root = owner.publication().root();
        var catalog = work.catalog();
        var plan = work.attempt().plan();
        if (!plan.run().equals(owner.run())
                || !plan.source().equals(PaimonCompactionAuthority.version(owner.publication()))
                || !plan.table().format().equals("PAIMON")
                || !plan.table().formatTableUuid().equals(root.tableUuid().toString())
                || !plan.table().location().equals(root.scope().tableRoot())
                || !plan.table().schemaFingerprint().equals(root.schemaFingerprint())
                || !catalog.getConnectorProvider().equals("paimon")
                || !catalog.getCatalogName().equals(deployment.catalog())
                || !catalog.getCatalogIncarnationId().equals(deployment.incarnation())
                || catalog.getCatalogRevision() != deployment.revision()
                || !catalog.getConfigurationFingerprint().equals(
                        CatalogDeploymentFingerprint.checksum(owner.declaration()))
                || !request.getSecurity().getTenantId().equals(root.tenant())
                || !request.getSecurity().getPrincipal().equals(owner.principal())
                || !work.schemaName().equals(root.schema()) || !work.tableName().equals(root.table())) {
            throw new IllegalArgumentException("Paimon stage request differs from the original retained admission");
        }
        var stage = new JdbcPaimonCompactionStageReservations(this, recorded, request, work);
        stage.requireActive();
        return stage;
    }

    @FunctionalInterface
    interface StageOperation<T> {
        T run(Connection connection) throws SQLException;
    }

    @Override
    public CompletedStages completedStages(Recorded recorded) {
        currentTransaction(recorded, c -> {
            JdbcPaimonCompletedStages.requireCompleted(c, recorded);
            return null;
        });
        return new JdbcPaimonCompletedStages(this, recorded);
    }

    @Override
    public Preparation prepare(Recorded recorded, PaimonCatalogFormat format) {
        return new JdbcPaimonCompactionPreparation(this, completedStages(recorded), Objects.requireNonNull(format));
    }

    @Override
    public Optional<PaimonRetainedPublication> recoverPreparedPublication(SourceTableKey key, String principal,
            ConnectorMaintenanceRun original, PublicationRecoveryGrant grant, PaimonCatalogFormat format) {
        Objects.requireNonNull(grant);
        Objects.requireNonNull(format);
        if (!grant.execution().executionId().equals(original.runId().toString())
                || grant.maintenanceEpoch() <= original.epoch()
                || grant.maintenanceHolder().equals(original.holder())) {
            throw new IllegalArgumentException("Paimon recovery requires the original run and a newer lease");
        }
        // Reading the immutable candidate does not grant any stage, reservation, or publication right.
        var observed = selection.read(key.tenant(), (c, declaration) ->
                recoverCandidate(c, declaration, key, principal, original, format));
        if (observed.isEmpty()) return Optional.empty();
        var candidate = observed.orElseThrow();
        var preparation = candidate.preparation();
        var recorded = preparation.completed().recorded();
        var proposal = candidate.proposal();
        var accepted = preparation.confirmedPublication(recorded, proposal);
        if (accepted.isPresent()) return accepted;
        return Optional.of(JdbcPaimonCommitAcknowledgement.confirm(() -> selection.read(key.tenant(), (c, declaration) -> {
            var reopened = JdbcPaimonCompactionAdmissions.reopen(c,
                    observeRetainedOriginal(c, declaration, key, principal, original));
            if (!recorded.equals(reopened)) {
                throw new IllegalStateException("Paimon recovery differs from its exact original admission");
            }
            // This transaction verifies the real successor grants, the original complete SDK preparation,
            // all original Worker drains and the unchanged parent before a single pointer+terminal decision.
            return preparation.publishRecovered(c, proposal, grant);
        }), () -> preparation.confirmedPublication(recorded, proposal)));
    }

    private Optional<RecoveryCandidate> recoverCandidate(Connection c, SourceCatalogDeclaration declaration,
            SourceTableKey key, String principal, ConnectorMaintenanceRun original, PaimonCatalogFormat format)
            throws SQLException {
        try (var check = c.prepareStatement("""
                SELECT 1 FROM paimon_compaction_admissions a
                JOIN paimon_catalog_preparations p ON p.fingerprint=a.fingerprint
                JOIN paimon_catalog_membership_seals seal ON seal.fingerprint=a.fingerprint
                WHERE a.run_id=?
                """)) {
            check.setObject(1, original.runId());
            try (var rows = check.executeQuery()) {
                if (!rows.next()) return Optional.empty();
            }
        }
        var recorded = JdbcPaimonCompactionAdmissions.reopen(c,
                observeRetainedOriginal(c, declaration, key, principal, original));
        var preparation = new JdbcPaimonCompactionPreparation(this,
                new JdbcPaimonCompletedStages(this, recorded), format);
        var proposal = preparation.restore(c).orElseThrow(() ->
                new IllegalStateException("Original sealed Paimon preparation is unavailable"));
        return Optional.of(new RecoveryCandidate(preparation, proposal));
    }

    private record RecoveryCandidate(JdbcPaimonCompactionPreparation preparation, PaimonCatalogProposal proposal) {}

    @Override
    public Optional<PaimonRetainedPublication> published(Recorded recorded) {
        var owner = recorded.admission();
        return selection.read(owner.key().tenant(), (c, declaration) -> {
            if (!declaration.equals(owner.declaration())
                    || !JdbcPaimonCompactionAdmissions.reopen(c, owner).equals(recorded)) {
                throw new IllegalStateException("Paimon terminal recovery differs from its original admission");
            }
            try (var select = c.prepareStatement("""
                    SELECT reference_revision,snapshot_id FROM paimon_catalog_publications
                    WHERE fingerprint=? AND parent_revision=? AND parent_snapshot=?
                    """)) {
                select.setString(1, owner.fingerprint());
                select.setObject(2, owner.publication().revision());
                select.setLong(3, owner.publication().snapshot());
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    var result = JdbcPaimonAcceptedRequests.requirePublication(c, owner.publication().root(),
                            rows.getObject(1, UUID.class), rows.getLong(2));
                    return Optional.of(result);
                }
            }
        });
    }

    @Override
    public void completeNoRewrite(Recorded recorded, CompactionPlanPage empty) {
        JdbcPaimonNoRewrite.requireEmpty(recorded, empty);
        if (noRewriteCompleted(recorded, empty)) return;
        currentTransaction(recorded, c -> {
            JdbcPaimonNoRewrite.complete(c, recorded, empty);
            return null;
        });
    }

    @Override
    public boolean noRewriteCompleted(Recorded recorded, CompactionPlanPage empty) {
        JdbcPaimonNoRewrite.requireEmpty(recorded, empty);
        var owner = recorded.admission();
        return selection.read(owner.key().tenant(), (c, declaration) -> {
            if (!declaration.equals(owner.declaration())
                    || !JdbcPaimonCompactionAdmissions.reopen(c, owner).equals(recorded)) {
                throw new IllegalStateException("Paimon no-rewrite replay differs from its original admission");
            }
            return JdbcPaimonNoRewrite.completed(c, recorded, empty);
        });
    }

    /** Same live original maintenance owner; completed evidence no longer requires a live Worker lease. */
    <T> T currentTransaction(Recorded recorded, StageOperation<T> operation) {
        var owner = recorded.admission();
        return selection.read(owner.key().tenant(), (c, declaration) -> {
            var current = selection.select(c, owner.key(), OptionalLong.empty(), declaration).orElseThrow();
            JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, owner.key(),
                    owner.principal(), owner.run(), true);
            if (!current.publication().equals(owner.publication()) || !current.seed().equals(owner.seed())
                    || !current.declaration().equals(owner.declaration())
                    || !JdbcPaimonCompactionAdmissions.reopen(c, owner).equals(recorded)) {
                throw new IllegalStateException("Paimon compaction differs from its original live source");
            }
            return operation.run(c);
        });
    }

    <T> T stageTransaction(Recorded recorded, TaskRequest request, CompactionStageCodec.Work work,
            StageOperation<T> operation) {
        var owner = recorded.admission();
        return currentTransaction(recorded, c -> {
            var event = work.attempt().attemptId();
            try (var check = c.prepareStatement("SELECT require_live_paimon_compaction_stage(?,?)")) {
                check.setObject(1, event);
                check.setString(2, owner.fingerprint());
                check.execute();
            }
            try (var check = c.prepareStatement("""
                    SELECT canonical_request FROM compaction_group_worker_issuances
                    WHERE issuance_event_id=? AND run_id=? AND page_ordinal=? AND group_ordinal=?
                      AND extract(epoch FROM clock_timestamp())*1000<?
                    """)) {
                check.setObject(1, event);
                check.setObject(2, owner.run().runId());
                check.setLong(3, work.pageOrdinal());
                check.setLong(4, work.attempt().group().ordinal());
                check.setLong(5, request.getDeadlineEpochMs());
                try (var rows = check.executeQuery()) {
                    if (!rows.next() || !Arrays.equals(rows.getBytes(1), request.toByteArray())) {
                        throw new IllegalStateException(
                                "Paimon physical stage differs from its original issued request");
                    }
                }
            }
            return operation.run(c);
        });
    }

    private Admission original(Connection c, SourceCatalogDeclaration declaration, SourceTableKey key,
            String principal, ConnectorMaintenanceRun run) throws SQLException {
        Objects.requireNonNull(principal);
        Objects.requireNonNull(run);
        var head = lockOriginalHead(c, key);
        JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, principal, run, true);
        return retainedOriginal(c, declaration, key, principal, run, head);
    }

    /** Reconstructs the exact immutable historical source; callers still need their own live decision authority. */
    private Admission observeRetainedOriginal(Connection c, SourceCatalogDeclaration declaration, SourceTableKey key,
            String principal, ConnectorMaintenanceRun run) throws SQLException {
        Objects.requireNonNull(principal);
        Objects.requireNonNull(run);
        return retainedOriginal(c, declaration, key, principal, run, lockOriginalHead(c, key));
    }

    private JdbcPaimonInitialSchemas.Head lockOriginalHead(Connection c, SourceTableKey key) throws SQLException {
        var id = selection.activeTable(c, key).orElseThrow(() ->
                new IllegalStateException("No active retained Paimon table for maintenance"));
        return JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(), id, false);
    }

    private static Admission retainedOriginal(Connection c, SourceCatalogDeclaration declaration,
            SourceTableKey key, String principal, ConnectorMaintenanceRun run, JdbcPaimonInitialSchemas.Head head)
            throws SQLException {
        var source = JdbcPaimonAcceptedRequests.requireRevision(c, head.root(),
                PaimonCompactionAuthority.retainedRevision(run.versionBefore()));
        JdbcPaimonInitialSchemas.requireAcceptedSeed(c, source, head.seed());
        var original = JdbcPaimonAcceptedRequests.accepted(c, source);
        return new Admission(key, principal, run, original, head.seed(), declaration);
    }

    @Override
    public Admission inspect(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return selection.read(key.tenant(), (c, declaration) -> current(c, declaration, key, principal, run));
    }

    private Admission current(Connection c, SourceCatalogDeclaration declaration, SourceTableKey key,
            String principal, ConnectorMaintenanceRun run) throws SQLException {
        Objects.requireNonNull(principal);
        Objects.requireNonNull(run);
        var selected = selection.select(c, key, OptionalLong.empty(), declaration).orElseThrow(() ->
                new IllegalStateException("No current retained Paimon publication for maintenance"));
        JdbcCatalogMaintenanceFence.requireCurrent(c, deployment, key, principal, run, true);
        var original = JdbcPaimonAcceptedRequests.accepted(c, selected.publication());
        return new Admission(key, principal, run, original, selected.seed(), selected.declaration());
    }
}
