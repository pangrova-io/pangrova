package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonHostCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.catalog.PaimonCompactionStageRequest;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Original Paimon maintenance admission on the same locked catalog head and lease authorities. */
@Internal
public final class JdbcPaimonCompactionAuthority implements PaimonHostCompactionAuthority {
    private final SourceCatalogDeployment deployment;
    private final JdbcPaimonCatalogSelection selection;

    /** Reuses the serving catalog's deployment and authoritative source selection. */
    private final PaimonCompactionAuthority.DynamicHashQualification dynamicHash;
    private final PaimonCompactionAuthority.LookupMorQualification lookupMor;

    public JdbcPaimonCompactionAuthority(DataSource db, SourceCatalogDeployment deployment) {
        this(db, deployment, PaimonCompactionAuthority.DynamicHashQualification.NONE);
    }

    public JdbcPaimonCompactionAuthority(DataSource db, SourceCatalogDeployment deployment,
            PaimonCompactionAuthority.DynamicHashQualification dynamicHash) {
        this(db, deployment, dynamicHash, PaimonCompactionAuthority.LookupMorQualification.NONE);
    }

    /** Recovery resolves the exact deployment and its separately qualified cohorts. */
    public JdbcPaimonCompactionAuthority(DataSource db, SourceCatalogDeployment deployment,
            PaimonCompactionAuthority.DynamicHashQualification dynamicHash,
            PaimonCompactionAuthority.LookupMorQualification lookupMor) {
        this.lookupMor = Objects.requireNonNull(lookupMor);
        this.dynamicHash = Objects.requireNonNull(dynamicHash);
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
        return withOriginalMembership(recorded,
                (c, publication) -> JdbcPaimonAcceptedRequests.members(c, publication, start, limit));
    }

    @Override
    public Optional<CatalogObjectMembership.Receipt> originalMember(Recorded recorded, String uri) {
        Objects.requireNonNull(uri);
        return withOriginalMembership(recorded,
                (c, publication) -> JdbcPaimonAcceptedRequests.memberByUri(c, publication, uri));
    }

    @FunctionalInterface
    private interface RetainedOperation<T> {
        T run(Connection c, PaimonRetainedPublication publication) throws SQLException;
    }

    private <T> T withOriginalMembership(Recorded recorded, RetainedOperation<T> operation) {
        var admission = Objects.requireNonNull(recorded).admission();
        var expected = admission.publication();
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
            return operation.run(c, source);
        });
    }

    /**
     * Borrow the original issued Worker request from the authenticated Worker resource
     * assembly. This authority does not supply a Worker identity, dispatch or drain receipt.
     */
    @Override
    public StageReservations openStage(Recorded recorded, PaimonCompactionStageRequest request) {
        request.requireOriginal(recorded, deployment);
        var stage = new JdbcPaimonCompactionStageReservations(this, recorded, request);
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
    public Optional<PaimonRetainedPublication> recoverUnstartedPublication(SourceTableKey key, String principal,
            ConnectorMaintenanceRun original, PublicationRecoveryGrant grant, CompactionPlan.Budget budget,
            PaimonCatalogFormat format, Supplier<Map<String, String>> resolvedCatalog, Runnable checkpoint) {
        return recoverUnstartedPublication(key, principal, original, grant, budget, format, resolvedCatalog,
                PaimonCompactionAuthority.MowQualification.NONE, checkpoint);
    }

    /** Existing settled recovery owner additionally requires its independent original MOW format role. */
    public Optional<PaimonRetainedPublication> recoverUnstartedPublication(SourceTableKey key, String principal,
            ConnectorMaintenanceRun original, PublicationRecoveryGrant grant, CompactionPlan.Budget budget,
            PaimonCatalogFormat format, Supplier<Map<String, String>> resolvedCatalog,
            PaimonCompactionAuthority.MowQualification mow, Runnable checkpoint) {
        requireRecoveryGrant(original, grant);
        Objects.requireNonNull(format);
        Objects.requireNonNull(resolvedCatalog);
        Objects.requireNonNull(checkpoint);
        var selected = selection.read(key.tenant(), (c, declaration) ->
                recoveryPlan(c, declaration, key, principal, original, grant, budget));
        if (selected.isEmpty()) return Optional.empty();
        var candidate = selected.orElseThrow();
        var recorded = candidate.recorded();
        var declaration = recorded.admission().declaration();
        boolean qualifiedDynamic = dynamicHash.qualifies(declaration, recorded.admission().publication());
        // Dynamic qualification is bound to an exact root; a catalog-wide MOW grant
        // may cover other tables and does not select the dynamic original's recovery route.
        boolean recordedLookup = candidate.lookupMor();
        if (recordedLookup && !lookupMor.qualifies(declaration, recorded.admission().publication())) {
            return Optional.empty();
        }
        if (qualifiedDynamic && recordedLookup) {
            throw new IllegalStateException("One retained Paimon source cannot use two independent compaction roles");
        }
        boolean qualifiedMow = !qualifiedDynamic && !recordedLookup && mow.qualifies(declaration, key.tenant());
        var admittedFormat = recordedLookup ? format.withLookupMorCompaction()
                : qualifiedDynamic ? format.withDynamicHashCompaction() : format;
        var preparation = new JdbcPaimonCompactionPreparation(this,
                new JdbcPaimonCompletedStages(this, recorded, grant), admittedFormat, grant);
        var source = recoverySource(recorded, grant);
        try {
            checkpoint.run();
            source.requireActive();
            var result = admittedFormat.prepareRecoveredCompaction(candidate.plan(), source, preparation,
                    Map.copyOf(resolvedCatalog.get()), qualifiedMow, checkpoint);
            if (published(recorded).filter(result::equals).isEmpty()) {
                throw new IllegalStateException("Recovered Paimon SDK result has no exact accepted publication");
            }
            return Optional.of(result);
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Original Paimon metadata recovery did not return a complete decision",
                    failure);
        }
    }

    private Optional<RecoveryPlan> recoveryPlan(Connection c, SourceCatalogDeclaration declaration,
            SourceTableKey key, String principal, ConnectorMaintenanceRun original, PublicationRecoveryGrant grant,
            CompactionPlan.Budget budget) throws SQLException {
        try (var check = c.prepareStatement("""
                SELECT NOT EXISTS(SELECT 1 FROM paimon_compaction_preparation_starts s
                        WHERE s.fingerprint=a.fingerprint)
                    AND NOT EXISTS(SELECT 1 FROM paimon_reserved_append_objects o
                        WHERE o.fingerprint=a.fingerprint AND o.compaction_preparation)
                    AND NOT EXISTS(SELECT 1 FROM paimon_catalog_preparations p WHERE p.fingerprint=a.fingerprint)
                    AND NOT EXISTS(SELECT 1 FROM paimon_catalog_membership_seals s WHERE s.fingerprint=a.fingerprint)
                    AND NOT EXISTS(SELECT 1 FROM paimon_catalog_publications p WHERE p.fingerprint=a.fingerprint)
                    AND paimon_compaction_physical_completion(a)
                FROM paimon_compaction_admissions a WHERE a.run_id=?
                """)) {
            check.setObject(1, original.runId());
            try (var rows = check.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1)) return Optional.empty();
            }
        }
        var recorded = JdbcPaimonCompactionAdmissions.reopen(c,
                observeRetainedOriginal(c, declaration, key, principal, original));
        JdbcPaimonCompactionRecoveryFence.requirePreparation(c, recorded, grant);
        JdbcPaimonCompletedStages.requireCompleted(c, recorded);
        try (var select = c.prepareStatement("""
                SELECT page_content::text FROM compaction_pages WHERE run_id=? AND page_ordinal=0
                    AND settled_at IS NOT NULL
                """)) {
            select.setObject(1, original.runId());
            try (var rows = select.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Missing original settled Paimon plan");
                var page = CompactionPlanPageCodec.fromJson(rows.getString(1));
                var plan = page.cursor().plan();
                if (!plan.run().equals(original) || !plan.budget().equals(budget) || page.groups().isEmpty()
                        || !page.cursor().equals(CompactionPlanPage.Cursor.start(plan))) {
                    throw new IllegalStateException("Paimon recovery plan differs from its original admitted work");
                }
                var accepted = recorded.admission().publication();
                return Optional.of(new RecoveryPlan(recorded, plan,
                        recordedLookupMor(page, accepted.snapshot(), accepted.revision())));
            }
        }
    }

    /** Identifies the selected cohort from original bounded, settled physical work, not current deployment defaults. */
    static boolean recordedLookupMor(CompactionPlanPage page, long originalSnapshot, UUID originalRevision) {
        int lookupGroups = 0;
        for (var group : page.groups()) {
            var reference = PaimonLookupMorCompactionReference.fromOriginalGroup(group);
            if (reference.isEmpty()) continue;
            var lookup = reference.orElseThrow();
            if (lookup.snapshot() != originalSnapshot || !lookup.publicationRevision().equals(originalRevision)) {
                throw new IllegalStateException("LOOKUP MOR group differs from the retained source snapshot");
            }
            lookupGroups++;
        }
        if (lookupGroups != 0 && lookupGroups != page.groups().size()) {
            throw new IllegalStateException("Original Paimon page combines independent compaction contracts");
        }
        return lookupGroups != 0;
    }

    private record RecoveryPlan(Recorded recorded, CompactionPlan plan, boolean lookupMor) {}

    private OriginalSource recoverySource(Recorded recorded, PublicationRecoveryGrant grant) {
        return new OriginalSource() {
            @Override public Recorded recorded() { return recorded; }

            @Override public void requireActive() {
                recoveryPreparationTransaction(recorded, grant, c -> null);
            }

            @Override public List<CatalogObjectMembership.Receipt> originalMembers(long start, int limit) {
                var publication = recorded.admission().publication();
                if (start < 0 || start > publication.memberCount() || limit < 1
                        || limit > MAX_ORIGINAL_MEMBERS_PER_PAGE) {
                    throw new IllegalArgumentException("Invalid original Paimon recovery membership page");
                }
                return recoveryPreparationTransaction(recorded, grant,
                        c -> JdbcPaimonAcceptedRequests.members(c, publication, start, limit));
            }

            @Override public Optional<CatalogObjectMembership.Receipt> originalMember(String uri) {
                Objects.requireNonNull(uri);
                return recoveryPreparationTransaction(recorded, grant,
                        c -> JdbcPaimonAcceptedRequests.memberByUri(c, recorded.admission().publication(), uri));
            }
        };
    }

    /** Only the privately assembled original preparation owns this separate metadata transaction. */
    <T> T recoveryPreparationTransaction(Recorded recorded, PublicationRecoveryGrant grant,
            StageOperation<T> operation) {
        var owner = recorded.admission();
        return selection.read(owner.key().tenant(), (c, declaration) -> {
            var reopened = JdbcPaimonCompactionAdmissions.reopen(c, observeRetainedOriginal(c, declaration,
                    owner.key(), owner.principal(), owner.run()));
            if (!reopened.equals(recorded)) {
                throw new IllegalStateException("Paimon metadata recovery differs from its exact original admission");
            }
            JdbcPaimonCompactionRecoveryFence.requirePreparation(c, recorded, grant);
            return operation.run(c);
        });
    }

    private static void requireRecoveryGrant(ConnectorMaintenanceRun original, PublicationRecoveryGrant grant) {
        Objects.requireNonNull(grant);
        if (!grant.execution().executionId().equals(original.runId().toString())
                || grant.maintenanceEpoch() <= original.epoch()
                || grant.maintenanceHolder().equals(original.holder())) {
            throw new IllegalArgumentException("Paimon recovery requires the original run and a newer lease");
        }
    }

    @Override
    public Optional<PaimonRetainedPublication> recoverPreparedPublication(SourceTableKey key, String principal,
            ConnectorMaintenanceRun original, PublicationRecoveryGrant grant, PaimonCatalogFormat format) {
        requireRecoveryGrant(original, grant);
        Objects.requireNonNull(format);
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
        return Optional.of(JdbcPaimonCommitAcknowledgement.confirm(
                () -> selection.read(key.tenant(), (c, declaration) -> {
                    var reopened = JdbcPaimonCompactionAdmissions.reopen(c,
                            observeRetainedOriginal(c, declaration, key, principal, original));
                    if (!recorded.equals(reopened)) {
                        throw new IllegalStateException("Paimon recovery differs from its exact original admission");
                    }
                    // Verify the real successor grants, original preparation, complete drains and unchanged parent
                    // before the single pointer+terminal decision.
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
        var updated = new AtomicBoolean();
        JdbcPaimonCommitAcknowledgement.confirm(() -> currentTransaction(recorded, c -> {
            JdbcPaimonNoRewrite.complete(c, recorded, empty);
            updated.set(true);
            return Boolean.TRUE;
        }), () -> updated.get() && noRewriteCompleted(recorded, empty)
                ? Optional.of(Boolean.TRUE) : Optional.empty());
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

    <T> T stageTransaction(Recorded recorded, PaimonCompactionStageRequest request,
            StageOperation<T> operation) {
        var owner = recorded.admission();
        return currentTransaction(recorded, c -> {
            var event = request.attempt().attemptId();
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
                check.setLong(3, request.pageOrdinal());
                check.setLong(4, request.attempt().group().ordinal());
                check.setLong(5, request.deadlineEpochMs());
                try (var rows = check.executeQuery()) {
                    if (!rows.next() || !request.matchesCanonicalBytes(rows.getBytes(1))) {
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
