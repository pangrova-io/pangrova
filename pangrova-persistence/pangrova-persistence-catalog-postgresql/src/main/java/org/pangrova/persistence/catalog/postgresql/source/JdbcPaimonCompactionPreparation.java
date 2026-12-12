package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonHostCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.Optional;
import java.util.UUID;

/** Original coordinator metadata phase; Worker outputs are only adopted and independently version-verified. */
final class JdbcPaimonCompactionPreparation implements PaimonCompactionAuthority.Preparation {
    private final JdbcPaimonCompactionAuthority authority;
    private final PaimonCompactionAuthority.CompletedStages completed;
    private final PaimonCatalogFormat format;
    private final PaimonStagedObject.Plan plan;
    private final PaimonHostCompactionAuthority.PublicationRecoveryGrant recovery;

    JdbcPaimonCompactionPreparation(JdbcPaimonCompactionAuthority authority,
            PaimonCompactionAuthority.CompletedStages completed, PaimonCatalogFormat format) {
        this(authority, completed, format, null);
    }

    JdbcPaimonCompactionPreparation(JdbcPaimonCompactionAuthority authority,
            PaimonCompactionAuthority.CompletedStages completed, PaimonCatalogFormat format,
            PaimonHostCompactionAuthority.PublicationRecoveryGrant recovery) {
        this.authority = authority;
        this.completed = completed;
        this.recovery = recovery;
        this.format = format;
        var original = completed.recorded().admission();
        var source = original.publication();
        plan = new PaimonStagedObject.Plan(source.root(), source.revision(), source.snapshot(), original.fingerprint());
    }

    @Override public PaimonCompactionAuthority.CompletedStages completed() { return completed; }

    private <T> T transaction(JdbcPaimonCompactionAuthority.StageOperation<T> operation) {
        return recovery == null ? authority.currentTransaction(completed.recorded(), operation)
                : authority.recoveryPreparationTransaction(completed.recorded(), recovery, operation);
    }

    @Override public Optional<PaimonCatalogProposal> restore() {
        return transaction(c -> {
            var observed = restore(c);
            if (observed.isPresent()) {
                var proposal = observed.orElseThrow();
                verifyDurableRetention(c, proposal, JdbcPaimonCatalogMembers.sealedCount(c, proposal));
            }
            return observed;
        });
    }

    // Exact metadata observation only; caller owns the original or successor decision transaction.
    Optional<PaimonCatalogProposal> restore(Connection c) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT p.*,s.member_count FROM paimon_catalog_preparations p
                JOIN paimon_catalog_membership_seals s USING(fingerprint)
                WHERE p.fingerprint=?
                """)) {
            query.setString(1, plan.fingerprint());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var original = new PaimonCatalogProposal(rows.getObject("table_uuid", java.util.UUID.class),
                        rows.getString("branch"), plan.root().scope(),
                        rows.getObject("parent_revision", java.util.UUID.class), rows.getLong("parent_snapshot"),
                        plan.fingerprint(), hex(rows.getBytes("request_digest")), rows.getBytes("request_wire"),
                        hex(rows.getBytes("membership_digest")));
                requireProposal(original);
                return Optional.of(original);
            }
        }
    }

    @Override public void begin() {
        // The one-shot marker grants only this invocation permission to enter SDK preparation.
        // Its receipt is generated before the transaction so a lost commit acknowledgement
        // can be observed without executing a second INSERT or reusing another invocation.
        UUID receipt = UUID.randomUUID();
        JdbcPaimonCommitAcknowledgement.confirm(() -> transaction(c -> insertStart(c, receipt)),
                () -> transaction(c -> confirmStart(c, receipt)));
    }

    private UUID insertStart(Connection c, UUID receipt) throws SQLException {
        String sql = recovery == null ? """
                INSERT INTO paimon_compaction_preparation_starts(fingerprint,start_receipt_id) VALUES(?,?)
                ON CONFLICT(fingerprint) DO NOTHING
                """ : """
                INSERT INTO paimon_compaction_preparation_starts(fingerprint,start_receipt_id,
                    recovery_owner,recovery_incarnation,recovery_fence,recovery_holder,recovery_epoch)
                VALUES(?,?,?,?,?,?,?) ON CONFLICT(fingerprint) DO NOTHING
                """;
        try (var insert = c.prepareStatement(sql)) {
            insert.setString(1, plan.fingerprint());
            insert.setObject(2, receipt);
            if (recovery != null) {
                var execution = recovery.execution();
                insert.setString(3, execution.ownerId());
                insert.setString(4, execution.ownerIncarnation());
                insert.setLong(5, execution.fencingToken());
                insert.setString(6, recovery.maintenanceHolder());
                insert.setLong(7, recovery.maintenanceEpoch());
            }
            if (insert.executeUpdate() != 1) {
                throw new IllegalStateException("Original Paimon preparation already started");
            }
            return receipt;
        }
    }

    private Optional<UUID> confirmStart(Connection c, UUID receipt) throws SQLException {
        try (var select = c.prepareStatement("""
                SELECT start_receipt_id FROM paimon_compaction_preparation_starts
                WHERE fingerprint=? AND start_receipt_id=?
                """)) {
            select.setString(1, plan.fingerprint());
            select.setObject(2, receipt);
            try (var rows = select.executeQuery()) {
                return rows.next() ? Optional.of(rows.getObject(1, UUID.class)) : Optional.empty();
            }
        }
    }

    @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan requested, String uri, long bytes, String sha) {
        if (!plan.equals(requested)) throw new IllegalArgumentException("Paimon preparation has another original plan");
        return transaction(c -> JdbcPaimonStagedObjects.reservePreparation(c, plan, uri, bytes, sha));
    }

    @Override public void start(PaimonStagedObject slot) {
        transaction(c -> {
            requireSlot(c, slot, true);
            JdbcPaimonStagedObjects.start(c, slot);
            return null;
        });
    }

    @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision version) {
        JdbcPaimonCommitAcknowledgement.confirm(() -> transaction(c -> {
            requireSlot(c, slot, true);
            JdbcPaimonStagedObjects.acknowledge(c, slot, version);
            return version;
        }), () -> Optional.of(observed(slot)).filter(version::equals));
    }

    @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
        return transaction(c -> {
            requireSlot(c, slot, false);
            return JdbcPaimonStagedObjects.observed(c, slot);
        });
    }

    @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision version,
            String digest) {
        return transaction(c -> {
            requireSlot(c, slot, false);
            return JdbcPaimonStagedObjects.verify(c, slot, version, digest);
        });
    }

    private void requireSlot(Connection c, PaimonStagedObject slot, boolean write) throws SQLException {
        if (!plan.equals(slot.plan())) {
            throw new IllegalArgumentException("Paimon reservation has another preparation owner");
        }
        try (var select = c.prepareStatement("""
                SELECT s.compaction_preparation,s.state,
                    EXISTS(SELECT 1 FROM compaction_group_worker_issuances i
                        JOIN paimon_compaction_stage_executions sealed ON sealed.issuance_event=i.issuance_event_id
                        WHERE i.issuance_event_id=s.compaction_issuance_event AND i.drained_at IS NOT NULL
                        AND sealed.sealed_at IS NOT NULL AND sealed.fingerprint=s.fingerprint) AS worker
                FROM paimon_reserved_append_objects s WHERE s.reservation=? AND s.fingerprint=? FOR UPDATE
                """)) {
            select.setObject(1, slot.reservation());
            select.setString(2, plan.fingerprint());
            try (var rows = select.executeQuery()) {
                if (!rows.next() || (!rows.getBoolean("compaction_preparation")
                        && (write || !rows.getBoolean("worker") || !"VERIFIED".equals(rows.getString("state"))))) {
                    throw new IllegalStateException("Paimon reservation is not owned by this preparation phase");
                }
            }
        }
    }

    @Override public void retain(PaimonCatalogProposal proposal, List<CatalogObjectMembership.Receipt> members) {
        requireProposal(proposal);
        JdbcPaimonCommitAcknowledgement.confirm(() -> transaction(c -> {
            try (var lock = c.prepareStatement("""
                    SELECT 1 FROM paimon_compaction_preparation_starts WHERE fingerprint=? FOR UPDATE
                    """)) {
                lock.setString(1, plan.fingerprint());
                try (var rows = lock.executeQuery()) {
                    if (!rows.next()) throw new IllegalStateException("Original Paimon preparation was not started");
                }
            }
            var confirmed = confirmRetention(c, proposal, members);
            if (confirmed.isPresent()) return confirmed.orElseThrow();
            try (var insert = c.prepareStatement("""
                    INSERT INTO paimon_catalog_preparations(fingerprint,table_uuid,branch,parent_revision,
                        parent_snapshot,request_digest,request_wire,membership_digest) VALUES(?,?,?,?,?,?,?,?)
                    """)) {
                insert.setString(1, proposal.fingerprint());
                insert.setObject(2, proposal.tableUuid());
                insert.setString(3, proposal.branch());
                insert.setObject(4, proposal.parentRevision());
                insert.setLong(5, proposal.parentSnapshot());
                insert.setBytes(6, HexFormat.of().parseHex(proposal.requestDigest()));
                insert.setBytes(7, proposal.requestWire());
                insert.setBytes(8, HexFormat.of().parseHex(proposal.membershipDigest()));
                insert.executeUpdate();
            }
            JdbcPaimonCatalogMembers.retain(c, proposal, members.iterator());
            JdbcPaimonStagedObjects.requireProvenance(c, proposal);
            JdbcPaimonInitialSchemas.verifyIfEnrolled(c, proposal);
            requireAllOutputs(c);
            return Boolean.TRUE;
        }), () -> transaction(c -> confirmRetention(c, proposal, members)));
    }

    private Optional<Boolean> confirmRetention(Connection c, PaimonCatalogProposal proposal,
            List<CatalogObjectMembership.Receipt> members) throws SQLException {
        var observed = restore(c);
        if (observed.isEmpty()) return Optional.empty();
        if (!observed.orElseThrow().equals(proposal)) throw mismatch();
        JdbcPaimonCatalogMembers.verify(proposal, members.iterator());
        verifyDurableRetention(c, proposal, members.size());
        return Optional.of(Boolean.TRUE);
    }

    private void verifyDurableRetention(Connection c, PaimonCatalogProposal proposal, long count) throws SQLException {
        JdbcPaimonCatalogMembers.verifyStored(c, proposal, count);
        JdbcPaimonCompletedStages.requireCompleted(c, completed.recorded());
        JdbcPaimonStagedObjects.requireProvenance(c, proposal);
        JdbcPaimonInitialSchemas.verifyIfEnrolled(c, proposal);
        requireAllOutputs(c);
    }

    private void requireAllOutputs(Connection c) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM paimon_reserved_append_objects s WHERE s.fingerprint=?
                    AND (s.state<>'VERIFIED' OR (s.compaction_issuance_event IS NOT NULL AND NOT EXISTS(
                        SELECT 1 FROM paimon_catalog_members m WHERE m.fingerprint=s.fingerprint
                          AND m.uri=s.uri AND m.object_version=s.object_version
                          AND m.bytes=s.bytes AND m.sha256=s.sha256))))
                """)) {
            query.setString(1, plan.fingerprint());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getBoolean(1)) throw mismatch();
            }
        }
    }

    @Override public PaimonRetainedPublication publish(PaimonCatalogProposal proposal) {
        requireProposal(proposal);
        var original = completed.recorded();
        var already = confirmedPublication(original, proposal);
        if (already.isPresent()) return already.orElseThrow();
        return JdbcPaimonCommitAcknowledgement.confirm(
                () -> transaction(c -> recovery == null ? publishRetained(c, proposal, Map.of())
                        : publishRecovered(c, proposal, recovery)),
                () -> confirmedPublication(original, proposal));
    }

    /** Recovered publication never calls begin, reserve or any SDK physical staging operation. */
    PaimonRetainedPublication publishRecovered(Connection c, PaimonCatalogProposal proposal,
            PaimonHostCompactionAuthority.PublicationRecoveryGrant grant) throws SQLException {
        var original = completed.recorded();
        var source = original.admission().publication();
        JdbcPaimonCompactionRecoveryFence.require(c, original, grant, source.revision(), source.snapshot());
        requireProposal(proposal);
        if (restore(c).filter(proposal::equals).isEmpty()) throw mismatch();
        verifyDurableRetention(c, proposal, JdbcPaimonCatalogMembers.sealedCount(c, proposal));
        return publishRetained(c, proposal, JdbcPaimonCompactionRecoveryFence.details(original, grant));
    }

    private PaimonRetainedPublication publishRetained(Connection c, PaimonCatalogProposal proposal,
            Map<String, String> recoveryDetails) throws SQLException {
        var original = completed.recorded();
        if (restore(c).filter(proposal::equals).isEmpty()) throw mismatch();
        JdbcPaimonCompletedStages.requireCompleted(c, original);
        requireAllOutputs(c);
        JdbcPaimonStagedObjects.requireProvenance(c, proposal);
        var metrics = JdbcPaimonCompletedStages.publicationMetrics(c, original);
        long count = JdbcPaimonCatalogMembers.sealedCount(c, proposal);
        long snapshot = Math.addExact(plan.parentSnapshot(), 1);
        var next = JdbcPaimonCatalogPublications.insertSuccessorReturningRevision(c, proposal, snapshot);
        var accepted = new PaimonRetainedPublication(plan.root(), next, snapshot, proposal.fingerprint(),
                proposal.requestDigest(), proposal.membershipDigest(), count);
        try (var update = c.prepareStatement("""
                UPDATE table_control_maintenance_run
                SET state='SUCCEEDED',version_after=?,finished_at=clock_timestamp(),
                    details=details||CAST(? AS jsonb)
                WHERE run_id=? AND state='RUNNING' AND version_before=?
                """)) {
            update.setString(1, PaimonCompactionAuthority.version(accepted).token());
            var details = new LinkedHashMap<>(metrics.details());
            details.putAll(recoveryDetails);
            update.setString(2, org.pangrova.common.json.CanonicalJsonMapper
                    .writeValueAsStringUnchecked(details));
            update.setObject(3, original.admission().run().runId());
            update.setString(4, original.admission().run().versionBefore());
            if (update.executeUpdate() != 1) throw mismatch();
        }
        // V254 deferred constraint confirms pointer and exact terminal decision together at commit.
        return accepted;
    }

    Optional<PaimonRetainedPublication> confirmedPublication(PaimonCompactionAuthority.Recorded original,
            PaimonCatalogProposal proposal) {
        return authority.published(original).map(accepted -> {
            if (!accepted.root().equals(plan.root())
                    || accepted.snapshot() != Math.addExact(plan.parentSnapshot(), 1)
                    || !accepted.fingerprint().equals(plan.fingerprint())
                    || !accepted.requestSha256().equals(proposal.requestDigest())
                    || !accepted.membershipSha256().equals(proposal.membershipDigest())) throw mismatch();
            return accepted;
        });
    }

    private void requireProposal(PaimonCatalogProposal proposal) {
        format.verifyCompactionProposal(completed.recorded(), proposal);
        if (!plan.fingerprint().equals(proposal.fingerprint())
                || !plan.parentRevision().equals(proposal.parentRevision())
                || plan.parentSnapshot() != proposal.parentSnapshot() || !plan.root().scope().equals(proposal.scope())
                || !plan.root().tableUuid().equals(proposal.tableUuid())
                || !plan.root().branch().equals(proposal.branch())) {
            throw mismatch();
        }
    }

    private static String hex(byte[] value) { return HexFormat.of().formatHex(value); }

    private static IllegalStateException mismatch() {
        return new IllegalStateException("Paimon compact proposal differs from the original exact SDK preparation");
    }
}
