package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceReleaseClaim;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.require;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.canonicalInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** One durable release protocol for every enrolled source, serialized against all publication and read admission. */
final class JdbcDatasetSourceRetirement {
    private static final String MEMBERS = "dataset_source_retention_members";

    private JdbcDatasetSourceRetirement() {}

    private record Receipt(SourceReleaseClaim claim, TrainingDatasetPinState state) {}

    static List<SourceReleaseClaim> claim(Connection connection, Key key, Instant now) throws SQLException {
        Version version = require(connection, key, true);
        if (version.state() != TrainingDatasetState.RETIRING || version.definition().retentionUntil().isAfter(now)
                || version.pinState() == TrainingDatasetPinState.ABSENT
                    || version.pinState() == TrainingDatasetPinState.RELEASED) {
            return List.of();
        }
        var members = JdbcDatasetSourceHolds.find(connection, key);
        var receipts = receipts(connection, key, members);
        JdbcTrainingReadLeases.reconcileSnapshotVersion(connection, key, now);
        JdbcTrainingReadLeases.reconcileQualificationVersion(connection, key, now);
        if (!drained(connection, key)) {
            return List.of();
        }
        // This exact manifest must be closed before any connector release, even on recovery.
        JdbcTrainingArtifactRetirement.retireExactExportManifest(connection, version);
        var claims = new ArrayList<SourceReleaseClaim>();
        for (var member : members) {
            var receipt = receipts.get(member.hold().source().id());
            switch (member.state()) {
                case PINNED, INTENDED -> claims.add(openClaim(connection, key, member, canonicalInstant(now)));
                case RELEASING -> claims.add(requireReceipt(receipt, member).claim());
                case RELEASED -> requireReceipt(receipt, member);
                case ABSENT -> throw new IllegalStateException("Dataset release lacks a source acquisition intent");
                default -> throw new IllegalStateException("Unknown Dataset source pin state");
            }
        }
        if (claims.isEmpty()) {
            throw new IllegalStateException("Dataset releasing aggregate has no pending source member");
        }
        if (version.pinState() != TrainingDatasetPinState.RELEASING) {
            try (var statement = connection.prepareStatement(
                    "UPDATE training_dataset_lifecycle SET pin_state='RELEASING',updated_at=?" + WHERE_KEY)) {
                setInstant(statement, 1, now);
                bindKey(statement, key, 2);
                one(statement, "record complete Dataset source release claims");
            }
        }
        return List.copyOf(claims);
    }

    private static boolean drained(Connection connection, Key key) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT 1 FROM training_dataset_lifecycle d
                """ + WHERE_KEY + """
                 AND NOT EXISTS (SELECT 1 FROM training_dataset_read_leases r
                     WHERE r.tenant_id=d.tenant_id AND r.catalog_name=d.catalog_name
                     AND r.schema_name=d.schema_name AND r.dataset_name=d.dataset_name
                     AND r.version=d.version AND r.state<>'DRAINED')
                 AND (job_id IS NULL OR EXISTS (SELECT 1 FROM artifact_build_jobs j
                    JOIN artifact_execution_routes route ON route.tenant_id=j.tenant_id AND route.job_id=j.job_id
                    WHERE j.tenant_id=d.tenant_id AND j.job_id=d.job_id
                    AND j.state IN ('PUBLISHED','FAILED','CANCELLED')
                    AND NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=route.execution_id)))
                """)) {
            bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static SourceReleaseClaim openClaim(Connection connection, Key key, SourceHoldStatus member, Instant now)
            throws SQLException {
        var action = member.state() == TrainingDatasetPinState.PINNED ? TrainingDatasetReleaseAction.UNPIN_CONFIRMED
                : TrainingDatasetReleaseAction.REVOKE_UNCERTAIN;
        var claim = new SourceReleaseClaim(key, member.hold(), UUID.randomUUID(), action, now);
        try (var statement = connection.prepareStatement("UPDATE " + MEMBERS + " SET pin_state='RELEASING',"
                + "release_action=?,release_claim_id=?,release_claimed_at=?" + WHERE_KEY
                + " AND source_id=? AND pin_owner=? AND pin_state=? AND release_claim_id IS NULL")) {
            statement.setString(1, action.name());
            statement.setObject(2, claim.claimId());
            setInstant(statement, 3, now);
            int i = bindKey(statement, key, 4);
            statement.setString(i++, member.hold().source().id());
            statement.setString(i++, member.hold().owner());
            statement.setString(i, member.state().name());
            one(statement, "reserve Dataset member release claim");
        }
        return claim;
    }

    private static Map<String, Receipt> receipts(Connection connection, Key key, List<SourceHoldStatus> members)
            throws SQLException {
        var bySource = new HashMap<String, SourceHoldStatus>();
        members.forEach(member -> bySource.put(member.hold().source().id(), member));
        var receipts = new HashMap<String, Receipt>();
        try (var query = connection.prepareStatement("SELECT source_id,pin_owner,pin_state,"
                + "release_action,release_claim_id,release_claimed_at,release_ack_at FROM " + MEMBERS + WHERE_KEY
                + " ORDER BY ordinal")) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var member = bySource.get(rows.getString("source_id"));
                    var state = TrainingDatasetPinState.valueOf(rows.getString("pin_state"));
                    if (member == null || state != member.state()
                            || !member.hold().owner().equals(rows.getString("pin_owner"))) {
                        throw new IllegalStateException("Dataset source member changed during release");
                    }
                    if (state != TrainingDatasetPinState.RELEASING && state != TrainingDatasetPinState.RELEASED) {
                        continue;
                    }
                    var action = rows.getString("release_action");
                    var id = rows.getObject("release_claim_id", UUID.class);
                    var claimed = getInstant(rows, "release_claimed_at");
                    if (action == null || id == null || claimed == null
                            || (state == TrainingDatasetPinState.RELEASED) != (getInstant(rows, "release_ack_at")
                                != null)) {
                        throw new IllegalStateException("Dataset release lacks its durable exact member claim");
                    }
                    var claim = new SourceReleaseClaim(key, member.hold(), id,
                        TrainingDatasetReleaseAction.valueOf(action), claimed);
                    receipts.put(member.hold().source().id(), new Receipt(claim, state));
                }
            }
        }
        return Map.copyOf(receipts);
    }

    private static Receipt requireReceipt(Receipt receipt, SourceHoldStatus member) {
        if (receipt == null || receipt.state() != member.state() || !receipt.claim().hold().equals(member.hold())) {
            throw new IllegalStateException("Dataset release differs from its exact enrolled source");
        }
        return receipt;
    }

    static Version acknowledge(Connection connection, SourceReleaseClaim claim, Instant now) throws SQLException {
        Key key = claim.key();
        Version version = require(connection, key, true);
        var members = JdbcDatasetSourceHolds.find(connection, key);
        var receipt = receipts(connection, key, members).get(claim.hold().source().id());
        if (receipt == null || !receipt.claim().equals(claim)) {
            throw new IllegalStateException("Dataset release differs from its exact durable claim");
        }
        if (receipt.state() == TrainingDatasetPinState.RELEASED) {
            return version;
        }
        if (version.state() != TrainingDatasetState.RETIRING || version.pinState() != TrainingDatasetPinState.RELEASING
                || canonicalInstant(now).isBefore(claim.claimedAt())) {
            throw new IllegalStateException("Dataset member has no current release claim");
        }
        recordAcknowledgement(connection, claim, now);
        if (allAcknowledged(connection, key)) {
            try (var statement = connection.prepareStatement("UPDATE training_dataset_lifecycle SET "
                    + "pin_state='RELEASED',state=CASE WHEN job_id IS NULL THEN 'RETIRED' "
                    + "ELSE 'RETIRING' END,updated_at=?" + WHERE_KEY)) {
                setInstant(statement, 1, now);
                bindKey(statement, key, 2);
                one(statement, "record every completed Dataset source release");
            }
        }
        return require(connection, key, false);
    }

    private static void recordAcknowledgement(Connection connection, SourceReleaseClaim claim, Instant now)
            throws SQLException {
        try (var statement = connection.prepareStatement("UPDATE " + MEMBERS
                + " SET pin_state='RELEASED',release_ack_at=?" + WHERE_KEY
                + " AND source_id=? AND pin_owner=? AND release_claim_id=? AND release_action=?"
                + " AND pin_state='RELEASING' AND release_ack_at IS NULL")) {
            setInstant(statement, 1, now);
            int i = bindKey(statement, claim.key(), 2);
            statement.setString(i++, claim.hold().source().id());
            statement.setString(i++, claim.hold().owner());
            statement.setObject(i++, claim.claimId());
            statement.setString(i, claim.action().name());
            one(statement, "acknowledge exact completed Dataset source claim");
        }
    }

    static boolean allAcknowledged(Connection connection, Key key) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT count(*)>0 AND count(*)=count(*) FILTER "
                + "(WHERE pin_state='RELEASED' AND release_claim_id IS NOT NULL AND release_ack_at IS NOT NULL)"
                + " FROM " + MEMBERS + WHERE_KEY)) {
            bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                return rows.next() && rows.getBoolean(1);
            }
        }
    }

    static Version begin(Connection connection, Key key, Instant now) throws SQLException {
        Version version = require(connection, key, true);
        if (version.state() == TrainingDatasetState.RETIRING || version.state() == TrainingDatasetState.RETIRED) {
            return version;
        }
        try (var statement = connection.prepareStatement(
                "UPDATE training_dataset_lifecycle SET state=CASE WHEN pin_state='ABSENT' "
                        + "THEN 'RETIRED' ELSE 'RETIRING' END,updated_at=?" + WHERE_KEY)) {
            setInstant(statement, 1, now);
            bindKey(statement, key, 2);
            one(statement, "retire Training Dataset");
        }
        return require(connection, key, false);
    }
}
