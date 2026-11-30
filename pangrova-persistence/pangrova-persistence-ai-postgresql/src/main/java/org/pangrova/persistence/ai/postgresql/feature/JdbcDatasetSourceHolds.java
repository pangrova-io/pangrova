package org.pangrova.persistence.ai.postgresql.feature;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.PinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.require;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.requireIntent;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.requireUnexpired;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Child receipts are locked in canonical ordinal order behind the dataset row; connector effects are replayable. */
final class JdbcDatasetSourceHolds {
    private static final String TABLE = "dataset_source_retention_members";

    private JdbcDatasetSourceHolds() {}

    static void insert(Connection connection, Key key, List<DatasetSourceHold> members) throws SQLException {
        if (members.isEmpty()) return;
        try (var query = connection.prepareStatement("INSERT INTO " + TABLE + " (tenant_id,catalog_name,schema_name,"
                + "dataset_name,version,ordinal,source_id,source_snapshot,source_format,source_uuid,source_location,"
                + "source_schema_fingerprint,source_catalog_sha256,source_identity,pin_owner,pin_state) "
                + "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'ABSENT')")) {
            for (int ordinal = 0; ordinal < members.size(); ordinal++) {
                int index = bindKey(query, key, 1);
                var hold = members.get(ordinal);
                var source = hold.source();
                query.setInt(index++, ordinal);
                query.setString(index++, source.id());
                query.setString(index++, source.snapshot());
                query.setString(index++, source.format());
                query.setString(index++, source.uuid());
                query.setString(index++, source.location());
                query.setString(index++, source.schemaFingerprint());
                query.setString(index++, hold.catalogSha256());
                query.setString(index++, hold.readIdentity());
                query.setString(index, hold.owner());
                one(query, "insert dataset source member");
            }
        }
    }

    static List<SourceHoldStatus> find(Connection connection, Key key) throws SQLException {
        try (var query = connection.prepareStatement("SELECT * FROM " + TABLE + WHERE_KEY + " ORDER BY ordinal")) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                List<SourceHoldStatus> members = new ArrayList<>();
                while (rows.next()) {
                    if (rows.getInt("ordinal") != members.size() || members.size() >= DatasetSourceHold.MAX_SOURCES) {
                        throw new IllegalStateException("Non-canonical dataset member ordinals");
                    }
                    var source = new Source(rows.getString("source_id"), rows.getString("source_snapshot"),
                            rows.getString("source_format"), rows.getString("source_uuid"),
                            rows.getString("source_location"), rows.getString("source_schema_fingerprint"));
                    var hold = new DatasetSourceHold(source, rows.getString("source_catalog_sha256"),
                            rows.getString("source_identity"), rows.getString("pin_owner"));
                    members.add(new SourceHoldStatus(hold, PinState.valueOf(rows.getString("pin_state"))));
                }
                return List.copyOf(members);
            }
        }
    }

    static void reserve(Connection connection, Version version, Intent intent) throws SQLException {
        var key = version.definition().key();
        var members = find(connection, key);
        if (members.isEmpty()) return;
        DatasetSourceHold.requireAuthority(members.stream().map(SourceHoldStatus::hold).toList(),
                version.definition(), intent);
        try (var query = connection.prepareStatement("UPDATE " + TABLE + " SET pin_state='INTENDED' "
                + WHERE_KEY + " AND pin_state='ABSENT'")) {
            bindKey(query, key, 1);
            if (query.executeUpdate() != members.size()) throw new IllegalStateException("Member intent set changed");
        }
    }

    static Version confirm(Connection connection, Key key, Intent intent, DatasetSourceHold hold,
            Consumer<DatasetSourceHold> effect, Instant now) throws SQLException {
        var version = require(connection, key, true);
        requireIntent(version, intent);
        requireUnexpired(version, now);
        if (version.state() != State.PUBLISHING) throw new IllegalStateException("Dataset is not publishing");
        var members = find(connection, key);
        var member = exact(members, hold);
        if (member.state() == PinState.PINNED) return version;
        if (member.state() != PinState.INTENDED) throw new IllegalStateException("Dataset member has no pin intent");
        effect.accept(member.hold());
        transition(connection, key, member, PinState.PINNED);
        if (find(connection, key).stream().allMatch(row -> row.state() == PinState.PINNED)) {
            updateParent(connection, key, false, now);
        }
        return require(connection, key, false);
    }

    static boolean release(Connection connection, Key key, DatasetSourceHold hold,
            BiPredicate<Version, SourceHoldStatus> effect, Instant now) throws SQLException {
        var version = require(connection, key, true);
        var members = find(connection, key);
        if (members.size() < 2) return false;
        var member = exact(members, hold);
        if (member.state() == PinState.RELEASED && version.state() == State.RETIRED) return true;
        if (version.state() != State.RETIRING || version.definition().retentionUntil().isAfter(now)
                || version.export().isPresent() || version.snapshot().isPresent() || version.intent().isEmpty()) {
            return false;
        }
        if (member.state() == PinState.RELEASED) return true;
        if (member.state() != PinState.PINNED && member.state() != PinState.INTENDED) return false;
        try (var query = connection.prepareStatement("SELECT 1 FROM training_dataset_read_leases " + WHERE_KEY)) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                if (rows.next()) return false;
            }
        }
        if (!effect.test(version, member)) return false;
        transition(connection, key, member, PinState.RELEASED);
        if (find(connection, key).stream().allMatch(row -> row.state() == PinState.RELEASED)) {
            updateParent(connection, key, true, now);
        }
        return true;
    }

    private static SourceHoldStatus exact(List<SourceHoldStatus> members, DatasetSourceHold expected) {
        return members.stream().filter(row -> row.hold().equals(expected)).findFirst()
                .orElseThrow(() -> new IllegalStateException("Dataset retained member identity differs"));
    }

    private static void transition(Connection connection, Key key, SourceHoldStatus from, PinState to)
            throws SQLException {
        try (var query = connection.prepareStatement("UPDATE " + TABLE + " SET pin_state=? " + WHERE_KEY
                + " AND pin_owner=? AND source_id=? AND pin_state=?")) {
            query.setString(1, to.name());
            int index = bindKey(query, key, 2);
            query.setString(index++, from.hold().owner());
            query.setString(index++, from.hold().source().id());
            query.setString(index, from.state().name());
            one(query, "transition dataset member receipt");
        }
    }

    private static void updateParent(Connection connection, Key key, boolean retired, Instant now)
            throws SQLException {
        String sql = retired ? "UPDATE training_dataset_lifecycle SET pin_state='RELEASED',state='RETIRED',updated_at=?"
                + WHERE_KEY : "UPDATE training_dataset_lifecycle SET pin_state='PINNED',updated_at=?" + WHERE_KEY;
        try (var query = connection.prepareStatement(sql)) {
            setInstant(query, 1, now);
            bindKey(query, key, 2);
            one(query, "advance complete member receipts");
        }
    }
}
