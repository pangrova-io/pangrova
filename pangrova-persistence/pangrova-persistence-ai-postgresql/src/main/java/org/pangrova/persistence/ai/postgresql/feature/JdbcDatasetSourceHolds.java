package org.pangrova.persistence.ai.postgresql.feature;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.enums.TrainingDatasetState;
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
        if (members.isEmpty()) throw new IllegalArgumentException("Dataset source enrollment must not be empty");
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
                    members.add(new SourceHoldStatus(hold,
                        TrainingDatasetPinState.valueOf(rows.getString("pin_state"))));
                }
                if (members.isEmpty()) throw new IllegalStateException("Dataset has no enrolled source holds");
                return List.copyOf(members);
            }
        }
    }

    /**
     * Bind and re-open an ordered result against every enrolled immutable input, not just the
     * primary lookup key. A retired export keeps its identities after its source pins drain.
     * Both paths hold the parent lifecycle lock; child transitions acquire that lock first.
     */
    static void requireExportInputs(Connection connection, Version version, GenerationDependencySet dependencies,
            boolean requirePinned) throws SQLException {
        var definition = version.definition();
        var inputs = dependencies.tabularInputs().orElseThrow(
                () -> new IllegalStateException("Training Dataset export has no ordered input commitment"));
        if (definition.strategy() != TrainingDatasetReadStrategy.MATERIALIZED
                || !definition.outputSchemaSha256().equals(inputs.outputSchemaSha256())) {
            throw new IllegalStateException("Training Dataset export schema differs from its definition");
        }
        var members = find(connection, definition.key());
        var enrolled = members.stream().map(SourceHoldStatus::hold).toList();
        var canonical = DatasetSourceHold.validate(enrolled, definition, inputs.snapshots());
        if (!enrolled.equals(canonical)) {
            throw new IllegalStateException("Training Dataset export source ordinals differ from its definition");
        }
        DatasetSourceHold.requireAuthority(canonical, definition, version.intent().orElseThrow());
        if (requirePinned && (version.pinState() != TrainingDatasetPinState.PINNED
                || members.stream().anyMatch(member -> member.state() != TrainingDatasetPinState.PINNED))) {
            throw new IllegalStateException("Training Dataset export requires every enrolled source pin");
        }
    }

    /** The current qualified single-source path uses the actual enrolled receipt, not synthetic scalar evidence. */
    static SourceHoldStatus requireSingle(Connection connection, Version version) throws SQLException {
        if (version.definition().privateSingletonQualification()) {
            throw new IllegalStateException("Private singleton qualification is not a public retained source");
        }
        return single(connection, version).orElseThrow(
                () -> new IllegalStateException("Dataset multi-source reads not qualified"));
    }

    static Optional<SourceHoldStatus> single(Connection connection, Version version) throws SQLException {
        var members = find(connection, version.definition().key());
        if (members.size() != 1 || version.definition().privateSingletonQualification()) return Optional.empty();
        var member = members.get(0);
        var definition = version.definition();
        if (!member.hold().source().equals(definition.source())
                || !member.hold().catalogSha256().equals(definition.sourceCatalogSha256())
                || !member.hold().owner().equals(definition.pinOwner()) || member.state() != version.pinState()) {
            throw new IllegalStateException("Dataset primary source hold differs from its exact lifecycle");
        }
        return Optional.of(member);
    }

    static void reserve(Connection connection, Version version, Intent intent) throws SQLException {
        var key = version.definition().key();
        var members = find(connection, key);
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
        if (version.state() != TrainingDatasetState.PUBLISHING) throw new
                IllegalStateException("Dataset is not publishing");
        var members = find(connection, key);
        var member = exact(members, hold);
        if (member.state() == TrainingDatasetPinState.PINNED) return version;
        if (member.state() != TrainingDatasetPinState.INTENDED) throw new
                IllegalStateException("Dataset member has no pin intent");
        effect.accept(member.hold());
        transition(connection, key, member, TrainingDatasetPinState.PINNED);
        if (find(connection, key).stream().allMatch(row -> row.state() == TrainingDatasetPinState.PINNED)) {
            confirmParent(connection, key, now);
        }
        return require(connection, key, false);
    }

    private static SourceHoldStatus exact(List<SourceHoldStatus> members, DatasetSourceHold expected) {
        return members.stream().filter(row -> row.hold().equals(expected)).findFirst()
                .orElseThrow(() -> new IllegalStateException("Dataset retained member identity differs"));
    }

    private static void transition(Connection connection, Key key, SourceHoldStatus from, TrainingDatasetPinState to)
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

    private static void confirmParent(Connection connection, Key key, Instant now) throws SQLException {
        try (var query = connection.prepareStatement(
                "UPDATE training_dataset_lifecycle SET pin_state='PINNED',updated_at=?" + WHERE_KEY)) {
            setInstant(query, 1, now);
            bindKey(query, key, 2);
            one(query, "advance complete member receipts");
        }
    }
}
