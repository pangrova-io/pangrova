package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPlanningReceipt;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.time.Instant;
import java.util.Optional;
import java.util.function.Function;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.require;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.requireIntent;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.requireUnexpired;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Holds the existing parent lifecycle lock over complete metadata-only member inspection. */
final class JdbcDatasetSnapshotPlanning {
    private JdbcDatasetSnapshotPlanning() {}

    static <T> T inspect(Connection connection, Key key, Intent intent, Instant now,
            Function<SnapshotPlanningReceipt, T> inspect) throws SQLException {
        var version = require(connection, key, true);
        requireIntent(version, intent);
        requireUnexpired(version, now);
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        var members = JdbcDatasetSourceHolds.find(connection, key);
        if (version.state() != TrainingDatasetState.PUBLISHING || version.pinState() != TrainingDatasetPinState.PINNED
                || !version.definition().qualifiesMemberCount(members.size())
                || members.stream().anyMatch(member -> member.state() != TrainingDatasetPinState.PINNED)) {
            throw new IllegalStateException("Dataset planning requires every confirmed source hold");
        }
        var manifest = TrainingDatasetLifecycleStore.snapshotCandidateManifestSha256(version.definition(), logical,
                intent, DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()),
                members.stream().map(SourceHoldStatus::hold).toList());
        return inspect.apply(new SnapshotPlanningReceipt(version, logical, members, manifest));
    }

    static SnapshotQualificationReceipt record(Connection connection, Key key, SnapshotQualificationReceipt draft)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO dataset_snapshot_qualifications(tenant_id,catalog_name,schema_name,dataset_name,version,
                    manifest_sha256,coverage_sha256,member_count,planned_at)
                VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING
                """)) {
            int i = bindKey(statement, key, 1);
            statement.setString(i++, draft.manifestSha256());
            statement.setString(i++, draft.coverageSha256());
            statement.setInt(i++, draft.memberCount());
            setInstant(statement, i, draft.plannedAt());
            statement.executeUpdate();
        }
        var stored = qualification(connection, key).orElseThrow();
        requireSame(stored, draft);
        return stored;
    }

    static Optional<SnapshotQualificationReceipt> qualification(Connection connection, Key key) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT * FROM dataset_snapshot_qualifications" + WHERE_KEY)) {
            bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(new SnapshotQualificationReceipt(rows.getString("manifest_sha256"),
                        rows.getString("coverage_sha256"), rows.getInt("member_count"), getInstant(rows, "planned_at")))
                        : Optional.empty();
            }
        }
    }

    static void requireSame(SnapshotQualificationReceipt stored, SnapshotQualificationReceipt draft) {
        if (!stored.manifestSha256().equals(draft.manifestSha256())
                || !stored.coverageSha256().equals(draft.coverageSha256())
                || stored.memberCount() != draft.memberCount()) {
            throw new IllegalStateException("Dataset snapshot qualification differs from exact stored vector coverage");
        }
    }

    static void requirePublishedManifest(Connection connection, Version version,
            SnapshotPublication publication, Intent intent, List<SourceHoldStatus> members) throws SQLException {
        var logical = JdbcDatasetDefinitions.requireLogical(connection, version.definition().key());
        String expected = version.definition().publicSnapshotVector()
                ? TrainingDatasetLifecycleStore.publishedVectorManifest(version.definition(), logical, intent,
                        DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()),
                        members.stream().map(SourceHoldStatus::hold).toList())
                : TrainingDatasetLifecycleStore.snapshotManifestSha256(version.definition(), logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()),
                publication.sourceReadIdentity());
        if (!expected.equals(publication.manifestSha256())) {
            throw new IllegalStateException("Logical Dataset manifest differs from exact persisted definition");
        }
    }
}
