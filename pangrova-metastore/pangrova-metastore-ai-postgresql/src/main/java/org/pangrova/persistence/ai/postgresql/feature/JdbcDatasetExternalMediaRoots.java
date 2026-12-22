package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Optional;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Metadata-only ledger for confirmed external Stage retention; the caller owns the Dataset transaction. */
final class JdbcDatasetExternalMediaRoots {
    private static final String TABLE = "training_dataset_external_media_roots";

    private JdbcDatasetExternalMediaRoots() {}

    static Optional<DatasetExternalMediaManifest> find(Connection connection, Key key) throws SQLException {
        try (var query = connection.prepareStatement(
                "SELECT definition_sha256,root_sha256,proof_metadata FROM " + TABLE + WHERE_KEY)) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var manifest = CanonicalJsonMapper.readExactValueUnchecked(
                        rows.getString(3), DatasetExternalMediaManifest.class);
                if (!Sha256Digests.equalSha256(manifest.definitionSha256(), rows.getString(1))
                        || !Sha256Digests.equalSha256(manifest.sha256(), rows.getString(2))) {
                    throw new IllegalStateException("External Dataset media proof root cannot be reopened exactly");
                }
                return Optional.of(manifest);
            }
        }
    }

    static void insert(Connection connection, Key key, DatasetExternalMediaManifest manifest, Instant now)
            throws SQLException {
        try (var statement = connection.prepareStatement("INSERT INTO " + TABLE
                + "(tenant_id,catalog_name,schema_name,dataset_name,version,definition_sha256,root_sha256,"
                + "proof_metadata,recorded_at) VALUES(?,?,?,?,?,?,?,CAST(? AS jsonb),?)")) {
            int i = bindKey(statement, key, 1);
            statement.setString(i++, manifest.definitionSha256());
            statement.setString(i++, manifest.sha256());
            statement.setString(i++, CanonicalJsonMapper.writeValueAsStringUnchecked(manifest));
            setInstant(statement, i, now);
            one(statement, "record original external Dataset media proof");
        }
    }
}
