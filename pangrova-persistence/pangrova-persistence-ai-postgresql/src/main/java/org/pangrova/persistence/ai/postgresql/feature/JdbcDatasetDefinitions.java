package org.pangrova.persistence.ai.postgresql.feature;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.setColumns;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Immutable admission and exact IF NOT EXISTS equality; an older definition is never implicitly upgraded. */
final class JdbcDatasetDefinitions {
    private JdbcDatasetDefinitions() {}

    static Version acceptExisting(Connection connection, Version existing,
            TrainingDatasetVersion catalogVersion, Definition definition, List<DatasetSourceHold> holds,
            boolean ifNotExists) throws SQLException {
        var storedHolds = JdbcDatasetSourceHolds.find(connection, definition.key()).stream()
                .map(SourceHoldStatus::hold).toList();
        if (!ifNotExists || !existing.definition().equals(definition) || !storedHolds.equals(holds)) {
            throw new IllegalStateException("Training Dataset version already exists with different content");
        }
        try (var statement = connection.prepareStatement(
                "SELECT * FROM training_dataset_versions" + WHERE_KEY)) {
            bindKey(statement, definition.key(), 1);
            try (var result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException("Training Dataset version definition disappeared");
                }
                var stored = JdbcFeatureCatalogStore.mapDataset(result);
                if (!stored.ownerPrincipal().equals(catalogVersion.ownerPrincipal())
                        || !stored.definitionSha256().equals(catalogVersion.definitionSha256())
                        || !stored.normalizedPlanSha256().equals(catalogVersion.normalizedPlanSha256())) {
                    throw new IllegalStateException("Training Dataset version already exists with different content");
                }
                return existing;
            }
        }
    }

    static void insertDefinition(Connection connection, Definition definition, Instant now)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO training_dataset_lifecycle (
                    tenant_id,catalog_name,schema_name,dataset_name,version,source_id,source_snapshot,
                    source_format,source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,
                    read_strategy,private_singleton_qualification,public_snapshot_vector,columns_json,
                    output_schema_bytes,output_schema_sha256,retention_until,pin_owner,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """)) {
            int i = bindKey(statement, definition.key(), 1);
            var source = definition.source();
            statement.setString(i++, source.id());
            statement.setString(i++, source.snapshot());
            statement.setString(i++, source.format());
            statement.setString(i++, source.uuid());
            statement.setString(i++, source.location());
            statement.setString(i++, source.schemaFingerprint());
            statement.setString(i++, definition.sourceCatalogSha256());
            statement.setString(i++, definition.strategy().name());
            statement.setBoolean(i++, definition.privateSingletonQualification());
            statement.setBoolean(i++, definition.publicSnapshotVector());
            setColumns(statement, i++, definition.columns());
            statement.setBytes(i++, java.util.Base64.getDecoder().decode(definition.outputSchemaBase64()));
            statement.setString(i++, definition.outputSchemaSha256());
            setInstant(statement, i++, definition.retentionUntil());
            statement.setString(i++, definition.pinOwner());
            setInstant(statement, i, now);
            one(statement, "create Training Dataset lifecycle");
        }
    }

    static TrainingDatasetVersion requireLogical(Connection connection, Key key) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT * FROM training_dataset_versions" + WHERE_KEY)) {
            bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Logical Dataset definition disappeared");
                return JdbcFeatureCatalogStore.mapDataset(rows);
            }
        }
    }
}
