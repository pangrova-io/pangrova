package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collections;

/** Immutable requested target evidence; actual schema publication remains a separate qualification. */
final class JdbcSourceSchemaEvolutionIntents {
    private static final String COLUMNS = "execution_id,catalog_name,catalog_incarnation,catalog_revision,"
            + "tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_membership_id,"
            + "base_version,base_revision,base_origin_catalog_revision,base_manifest_sha256,base_schema_sha256,"
            + "base_manifest_size,base_naming_scheme,base_revision_scope_sha256,base_payload_sha256,"
            + "target_version,target_revision,target_schema_sha256,target_payload,row_count,operation,"
            + "field_id,source_name,target_name";
    private static final String INSERT_COLUMNS = COLUMNS + ",owner_id,owner_incarnation,owner_token";
    private static final String VALUES = String.join(",", Collections.nCopies(INSERT_COLUMNS.split(",").length, "?"));
    private static final String MATCH = "execution_id=? AND catalog_name=? AND catalog_incarnation=? "
            + "AND catalog_revision=? AND tenant_id=? AND schema_name=? AND table_name=? AND table_id=? "
            + "AND dataset_uri=? AND generation=? AND base_membership_id=? AND base_version=? AND base_revision=? "
            + "AND base_origin_catalog_revision=? AND base_manifest_sha256=? AND base_schema_sha256=? "
            + "AND base_manifest_size=? AND base_naming_scheme=? AND base_revision_scope_sha256=? "
            + "AND base_payload_sha256=? AND target_version=? AND target_revision=? "
            + "AND target_schema_sha256=? AND target_payload=? "
            + "AND row_count=? AND operation=? AND field_id=? AND source_name=? AND target_name IS NOT DISTINCT FROM ?";

    private JdbcSourceSchemaEvolutionIntents() {}

    static void record(Connection connection, SourceSchemaEvolutionIntent intent, ExecutionAnchor owner)
            throws SQLException {
        try (var statement = connection.prepareStatement("INSERT INTO managed_source_schema_evolution_intents ("
                + INSERT_COLUMNS + ") VALUES (" + VALUES + ") ON CONFLICT(execution_id) DO NOTHING")) {
            int parameter = bind(statement, intent);
            statement.setString(parameter++, owner.ownerId());
            statement.setString(parameter++, owner.ownerIncarnation());
            statement.setLong(parameter, owner.fencingToken());
            statement.executeUpdate();
        }
        requireRecorded(connection, intent, owner);
    }

    /** Verify an existing immutable intent without attempting to insert it again. */
    static void requireRecorded(Connection connection, SourceSchemaEvolutionIntent intent, ExecutionAnchor owner)
            throws SQLException {
        // A new owner may recover the exact intended target, but may not change it or rewrite original provenance.
        try (var statement = connection.prepareStatement("SELECT owner_id,owner_incarnation,owner_token "
                + "FROM managed_source_schema_evolution_intents WHERE " + MATCH + " FOR SHARE")) {
            bind(statement, intent);
            try (var result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException(
                            "Schema evolution execution replay differs from its original intent");
                }
                long original = result.getLong("owner_token");
                if (owner.fencingToken() < original || (owner.fencingToken() == original
                        && (!owner.ownerId().equals(result.getString("owner_id"))
                        || !owner.ownerIncarnation().equals(result.getString("owner_incarnation"))))) {
                    throw new IllegalStateException(
                            "Schema evolution intent owner differs from its original provenance");
                }
            }
        }
    }

    private static int bind(PreparedStatement statement, SourceSchemaEvolutionIntent intent) throws SQLException {
        var base = intent.base().table();
        var reference = intent.base().reference();
        var target = intent.target();
        var change = intent.change();
        int parameter = 1;
        statement.setString(parameter++, intent.executionId());
        statement.setString(parameter++, reference.deployment().catalog());
        statement.setString(parameter++, reference.deployment().incarnation());
        statement.setLong(parameter++, reference.deployment().revision());
        statement.setString(parameter++, base.key().tenant());
        statement.setString(parameter++, base.key().table().schema());
        statement.setString(parameter++, base.key().table().table());
        statement.setString(parameter++, base.tableId());
        statement.setString(parameter++, base.datasetUri());
        statement.setLong(parameter++, base.generation());
        statement.setString(parameter++, reference.membershipId());
        statement.setLong(parameter++, base.version());
        statement.setLong(parameter++, base.revision());
        statement.setLong(parameter++, reference.acceptedOriginRevision());
        statement.setBytes(parameter++, reference.manifestSha256());
        statement.setBytes(parameter++, base.schemaSha256());
        statement.setLong(parameter++, reference.manifestSize());
        statement.setString(parameter++, reference.namingScheme());
        statement.setString(parameter++, reference.exactRevisionScopeSha256());
        statement.setBytes(parameter++, Sha256Digests.sha256().digest(base.payload()));
        statement.setLong(parameter++, target.version());
        statement.setLong(parameter++, target.revision());
        statement.setBytes(parameter++, target.schemaSha256());
        statement.setBytes(parameter++, target.payload());
        statement.setLong(parameter++, target.rows());
        if (change instanceof SourceSchemaEvolutionIntent.RenameColumn rename) {
            statement.setString(parameter++, "RENAME_COLUMN");
            statement.setInt(parameter++, rename.fieldId());
            statement.setString(parameter++, rename.sourceName());
            statement.setString(parameter++, rename.targetName());
        } else if (change instanceof SourceSchemaEvolutionIntent.DropColumn drop) {
            statement.setString(parameter++, "DROP_COLUMN");
            statement.setInt(parameter++, drop.fieldId());
            statement.setString(parameter++, drop.sourceName());
            statement.setNull(parameter++, java.sql.Types.VARCHAR);
        } else {
            throw new IllegalArgumentException("Unsupported schema evolution intent");
        }
        return parameter;
    }
}
