package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;

/** Immutable requested target evidence shared by typed source mutation operations. */
final class JdbcSourceMutationIntents {
    private static final String COLUMNS = "execution_id,catalog_name,catalog_incarnation,catalog_revision,"
            + "tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_membership_id,"
            + "base_version,base_revision,base_origin_catalog_revision,base_manifest_sha256,base_schema_sha256,"
            + "base_manifest_size,base_naming_scheme,base_revision_scope_sha256,base_payload_sha256,"
            + "target_version,target_revision,target_schema_sha256,target_payload,row_count,operation,"
            + "field_id,source_name,target_name,target_row_count,selected_row_ids,"
            + "field_arrow_schema,field_allocation_id";
    private static final String INSERT_COLUMNS = COLUMNS + ",owner_id,owner_incarnation,owner_token";
    private static final String VALUES = String.join(",", Collections.nCopies(INSERT_COLUMNS.split(",").length, "?"));
    private static final String MATCH = "execution_id=? AND catalog_name=? AND catalog_incarnation=? "
            + "AND catalog_revision=? AND tenant_id=? AND schema_name=? AND table_name=? AND table_id=? "
            + "AND dataset_uri=? AND generation=? AND base_membership_id=? AND base_version=? AND base_revision=? "
            + "AND base_origin_catalog_revision=? AND base_manifest_sha256=? AND base_schema_sha256=? "
            + "AND base_manifest_size=? AND base_naming_scheme=? AND base_revision_scope_sha256=? "
            + "AND base_payload_sha256=? AND target_version=? AND target_revision=? "
            + "AND target_schema_sha256=? AND target_payload=? "
            + "AND row_count=? AND operation=? AND field_id IS NOT DISTINCT FROM ? "
            + "AND source_name IS NOT DISTINCT FROM ? AND target_name IS NOT DISTINCT FROM ? "
            + "AND target_row_count IS NOT DISTINCT FROM ? AND selected_row_ids IS NOT DISTINCT FROM ? "
            + "AND field_arrow_schema IS NOT DISTINCT FROM ? AND field_allocation_id IS NOT DISTINCT FROM ?";

    private record Intent(String executionId, SourceSnapshot base, SourceTableState target,
            String operation, Integer fieldId, String sourceName, String targetName, List<Long> stableIds,
            byte[] fieldSchema, String fieldAllocationId) {
        static Intent schema(SourceSchemaEvolutionIntent source) {
            var change = source.change();
            if (change instanceof SourceSchemaEvolutionIntent.RenameColumn rename) {
                return new Intent(source.executionId(), source.base(), source.target(), "RENAME_COLUMN",
                        rename.fieldId(), rename.sourceName(), rename.targetName(), List.of(), null, null);
            }
            if (change instanceof SourceSchemaEvolutionIntent.DropColumn drop) {
                return new Intent(source.executionId(), source.base(), source.target(), "DROP_COLUMN",
                        drop.fieldId(), drop.sourceName(), null, List.of(), null, null);
            }
            if (change instanceof SourceSchemaEvolutionIntent.AddNullableColumn addition) {
                return new Intent(source.executionId(), source.base(), source.target(), "ADD_NULL_COLUMN",
                        addition.fieldId(), null, addition.targetName(), List.of(), addition.arrowFieldSchema(),
                        source.fieldAllocationId());
            }
            throw new IllegalArgumentException("Unsupported schema evolution intent");
        }

        static Intent rows(SourceRowDeletionIntent deletion) {
            return new Intent(deletion.executionId(), deletion.base(), deletion.target(), "DELETE_ROWS",
                    null, null, null, deletion.stableRowIds(), null, null);
        }
    }

    private JdbcSourceMutationIntents() {}

    static void record(Connection connection, SourceSchemaEvolutionIntent intent, ExecutionAnchor owner)
            throws SQLException {
        record(connection, Intent.schema(intent), owner);
    }

    static void record(Connection connection, SourceRowDeletionIntent intent, ExecutionAnchor owner)
            throws SQLException {
        record(connection, Intent.rows(intent), owner);
    }

    private static void record(Connection connection, Intent intent, ExecutionAnchor owner) throws SQLException {
        try (var statement = connection.prepareStatement("INSERT INTO managed_source_mutation_intents ("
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
        requireRecorded(connection, Intent.schema(intent), owner);
    }

    static void requireRecorded(Connection connection, SourceRowDeletionIntent intent, ExecutionAnchor owner)
            throws SQLException {
        requireRecorded(connection, Intent.rows(intent), owner);
    }

    private static void requireRecorded(Connection connection, Intent intent, ExecutionAnchor owner)
            throws SQLException {
        // A new owner may recover the exact intended target, but may not change it or rewrite original provenance.
        try (var statement = connection.prepareStatement("SELECT owner_id,owner_incarnation,owner_token "
                + "FROM managed_source_mutation_intents WHERE " + MATCH + " FOR SHARE")) {
            bind(statement, intent);
            try (var result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException(
                            "Source mutation execution replay differs from its original intent");
                }
                long original = result.getLong("owner_token");
                if (owner.fencingToken() < original || (owner.fencingToken() == original
                        && (!owner.ownerId().equals(result.getString("owner_id"))
                        || !owner.ownerIncarnation().equals(result.getString("owner_incarnation"))))) {
                    throw new IllegalStateException(
                            "Source mutation intent owner differs from its original provenance");
                }
            }
        }
    }

    private static int bind(PreparedStatement statement, Intent intent) throws SQLException {
        var base = intent.base().table();
        var reference = intent.base().reference();
        var target = intent.target();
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
        statement.setLong(parameter++, base.rows());
        statement.setString(parameter++, intent.operation());
        statement.setObject(parameter++, intent.fieldId(), java.sql.Types.INTEGER);
        statement.setString(parameter++, intent.sourceName());
        statement.setString(parameter++, intent.targetName());
        if (intent.stableIds().isEmpty()) {
            statement.setNull(parameter++, java.sql.Types.BIGINT);
            statement.setNull(parameter++, java.sql.Types.ARRAY);
        } else {
            statement.setLong(parameter++, target.rows());
            statement.setObject(parameter++, intent.stableIds().toArray(Long[]::new), java.sql.Types.ARRAY);
        }
        statement.setBytes(parameter++, intent.fieldSchema());
        statement.setString(parameter++, intent.fieldAllocationId());
        return parameter;
    }
}
