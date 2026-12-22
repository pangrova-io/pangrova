package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceRealtimeEventInitializationIntent;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.LanceOfficialIndexProposal;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/** Immutable requested target evidence shared by typed source mutation operations. */
final class JdbcSourceMutationIntents {
    private static final String COLUMNS = "execution_id,catalog_name,catalog_incarnation,catalog_revision,"
            + "tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_membership_id,"
            + "base_version,base_revision,base_origin_catalog_revision,base_manifest_sha256,base_schema_sha256,"
            + "base_manifest_size,base_naming_scheme,base_revision_scope_sha256,base_payload_sha256,"
            + "target_version,target_revision,target_schema_sha256,target_payload,row_count,operation,"
            + "field_id,source_name,target_name,target_row_count,selected_row_ids,"
            + "field_arrow_schema,field_allocation_id,allocated_field_id";
    private static final String INSERT_COLUMNS = COLUMNS + ",owner_id,owner_incarnation,owner_token";
    private static final String VALUES = String.join(",", Collections.nCopies(INSERT_COLUMNS.split(",").length, "?"));
    private static final String BASE_MATCH = "execution_id=? AND catalog_name=? AND catalog_incarnation=? "
            + "AND catalog_revision=? AND tenant_id=? AND schema_name=? AND table_name=? AND table_id=? "
            + "AND dataset_uri=? AND generation=? AND base_membership_id=? AND base_version=? AND base_revision=? "
            + "AND base_origin_catalog_revision=? AND base_manifest_sha256=? AND base_schema_sha256=? "
            + "AND base_manifest_size=? AND base_naming_scheme=? AND base_revision_scope_sha256=? "
            + "AND base_payload_sha256=?";
    private static final String MATCH = BASE_MATCH + " AND target_version=? AND target_revision=? "
            + "AND target_schema_sha256=? AND target_payload=? "
            + "AND row_count=? AND operation=? AND field_id IS NOT DISTINCT FROM ? "
            + "AND source_name IS NOT DISTINCT FROM ? AND target_name IS NOT DISTINCT FROM ? "
            + "AND target_row_count IS NOT DISTINCT FROM ? AND selected_row_ids IS NOT DISTINCT FROM ? "
            + "AND field_arrow_schema IS NOT DISTINCT FROM ? AND field_allocation_id IS NOT DISTINCT FROM ? "
            + "AND allocated_field_id IS NOT DISTINCT FROM ?";

    private record Intent(String executionId, SourceSnapshot base, SourceTableState target,
            String operation, Integer fieldId, String sourceName, String targetName, List<Long> stableIds,
            byte[] fieldSchema, String fieldAllocationId, Integer allocatedFieldId) {
        Intent {
            if (base.table().datasetUri().startsWith("oss://")
                    && (!("DELETE_ROWS".equals(operation) || "CREATE_SCALAR_INDEX".equals(operation))
                        || base.reference().exactRevisionScopeSha256().isEmpty()
                        || base.reference().acceptedOriginRevision() != base.reference().deployment().revision())) {
                throw new IllegalArgumentException("Expected OSS stable row deletion or a reserved scalar index");
            }
        }

        static Intent schema(SourceSchemaEvolutionIntent source) {
            var change = source.change();
            if (change instanceof SourceSchemaEvolutionIntent.RenameColumn rename) {
                return new Intent(source.executionId(), source.base(), source.target(), "RENAME_COLUMN",
                        rename.fieldId(), rename.sourceName(), rename.targetName(), List.of(), null, null, null);
            }
            if (change instanceof SourceSchemaEvolutionIntent.DropColumn drop) {
                return new Intent(source.executionId(), source.base(), source.target(), "DROP_COLUMN",
                        drop.fieldId(), drop.sourceName(), null, List.of(), null, null, null);
            }
            if (change instanceof SourceSchemaEvolutionIntent.AddNullableColumn addition) {
                return new Intent(source.executionId(), source.base(), source.target(), "ADD_NULL_COLUMN",
                        addition.fieldId(), null, addition.targetName(), List.of(), addition.arrowFieldSchema(),
                        source.fieldAllocationId(), null);
            }
            if (change instanceof SourceSchemaEvolutionIntent.ChangeColumnType rewrite) {
                return new Intent(source.executionId(), source.base(), source.target(), "CHANGE_COLUMN_TYPE",
                        rewrite.fieldId(), rewrite.sourceName(), null, List.of(), rewrite.arrowFieldSchema(),
                        source.fieldAllocationId(), rewrite.allocatedFieldId());
            }
            throw new IllegalArgumentException("Unsupported schema evolution intent");
        }

        static Intent index(LanceScalarIndexProposal index) {
            return new Intent(index.executionId(), index.source(), index.target(), "CREATE_SCALAR_INDEX",
                    index.fieldId(), index.fieldName(), index.indexName(), List.of(), null, null, null);
        }

        static Intent officialIndex(LanceOfficialIndexProposal index) {
            return new Intent(index.executionId(), index.source(), index.target(), "CREATE_OFFICIAL_INDEX",
                    index.fieldId(), index.fieldName(), index.indexName(), List.of(), null, null, null);
        }

        static Intent event(SourceRealtimeEventInitializationIntent initialization) {
            return new Intent(initialization.executionId(), initialization.base(), initialization.target(),
                    "INITIALIZE_REALTIME_EVENT", null, null, null, List.of(), null, null, null);
        }

        static Intent rows(SourceRowDeletionIntent deletion) {
            return new Intent(deletion.executionId(), deletion.base(), deletion.target(), "DELETE_ROWS",
                    null, null, null, deletion.stableRowIds(), null, null, null);
        }
    }

    private JdbcSourceMutationIntents() {}

    record IndexTarget(SourceTableState target, int fieldId, String fieldName, String indexName) {}

    /** The command may only reopen a target already retained by its original mutation owner. */
    static IndexTarget indexTarget(Connection connection, String executionId, String fingerprint,
            AcceptedSourceSnapshot source) throws SQLException {
        return retainedMutationTarget(connection, executionId, fingerprint, source, "CREATE_SCALAR_INDEX");
    }

    static IndexTarget officialIndexTarget(Connection connection, String executionId, String fingerprint,
            AcceptedSourceSnapshot source) throws SQLException {
        return retainedMutationTarget(connection, executionId, fingerprint, source, "CREATE_OFFICIAL_INDEX");
    }

    static SourceTableState eventTarget(Connection connection, String executionId, String fingerprint,
            AcceptedSourceSnapshot source) throws SQLException {
        return retainedMutationTarget(connection, executionId, fingerprint, source,
                "INITIALIZE_REALTIME_EVENT").target();
    }

    private static IndexTarget retainedMutationTarget(Connection connection, String executionId, String fingerprint,
            AcceptedSourceSnapshot source, String operation) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT i.tenant_id,i.schema_name,i.table_name,i.table_id,i.dataset_uri,i.generation,
                    i.target_revision,i.target_version,i.row_count,i.target_schema_sha256,i.target_payload,
                    i.field_id,i.source_name,i.target_name
                FROM managed_source_mutation_intents i
                JOIN managed_source_mutation_preparations m ON m.execution_id=i.execution_id
                WHERE i.execution_id=? AND m.fingerprint=? AND i.operation=?
                    AND i.catalog_name=? AND i.catalog_incarnation=? AND i.catalog_revision=?
                    AND i.tenant_id=? AND i.table_id=? AND i.generation=? AND i.dataset_uri=?
                    AND i.base_membership_id=? AND i.base_version=? AND i.base_revision_scope_sha256=?
                FOR SHARE OF i
                """)) {
            int parameter = 1;
            query.setString(parameter++, executionId);
            query.setString(parameter++, fingerprint);
            query.setString(parameter++, operation);
            var deployment = source.deployment();
            query.setString(parameter++, deployment.catalog());
            query.setString(parameter++, deployment.incarnation());
            query.setLong(parameter++, deployment.revision());
            query.setString(parameter++, source.tenant());
            query.setString(parameter++, source.tableId());
            query.setLong(parameter++, source.generation());
            query.setString(parameter++, source.datasetUri());
            query.setString(parameter++, source.membershipId());
            query.setLong(parameter++, source.version());
            query.setString(parameter++, source.exactRevisionScopeSha256());
            try (var row = query.executeQuery()) {
                if (!row.next()) {
                    throw new IllegalStateException("Original mutation command has no retained intent");
                }
                var key = new SourceTableKey(row.getString("tenant_id"), new SchemaTableName(
                        row.getString("schema_name"), row.getString("table_name")));
                var target = new SourceTableState(key, row.getString("table_id"), row.getString("dataset_uri"),
                        row.getLong("generation"), row.getLong("target_revision"), row.getLong("target_version"),
                        row.getLong("row_count"), row.getBytes("target_schema_sha256"),
                        row.getBytes("target_payload"));
                return new IndexTarget(target, row.getInt("field_id"), row.getString("source_name"),
                        row.getString("target_name"));
            }
        }
    }

    static void record(Connection connection, SourceRealtimeEventInitializationIntent intent, ExecutionAnchor owner)
            throws SQLException {
        record(connection, Intent.event(intent), owner);
    }

    static void requireRecorded(Connection connection, SourceRealtimeEventInitializationIntent intent,
            ExecutionAnchor owner) throws SQLException {
        requireRecorded(connection, Intent.event(intent), owner);
    }

    static void record(Connection connection, SourceSchemaEvolutionIntent intent, ExecutionAnchor owner)
            throws SQLException {
        record(connection, Intent.schema(intent), owner);
    }

    static void record(Connection connection, SourceRowDeletionIntent intent, ExecutionAnchor owner)
            throws SQLException {
        record(connection, Intent.rows(intent), owner);
    }

    static void record(Connection connection, LanceScalarIndexProposal index, ExecutionAnchor owner)
            throws SQLException {
        record(connection, Intent.index(index), owner);
    }

    static void record(Connection connection, LanceOfficialIndexProposal index, ExecutionAnchor owner)
            throws SQLException {
        record(connection, Intent.officialIndex(index), owner);
    }

    static void requireRecorded(Connection connection, LanceScalarIndexProposal index, ExecutionAnchor owner)
            throws SQLException {
        requireRecorded(connection, Intent.index(index), owner);
    }

    static void requireRecorded(Connection connection, LanceOfficialIndexProposal index, ExecutionAnchor owner)
            throws SQLException {
        requireRecorded(connection, Intent.officialIndex(index), owner);
    }

    /** Reopen the exact immutable proposal, with no need to reconstruct the target from client state. */
    static Optional<SourceSchemaEvolutionIntent> reopenSchema(Connection connection, String executionId,
            SourceSnapshot base, ExecutionAnchor owner) throws SQLException {
        var table = base.table();
        SourceSchemaEvolutionIntent result;
        try (var statement = connection.prepareStatement("SELECT target_version,target_revision,target_schema_sha256,"
                + "target_payload,operation,field_id,source_name,target_name,field_arrow_schema,allocated_field_id "
                + "FROM managed_source_mutation_intents WHERE " + BASE_MATCH
                + " AND operation IN ('RENAME_COLUMN','DROP_COLUMN','ADD_NULL_COLUMN','CHANGE_COLUMN_TYPE')"
                + " FOR SHARE")) {
            bindBase(statement, executionId, base);
            try (var row = statement.executeQuery()) {
                if (!row.next()) {
                    return Optional.empty();
                }
                int field = row.getInt("field_id");
                SourceSchemaEvolutionIntent.Change change = switch (row.getString("operation")) {
                    case "RENAME_COLUMN" -> new SourceSchemaEvolutionIntent.RenameColumn(field,
                            row.getString("source_name"), row.getString("target_name"));
                    case "DROP_COLUMN" -> new SourceSchemaEvolutionIntent.DropColumn(field,
                            row.getString("source_name"));
                    case "CHANGE_COLUMN_TYPE" -> new SourceSchemaEvolutionIntent.ChangeColumnType(field,
                            row.getString("source_name"), row.getBytes("field_arrow_schema"),
                            row.getInt("allocated_field_id"));
                    case "ADD_NULL_COLUMN" -> new SourceSchemaEvolutionIntent.AddNullableColumn(field,
                            row.getString("target_name"), row.getBytes("field_arrow_schema"));
                    default -> throw new IllegalStateException(
                            "Stored schema evolution intent has an unknown operation");
                };
                var target = new SourceTableState(table.key(), table.tableId(), table.datasetUri(), table.generation(),
                        row.getLong("target_revision"), row.getLong("target_version"), table.rows(),
                        row.getBytes("target_schema_sha256"), row.getBytes("target_payload"));
                result = new SourceSchemaEvolutionIntent(executionId, base, target, change);
            }
        }
        // The complete original comparison also verifies persisted allocation identity and owner provenance.
        requireRecorded(connection, result, owner);
        return Optional.of(result);
    }

    /** Recover the original ordered stable IDs and target, not a fresh row selection. */
    static Optional<SourceRowDeletionIntent> reopenRows(Connection connection, String executionId,
            SourceSnapshot base, ExecutionAnchor owner) throws SQLException {
        var table = base.table();
        SourceRowDeletionIntent result;
        try (var statement = connection.prepareStatement("SELECT target_version,target_revision,target_schema_sha256,"
                + "target_payload,target_row_count,selected_row_ids FROM managed_source_mutation_intents WHERE "
                + BASE_MATCH + " AND operation='DELETE_ROWS' FOR SHARE")) {
            bindBase(statement, executionId, base);
            try (var row = statement.executeQuery()) {
                if (!row.next()) {
                    return Optional.empty();
                }
                var selected = row.getArray("selected_row_ids");
                long targetRows = row.getLong("target_row_count");
                if (row.wasNull() || selected == null) {
                    throw new IllegalStateException("Original row deletion intent has no persisted selection");
                }
                List<Long> stableIds;
                try {
                    stableIds = List.of((Long[]) selected.getArray());
                } finally {
                    selected.free();
                }
                var target = new SourceTableState(table.key(), table.tableId(), table.datasetUri(), table.generation(),
                        row.getLong("target_revision"), row.getLong("target_version"), targetRows,
                        row.getBytes("target_schema_sha256"), row.getBytes("target_payload"));
                result = new SourceRowDeletionIntent(executionId, base, target, stableIds);
            }
        }
        requireRecorded(connection, result, owner);
        return Optional.of(result);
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

    private static int bindBase(PreparedStatement statement, String executionId, SourceSnapshot snapshot)
            throws SQLException {
        var base = snapshot.table();
        var reference = snapshot.reference();
        int parameter = 1;
        statement.setString(parameter++, executionId);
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
        return parameter;
    }

    private static int bind(PreparedStatement statement, Intent intent) throws SQLException {
        var base = intent.base().table();
        var target = intent.target();
        int parameter = bindBase(statement, intent.executionId(), intent.base());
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
        statement.setObject(parameter++, intent.allocatedFieldId(), java.sql.Types.INTEGER);
        return parameter;
    }
}
