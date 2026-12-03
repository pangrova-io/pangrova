package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.enums.LogicalRowIdOperation;
import org.pangrova.connector.api.metadata.LogicalRowIdRange;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Optional;

/** Transactional ID allocator over an already qualified physical epoch. Never activates the feature. */
final class JdbcLogicalRowIdentityAuthority {
    private static final String TABLE_KEY = "catalog_name=? AND catalog_incarnation=? AND tenant_id=? "
            + "AND table_id=? AND generation=?";
    private static final String WRITER_KEY = TABLE_KEY + " AND execution_id=? AND logical_writer_id=?";

    private JdbcLogicalRowIdentityAuthority() {}

    static Optional<RetainedLogicalRowIdentity> identity(Connection connection, SourceCatalogDeployment deployment,
            SourceSnapshot accepted) throws SQLException {
        return epoch(connection, deployment, accepted, false).map(Epoch::identity);
    }

    static LogicalRowIdRange reserve(Connection connection, SourceCatalogDeployment deployment,
            SourceSnapshot accepted, ExecutionAnchor owner, String writer, int sequence,
            LogicalRowIdOperation operation, long count) throws SQLException {
        LogicalRowIdRange.requireWriter(writer, sequence);
        if (operation == null || count <= 0 || count > LogicalRowIdRange.MAX_RANGE_SIZE) {
            throw new IllegalArgumentException("Logical row identity reservation requires a bounded range");
        }
        var epoch = epoch(connection, deployment, accepted, true).orElseThrow(
                () -> new IllegalStateException("No qualified logical row identity epoch"));
        try (var statement = connection.prepareStatement("SELECT operation,base_version,base_fingerprint,"
                + "first_id,end_exclusive,owner_id,owner_incarnation,owner_token "
                + "FROM managed_source_logical_row_ranges WHERE " + WRITER_KEY + " AND range_sequence=?")) {
            bindWriter(statement, deployment, accepted, owner.executionId(), writer);
            statement.setInt(8, sequence);
            try (var result = statement.executeQuery()) {
                if (result.next()) {
                    long first = result.getLong("first_id");
                    long end = result.getLong("end_exclusive");
                    long token = result.getLong("owner_token");
                    if (!operation.name().equals(result.getString("operation"))
                            || accepted.table().version() != result.getLong("base_version")
                            || !accepted.reference().membershipId().equals(result.getString("base_fingerprint"))
                            || end - first != count || owner.fencingToken() < token
                            || (owner.fencingToken() == token && (!owner.ownerId().equals(result.getString("owner_id"))
                                    || !owner.ownerIncarnation().equals(result.getString("owner_incarnation"))))) {
                        throw new IllegalStateException("Logical row identity reservation replay differs");
                    }
                    return new LogicalRowIdRange(writer, sequence, first, end);
                }
            }
        }
        try (var statement = connection.prepareStatement("SELECT max(range_sequence) FROM "
                + "managed_source_logical_row_ranges WHERE " + WRITER_KEY)) {
            bindWriter(statement, deployment, accepted, owner.executionId(), writer);
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Logical writer range sequence unavailable");
                long previous = result.getLong(1);
                if (sequence != (result.wasNull() ? 0 : previous + 1)) {
                    throw new IllegalStateException("Logical writer ranges must be reserved in order");
                }
            }
        }
        long first = epoch.nextId();
        long end;
        try {
            end = Math.addExact(first, count);
        } catch (ArithmeticException exhausted) {
            throw new IllegalStateException("Logical row identity space is exhausted", exhausted);
        }
        try (var statement = connection.prepareStatement("UPDATE managed_source_logical_row_epochs SET next_row_id=? "
                + "WHERE " + TABLE_KEY + " AND next_row_id=?")) {
            statement.setLong(1, end);
            bindTable(statement, 2, deployment, accepted);
            statement.setLong(7, first);
            if (statement.executeUpdate() != 1) throw new IllegalStateException("Logical row identity cursor changed");
        }
        try (var statement = connection.prepareStatement("INSERT INTO managed_source_logical_row_ranges "
                + "(catalog_name,catalog_incarnation,tenant_id,table_id,generation,execution_id,logical_writer_id,"
                + "range_sequence,operation,base_version,base_fingerprint,first_id,end_exclusive,"
                + "owner_id,owner_incarnation,owner_token) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
            bindWriter(statement, deployment, accepted, owner.executionId(), writer);
            int parameter = 8;
            statement.setInt(parameter++, sequence);
            statement.setString(parameter++, operation.name());
            statement.setLong(parameter++, accepted.table().version());
            statement.setString(parameter++, accepted.reference().membershipId());
            statement.setLong(parameter++, first);
            statement.setLong(parameter++, end);
            statement.setString(parameter++, owner.ownerId());
            statement.setString(parameter++, owner.ownerIncarnation());
            statement.setLong(parameter, owner.fencingToken());
            statement.executeUpdate();
        }
        return new LogicalRowIdRange(writer, sequence, first, end);
    }

    private static Optional<Epoch> epoch(Connection connection, SourceCatalogDeployment deployment,
            SourceSnapshot accepted, boolean update) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT epoch.* FROM managed_source_logical_row_epochs epoch "
                + "JOIN managed_source_publications activation ON activation.fingerprint=epoch.activation_fingerprint "
                + "WHERE epoch.catalog_name=? AND epoch.catalog_incarnation=? AND epoch.tenant_id=? "
                + "AND epoch.table_id=? AND epoch.generation=? AND activation.state='ACCEPTED'"
                + (update ? " FOR UPDATE OF epoch" : " FOR SHARE OF epoch"))) {
            bindTable(statement, 1, deployment, accepted);
            try (var result = statement.executeQuery()) {
                if (!result.next()) return Optional.empty();
                byte[] schema = result.getBytes("physical_schema_sha256");
                if (result.getLong("activation_version") > accepted.table().version()
                        || !MessageDigest.isEqual(schema, accepted.reference().schemaSha256())) {
                    throw new IllegalStateException("Logical row identity epoch differs from accepted physical schema");
                }
                var identity = new RetainedLogicalRowIdentity(accepted.table().tableId(),
                        accepted.table().generation(), accepted.table().datasetUri(), accepted.table().version(),
                        accepted.reference().membershipId(), result.getInt("field_id"),
                        HexFormat.of().formatHex(schema));
                return Optional.of(new Epoch(identity, result.getLong("next_row_id")));
            }
        }
    }

    private static void bindWriter(PreparedStatement statement, SourceCatalogDeployment deployment,
            SourceSnapshot accepted, String execution, String writer) throws SQLException {
        bindTable(statement, 1, deployment, accepted);
        statement.setString(6, execution);
        statement.setString(7, writer);
    }

    private static void bindTable(PreparedStatement statement, int offset, SourceCatalogDeployment deployment,
            SourceSnapshot accepted) throws SQLException {
        statement.setString(offset, deployment.catalog());
        statement.setString(offset + 1, deployment.incarnation());
        statement.setString(offset + 2, accepted.table().key().tenant());
        statement.setString(offset + 3, accepted.table().tableId());
        statement.setLong(offset + 4, accepted.table().generation());
    }

    private record Epoch(RetainedLogicalRowIdentity identity, long nextId) {}
}
