package org.pangrova.persistence.materialization.postgresql;

import org.pangrova.persistence.materialization.api.enums.PlanAdmissionOutcome;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationPlanAdmissionStore;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Objects;
import javax.sql.DataSource;

/** PostgreSQL authority for a plan admission attached to the original immutable attempt. */
public final class JdbcMaterializationPlanAdmissions implements MaterializationPlanAdmissionStore {
    private static final String FIELDS = """
            attempt_id, execution_anchor, owner_id, owner_incarnation, execution_fencing_token,
            strategy_plan_sha256, affected_membership_sha256, read_plan_sha256, read_scope, read_scope_sha256,
            source_vector_hash, base_read_snapshot, base_catalog_sha256, base_table_uuid, base_location,
            base_schema_sha256, output_catalog_sha256, output_table_uuid, output_location, output_schema_sha256,
            output_handle_sha256, authorization_sha256, connector_interval_mode, connector_change_set_sha256,
            connector_change_proof_sha256, connector_strategy_version, target_read
            """;
    private static final String PARAMETERS = String.join(",", java.util.Collections.nCopies(27, "?"));
    private static final String INSERT = "INSERT INTO materialization.attempt_plan_admissions (" + FIELDS
            + ") VALUES (" + PARAMETERS + ") ON CONFLICT (attempt_id) DO NOTHING";
    private static final String EXACT = "SELECT 1 FROM materialization.attempt_plan_admissions WHERE ("
            + FIELDS + ") IS NOT DISTINCT FROM (" + PARAMETERS + ")";
    private final JdbcMaterializationSql sql;

    public JdbcMaterializationPlanAdmissions(DataSource dataSource) {
        sql = new JdbcMaterializationSql(dataSource);
    }

    @Override
    public PlanAdmissionOutcome admit(MaterializationPlanAdmission admission) {
        Objects.requireNonNull(admission, "admission");
        return sql.inTransaction("admit materialization plan", connection -> {
            try (var insert = connection.prepareStatement(INSERT)) {
                bind(insert, admission);
                if (insert.executeUpdate() == 1) return PlanAdmissionOutcome.ADMITTED;
            }
            try (var exact = connection.prepareStatement(EXACT)) {
                bind(exact, admission);
                try (var rows = exact.executeQuery()) {
                    if (rows.next()) return PlanAdmissionOutcome.REPLAYED;
                }
            }
            throw MaterializationException.requestRejected("Conflicting immutable materialization plan admission");
        });
    }

    private static void bind(PreparedStatement statement, MaterializationPlanAdmission value) throws SQLException {
        var owner = value.owner();
        byte[] scope = value.read().canonicalScope();
        int i = 1;
        statement.setObject(i++, value.attempt().value());
        statement.setString(i++, owner.executionId());
        statement.setString(i++, owner.ownerId());
        statement.setString(i++, owner.incarnation());
        statement.setLong(i++, owner.fencingToken());
        statement.setString(i++, value.strategyPlanSha256());
        statement.setString(i++, value.affectedMembershipSha256().orElse(null));
        statement.setString(i++, value.read().planSha256());
        statement.setBytes(i++, scope);
        statement.setString(i++, Sha256Digests.sha256Hex(scope));
        statement.setString(i++, value.sourceVectorHash());
        if (value.base().isPresent()) {
            var base = value.base().orElseThrow();
            statement.setLong(i++, base.publishedSnapshot());
            bindIdentity(statement, i, base.identity());
        } else {
            statement.setNull(i++, Types.BIGINT);
            statement.setNull(i, Types.VARCHAR);
            statement.setNull(i + 1, Types.OTHER);
            statement.setNull(i + 2, Types.VARCHAR);
            statement.setNull(i + 3, Types.VARCHAR);
        }
        i += 4;
        bindIdentity(statement, i, value.output().identity());
        statement.setString(i + 4, value.output().handleSha256());
        statement.setString(i + 5, value.output().authorizationSha256());
        i += 6;
        if (value.connectorInterval().isPresent()) {
            var interval = value.connectorInterval().orElseThrow();
            statement.setString(i++, interval.mode().name());
            statement.setString(i++, interval.changeSetSha256());
            statement.setString(i++, interval.proofSha256());
            statement.setString(i++, interval.strategyVersion());
            statement.setBoolean(i, interval.targetRead());
        } else {
            for (int j = 0; j < 4; j++) statement.setNull(i++, Types.VARCHAR);
            statement.setNull(i, Types.BOOLEAN);
        }
    }

    private static void bindIdentity(PreparedStatement statement, int i,
            MaterializationPlanAdmission.PhysicalIdentity identity) throws SQLException {
        statement.setString(i, identity.catalogSha256());
        statement.setObject(i + 1, identity.tableUuid());
        statement.setString(i + 2, identity.location());
        statement.setString(i + 3, identity.schemaSha256());
    }
}
