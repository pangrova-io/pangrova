package org.pangrova.persistence.generation.postgresql.job;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildStatus;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;

/** Reads and cancels already-existing generated jobs under the original tenant and subject authority. */
final class PostgresGeneratedValueJobControl {
    private static final int MAX_JOBS = 4096;
    private static final String SELECT = """
            SELECT j.job_id,a.target_column,j.source_snapshot,j.state,j.expected_pages,
                   j.completed_pages,j.updated_at
            FROM generated_value_artifacts a
            JOIN artifact_build_jobs j ON j.tenant_id=a.tenant_id AND j.artifact_id=a.artifact_id
                 AND j.source_id=a.source_id
            JOIN artifact_build_dispatch_specs d ON d.tenant_id=j.tenant_id AND d.job_id=j.job_id
            WHERE a.tenant_id=? AND a.catalog_name=? AND a.schema_name=? AND a.table_name=?
              AND a.source_id=? AND j.artifact_type=? AND d.principal=?
            """;
    private static final String STATUS = SELECT
            + " AND j.staging_generation=a.target_generation AND j.source_snapshot=a.target_source_snapshot"
            + " ORDER BY j.job_id LIMIT ?";
    private static final String CANCELLABLE = SELECT
            + " AND a.artifact_id=? AND j.state IN ('QUEUED','RUNNING','READY_TO_PUBLISH')"
            + " ORDER BY j.job_id LIMIT ?";

    private PostgresGeneratedValueJobControl() {}

    static List<GeneratedValueBuildStatus> status(Connection connection, GenerationTransactionAuthority authority,
            GeneratedValueMaintenanceTarget target) throws SQLException {
        AuthorizationTransactionGate.lockPublication(connection);
        var jobs = select(connection, target, Optional.empty());
        List<GeneratedValueBuildStatus> results = new ArrayList<>(jobs.size());
        for (var job : jobs) {
            requireOriginal(connection, authority, target, job.id());
            results.add(job.status());
        }
        return List.copyOf(results);
    }

    static int cancel(Connection connection, GenerationTransactionAuthority authority,
            GeneratedValueMaintenanceTarget target, String artifactId, Instant now) throws SQLException {
        AuthorizationTransactionGate.lockPublication(connection);
        var jobs = select(connection, target, Optional.of(artifactId));
        for (var job : jobs) {
            var original = requireOriginal(connection, authority, target, job.id());
            requireAlter(connection, authority, target, original);
        }
        int cancelled = 0;
        for (var job : jobs) {
            if (PostgresGenerationRevocation.cancel(connection, target.tenantId(), job.id(), null, now)) {
                cancelled++;
            }
        }
        return cancelled;
    }

    private static GenerationDispatchSpec requireOriginal(Connection connection,
            GenerationTransactionAuthority authority, GeneratedValueMaintenanceTarget target,
            String jobId) throws SQLException {
        var spec = authority.requireCurrent(connection, target.tenantId(), jobId);
        var table = table(target);
        if (!target.tenantId().equals(spec.tenantId()) || !target.principal().equals(spec.principal())
                || spec.authorizationScope().permissions().stream().noneMatch(permission ->
                        table.equals(permission.table()) && permission.privilege() == Privilege.SELECT)) {
            throw new AuthorizationDeniedException("Generated job differs from its original authenticated source");
        }
        return spec;
    }

    private static void requireAlter(Connection connection, GenerationTransactionAuthority authority,
            GeneratedValueMaintenanceTarget target, GenerationDispatchSpec original) throws SQLException {
        var table = table(target);
        // Reuse the compiler-observed exact original SELECT columns and transformations.
        // An actual current ALTER is required; the persisted write permission is not an ALTER grant.
        var permissions = new ArrayList<DeferredAuthorizationScope.TablePermission>(
                original.authorizationScope().permissions().stream().filter(permission ->
                        table.equals(permission.table()) && permission.privilege() == Privilege.SELECT).toList());
        permissions.add(new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.ALTER,
                AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty()));
        authority.requireCurrent(connection, target.tenantId(), target.principal(),
                new DeferredAuthorizationScope(permissions, Optional.empty()));
    }

    private static List<Job> select(Connection connection, GeneratedValueMaintenanceTarget target,
            Optional<String> artifactId) throws SQLException {
        try (var statement = connection.prepareStatement(artifactId.isPresent() ? CANCELLABLE : STATUS)) {
            int parameter = 1;
            statement.setString(parameter++, target.tenantId());
            statement.setString(parameter++, target.catalogName());
            statement.setString(parameter++, target.schemaName());
            statement.setString(parameter++, target.tableName());
            statement.setString(parameter++, table(target).toString());
            statement.setString(parameter++, GenerationOutputTypeIds.GENERATED_COLUMN_VALUES);
            statement.setString(parameter++, target.principal());
            if (artifactId.isPresent()) statement.setString(parameter++, artifactId.orElseThrow());
            statement.setInt(parameter, MAX_JOBS + 1);
            List<Job> result = new ArrayList<>();
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    result.add(new Job(rows.getString("job_id"), new GeneratedValueBuildStatus(
                            rows.getString("target_column"), rows.getString("source_snapshot"),
                            GenerationJobState.valueOf(rows.getString("state")), rows.getInt("expected_pages"),
                            rows.getInt("completed_pages"), getInstant(rows, "updated_at"))));
                }
            }
            if (result.size() > MAX_JOBS) {
                throw new IllegalStateException("Generated job maintenance cohort exceeds bound");
            }
            return List.copyOf(result);
        }
    }

    private static QualifiedTableName table(GeneratedValueMaintenanceTarget target) {
        return new QualifiedTableName(target.catalogName(), target.schemaName(), target.tableName());
    }

    private record Job(String id, GeneratedValueBuildStatus status) {}
}
