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
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Controls existing generated jobs under the original tenant and subject authority. */
final class PostgresGeneratedValueJobControl {
    private static final int MAX_JOBS = 4096;
    private static final String COLUMN_CANCEL = "CANCEL BACKFILL";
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
    private static final String CURRENT = SELECT
            + " AND j.staging_generation=a.target_generation AND j.source_snapshot=a.target_source_snapshot";
    private static final String STATUS = CURRENT + " ORDER BY j.job_id LIMIT ?";
    private static final String RESUME = CURRENT + " AND a.artifact_id=? ORDER BY j.job_id LIMIT ? FOR UPDATE OF a,j";
    private static final String CANCELLABLE = SELECT
            + " AND a.artifact_id=? AND j.state IN ('QUEUED','RUNNING','READY_TO_PUBLISH')"
            + " ORDER BY j.job_id LIMIT ?";

    private PostgresGeneratedValueJobControl() {}

    static List<GeneratedValueBuildStatus> status(Connection connection, GenerationTransactionAuthority authority,
            GeneratedValueMaintenanceTarget target) throws SQLException {
        AuthorizationTransactionGate.lockPublication(connection);
        var jobs = select(connection, target, STATUS, Optional.empty());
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
        var jobs = select(connection, target, CANCELLABLE, Optional.of(artifactId));
        for (var job : jobs) {
            var original = requireOriginal(connection, authority, target, job.id());
            requireAlter(connection, authority, target, original);
        }
        int cancelled = 0;
        for (var job : jobs) {
            if (PostgresGenerationRevocation.cancel(connection, target.tenantId(), job.id(), COLUMN_CANCEL, now)) {
                cancelled++;
            }
        }
        return cancelled;
    }

    static int resume(Connection connection, GenerationTransactionAuthority authority,
            GeneratedValueMaintenanceTarget target, String artifactId, Instant now) throws SQLException {
        AuthorizationTransactionGate.lockPublication(connection);
        var jobs = select(connection, target, RESUME, Optional.of(artifactId));
        if (jobs.size() != 1) {
            throw new AuthorizationDeniedException("No unique owned generated target for this column");
        }
        var job = jobs.get(0);
        var original = requireOriginal(connection, authority, target, job.id());
        requireAlter(connection, authority, target, original);
        return switch (job.status().state()) {
            case QUEUED, RUNNING, READY_TO_PUBLISH, PUBLISHED -> 0;
            case FAILED -> throw new IllegalStateException("Failed generation requires a new committed source");
            case CANCELLED -> resumeCancelled(connection, target.tenantId(), job, now);
        };
    }

    private static int resumeCancelled(Connection connection, String tenant, Job job, Instant now)
            throws SQLException {
        var status = job.status();
        // Serialize against release of the format's hold. Empty generations have no physical source objects.
        if (status.expectedPages() > 0) {
            try (var pin = connection.prepareStatement("""
                    SELECT p.pin_owner FROM artifact_snapshot_pins p
                    JOIN artifact_build_jobs j ON j.tenant_id=p.tenant_id AND j.job_id=p.job_id
                    WHERE p.tenant_id=? AND p.job_id=? AND p.owner_kind='GENERATED_VALUE'
                      AND p.state='PINNED' AND p.generated_artifact_id=j.artifact_id
                      AND p.generated_generation=j.staging_generation AND p.source_id=j.source_id
                      AND p.source_snapshot=j.source_snapshot FOR UPDATE OF p
                    """)) {
                pin.setString(1, tenant);
                pin.setString(2, job.id());
                try (var rows = pin.executeQuery()) {
                    if (!rows.next() || rows.next()) {
                        throw new IllegalStateException("Backfill no longer owns its original snapshot");
                    }
                }
            }
        }
        // Never clear the attempt counter or fencing token. A late report cannot match the next lease.
        try (var pages = connection.prepareStatement("""
                UPDATE artifact_build_pages SET state='PENDING',updated_at=?
                WHERE tenant_id=? AND job_id=? AND state='CANCELLED' AND attempt_id < max_attempts - 1
                """)) {
            setInstant(pages, 1, now);
            pages.setString(2, tenant);
            pages.setString(3, job.id());
            if (pages.executeUpdate() != status.expectedPages() - status.completedPages()) {
                throw new IllegalStateException("Cancelled page inventory is incomplete or out of attempts");
            }
        }
        try (var update = connection.prepareStatement("""
                UPDATE artifact_build_jobs j SET state=CASE WHEN expected_pages=completed_pages
                    THEN 'READY_TO_PUBLISH' ELSE 'QUEUED' END, failure_reason=NULL, updated_at=?
                WHERE j.tenant_id=? AND j.job_id=? AND state='CANCELLED' AND failure_reason=?
                  AND NOT EXISTS (SELECT 1 FROM artifact_execution_routes r JOIN execution_anchor a
                      ON a.execution_id=r.execution_id WHERE r.tenant_id=j.tenant_id AND r.job_id=j.job_id)
                """)) {
            setInstant(update, 1, now);
            update.setString(2, tenant);
            update.setString(3, job.id());
            update.setString(4, COLUMN_CANCEL);
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Backfill requires a drained, explicitly cancelled column");
            }
        }
        return 1;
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
            String sql, Optional<String> artifactId) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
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
