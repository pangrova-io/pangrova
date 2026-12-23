package org.pangrova.persistence.generation.postgresql.job;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmission;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin.Reservation;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Optional;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Existing V121 owner ledger, with the independent V338 generated-value identity. */
@Internal
public final class GeneratedValueSnapshotPinLedger {
    private static final String COLUMNS = "p.tenant_id,p.pin_owner,p.generated_artifact_id,p.generated_generation,"
            + "p.generated_identity,p.source_id,p.source_snapshot,p.principal,p.authorization_scope_bytes,"
            + "p.state,p.job_id,p.created_at";
    private static final String SELECT = "SELECT " + COLUMNS + " FROM artifact_snapshot_pins p "
            + "WHERE p.owner_kind='GENERATED_VALUE' AND p.tenant_id=? AND ";
    private static final String SELECT_JOB = SELECT + "p.job_id=?";
    private static final String SELECT_OWNER = SELECT + "p.pin_owner=?";
    private static final String LOCK_OWNER = SELECT_OWNER + " FOR UPDATE";

    private static final String CLEANUP = """
            FROM artifact_snapshot_pins p JOIN artifact_build_jobs j
              ON j.tenant_id=p.tenant_id AND j.job_id=p.job_id
            WHERE p.owner_kind='GENERATED_VALUE' AND p.state IN ('PINNED','RELEASING')
              AND j.state IN ('FAILED','CANCELLED') AND j.updated_at<=?
              AND (p.cleanup_retry_at IS NULL OR p.cleanup_retry_at<=?)
              AND NOT EXISTS (SELECT 1 FROM artifact_snapshot_pin_references r
                  WHERE r.tenant_id=p.tenant_id AND r.pin_owner=p.pin_owner)
              AND NOT EXISTS (SELECT 1 FROM artifact_execution_routes r JOIN execution_anchor a
                    ON a.execution_id=r.execution_id
                  WHERE r.tenant_id=p.tenant_id AND r.job_id=p.job_id)
            """;
    private static final java.time.Duration CLEANUP_RETRY = java.time.Duration.ofMinutes(15);

    private GeneratedValueSnapshotPinLedger() {}

    /** Caller has locked and reauthorized the actual COMMITTED original write. */
    public static GeneratedValueSnapshotPin reserve(Connection connection, Reservation request) throws SQLException {
        if (GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT.equals(request.sourceSnapshot())) {
            throw new IllegalArgumentException("An exact empty source must not allocate a physical snapshot hold");
        }
        try (var statement = connection.prepareStatement("""
                INSERT INTO artifact_snapshot_pins
                    (tenant_id,pin_owner,owner_kind,generated_artifact_id,generated_generation,generated_identity,
                     source_id,source_snapshot,principal,authorization_scope_bytes,state,created_at,updated_at)
                VALUES (?,?,'GENERATED_VALUE',?,?,CAST(? AS jsonb),?,?,?,?,'INTENDED',?,?)
                ON CONFLICT DO NOTHING
                """)) {
            int parameter = 1;
            statement.setString(parameter++, request.tenantId());
            statement.setString(parameter++, request.pinOwner());
            statement.setString(parameter++, request.artifactId());
            statement.setString(parameter++, request.generation());
            statement.setString(parameter++, CanonicalJsonMapper.writeValueAsStringUnchecked(request.source()));
            statement.setString(parameter++, request.sourceId());
            statement.setString(parameter++, request.sourceSnapshot());
            statement.setString(parameter++, request.authority().principal());
            statement.setBytes(parameter++, DeferredAuthorizationScopeCodec.encode(
                    request.authority().authorizationScope()));
            setInstant(statement, parameter++, request.createdAt());
            setInstant(statement, parameter, request.createdAt());
            statement.executeUpdate();
        }
        return requireCurrent(connection, request);
    }

    private static GeneratedValueSnapshotPin requireCurrent(Connection connection, Reservation request)
            throws SQLException {
        var existing = find(connection, request.tenantId(), request.pinOwner(), true)
                .orElseThrow(() -> new IllegalStateException("Generated snapshot intent was not persisted"));
        if (!existing.reservation().sameGeneration(request)
                || (existing.state() != SnapshotPinState.INTENDED && existing.state() != SnapshotPinState.PINNED)
                || (!existing.reservation().sameOrigin(request)
                    && (existing.state() != SnapshotPinState.PINNED || existing.jobId() == null))) {
            throw new IllegalStateException("Generated snapshot owner differs from its original source or generation");
        }
        if (existing.jobId() != null) {
            try (var statement = connection.prepareStatement("SELECT state FROM artifact_build_jobs "
                    + "WHERE tenant_id=? AND job_id=?")) {
                statement.setString(1, request.tenantId());
                statement.setString(2, existing.jobId());
                try (var result = statement.executeQuery()) {
                    if (!result.next() || "FAILED".equals(result.getString(1))
                            || "CANCELLED".equals(result.getString(1))) {
                        throw new IllegalStateException("Existing generated generation has no live or published graph");
                    }
                }
            }
        }
        return existing;
    }

    /** An already acknowledged original write may only reopen an established exact bound generation. */
    public static GeneratedValueSnapshotPin requireBound(Connection connection, Reservation request)
            throws SQLException {
        var existing = requireCurrent(connection, request);
        if (existing.state() != SnapshotPinState.PINNED || existing.jobId() == null) {
            throw new IllegalStateException("Acknowledged generated source has no original bound hold");
        }
        return existing;
    }

    /** Called only after the exact connector hold and selected source have been validated. */
    public static GeneratedValueSnapshotPin markPinned(Connection connection, Reservation request, Instant now)
            throws SQLException {
        var existing = requireCurrent(connection, request);
        if (existing.state() == SnapshotPinState.PINNED) {
            return existing;
        }
        try (var statement = connection.prepareStatement("UPDATE artifact_snapshot_pins "
                + "SET state='PINNED',pinned_at=?,updated_at=? "
                + "WHERE owner_kind='GENERATED_VALUE' AND tenant_id=? AND pin_owner=? "
                + "AND state='INTENDED' AND job_id IS NULL")) {
            setInstant(statement, 1, now);
            setInstant(statement, 2, now);
            statement.setString(3, request.tenantId());
            statement.setString(4, request.pinOwner());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Generated snapshot intent no longer owns its physical hold");
            }
        }
        return requireCurrent(connection, request);
    }

    /** Binds only this exact original PINNED generation in the same graph + descriptor + ACK transaction. */
    public static void bind(Connection connection, GeneratedValueBuildSubmission build) throws SQLException {
        var request = build.snapshot();
        GenerationJob job = build.job();
        if (!job.dependencySet().equals(GenerationDependencySet.nativeSourceSnapshot(
                request.sourceId(), request.sourceSnapshot(), request.source().proof()))) {
            throw new IllegalArgumentException("Generated graph lacks its exact selected source dependency");
        }
        if (GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT.equals(request.sourceSnapshot())) {
            if (!build.pages().isEmpty() || job.expectedPages() != 0 || job.emptyPartitionPolicy()
                    != org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS) {
                throw new IllegalStateException("Empty generated source must have no physical pages");
            }
            return;
        }
        var existing = requireCurrent(connection, request);
        if (existing.state() != SnapshotPinState.PINNED
                || (existing.jobId() != null && !existing.jobId().equals(job.jobId()))) {
            throw new IllegalStateException("Generated graph requires its actual PINNED source owner");
        }
        try (var statement = connection.prepareStatement("UPDATE artifact_snapshot_pins SET job_id=?,updated_at=? "
                + "WHERE owner_kind='GENERATED_VALUE' AND tenant_id=? AND pin_owner=? AND state='PINNED' "
                + "AND (job_id IS NULL OR job_id=?)")) {
            statement.setString(1, job.jobId());
            setInstant(statement, 2, Instant.now());
            statement.setString(3, job.tenantId());
            statement.setString(4, request.pinOwner());
            statement.setString(5, job.jobId());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Generated graph lost its original pinned owner");
            }
        }
    }

    /** Retains an original published sidecar under the already authorized durable export transaction. */
    static void retainForDurableExport(Connection connection,
            org.pangrova.generation.api.publication.GenerationManifest manifest,
            org.pangrova.generation.api.job.GenerationDispatchSpec consumer,
            String catalogDeploymentSha256, String executionId) throws SQLException {
        String target = originalPublishedTarget(connection, manifest);
        var selected = consumer.authorizationScope().permissions().stream().filter(permission ->
                permission.privilege() == org.pangrova.security.api.enums.Privilege.SELECT
                        && permission.table().toString().equals(manifest.sourceId())
                        && permission.readMode()
                                == org.pangrova.security.api.enums.AuthorizedReadMode.SECURITY_TRANSFORMED
                        && permission.columns().contains(target)).toList();
        if (selected.size() != 1) {
            throw new IllegalStateException("Durable generated export lacks the exact authorized target column");
        }
        var proof = manifest.dependencySet().nativeSourceIdentity(manifest.sourceId(), manifest.sourceSnapshot())
                .orElseThrow(() -> new IllegalStateException("Durable generated export lacks original source proof"));
        retainForExecution(connection, manifest.tenantId(), manifest.jobId(), manifest.artifactId(),
                manifest.generation(), manifest.sourceId(), manifest.sourceSnapshot(), catalogDeploymentSha256,
                proof, executionId);
    }

    private static String originalPublishedTarget(Connection connection,
            org.pangrova.generation.api.publication.GenerationManifest manifest) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT target_column FROM generated_value_generation_manifests
                WHERE tenant_id=? AND artifact_id=? AND generation=? AND source_id=? AND source_snapshot=?
                  AND manifest_sha256=? AND object_count=? AND row_count=? AND total_bytes=?
                  AND state IN ('ACTIVE','RETIRED')
                """)) {
            int parameter = 1;
            statement.setString(parameter++, manifest.tenantId());
            statement.setString(parameter++, manifest.artifactId());
            statement.setString(parameter++, manifest.generation());
            statement.setString(parameter++, manifest.sourceId());
            statement.setString(parameter++, manifest.sourceSnapshot());
            statement.setString(parameter++, manifest.manifestSha256());
            statement.setLong(parameter++, manifest.objectCount());
            statement.setLong(parameter++, manifest.rowCount());
            statement.setLong(parameter, manifest.totalBytes());
            try (var row = statement.executeQuery()) {
                if (!row.next()) {
                    throw new IllegalStateException("Durable generated export lacks its original published target");
                }
                String target = row.getString("target_column");
                if (target == null || target.isBlank() || row.next()) {
                    throw new IllegalStateException("Durable generated export target is not exact");
                }
                return target;
            }
        }
    }

    /** Borrows the original immutable generated generation, including legitimate published history. */
    public static void retainForExecution(Connection connection, String tenantId, String jobId, String artifactId,
            String generation, String sourceId, String sourceSnapshot, String catalogDeploymentSha256,
            GenerationDependencySet.NativeSourceIdentity expected, String executionId) throws SQLException {
        GeneratedValueSnapshotPin held;
        try (var statement = connection.prepareStatement(SELECT_JOB + " FOR UPDATE")) {
            statement.setString(1, tenantId);
            statement.setString(2, jobId);
            try (var row = statement.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Generated read has no original source hold");
                held = map(row);
            }
        }
        var original = held.reservation();
        if (held.state() != SnapshotPinState.PINNED || !jobId.equals(held.jobId())
                || !artifactId.equals(original.artifactId()) || !generation.equals(original.generation())
                || !sourceId.equals(original.sourceId()) || !sourceSnapshot.equals(original.sourceSnapshot())
                || !expected.equals(original.source().proof())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(catalogDeploymentSha256,
                        original.source().catalogDeploymentSha256())) {
            throw new IllegalStateException("Generated read differs from its original fixed source hold");
        }
        try (var statement = connection.prepareStatement("""
                SELECT 1 FROM artifact_build_jobs j JOIN execution_anchor a ON a.execution_id=?
                WHERE a.expires_at>CURRENT_TIMESTAMP AND j.tenant_id=? AND j.job_id=?
                  AND j.artifact_id=? AND j.staging_generation=?
                  AND j.source_id=? AND j.source_snapshot=? AND j.state='PUBLISHED'
                  AND j.artifact_type='GENERATED_COLUMN_VALUES'
                """)) {
            int parameter = 1;
            statement.setString(parameter++, executionId);
            statement.setString(parameter++, tenantId);
            statement.setString(parameter++, jobId);
            statement.setString(parameter++, artifactId);
            statement.setString(parameter++, generation);
            statement.setString(parameter++, sourceId);
            statement.setString(parameter, sourceSnapshot);
            try (var row = statement.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Generated read lacks its original live execution");
            }
        }
        try (var statement = connection.prepareStatement("INSERT INTO artifact_snapshot_pin_references "
                + "(tenant_id,pin_owner,execution_id) VALUES (?,?,?) ON CONFLICT DO NOTHING")) {
            statement.setString(1, tenantId);
            statement.setString(2, original.pinOwner());
            statement.setString(3, executionId);
            statement.executeUpdate();
        }
    }

    /** Bounded original terminal generation maintenance; PUBLISHED/RETIRED history is never eligible. */
    public static java.util.List<GeneratedValueSnapshotPin> cleanupCandidates(Connection connection,
            int limit, Instant cutoff, Instant now) throws SQLException {
        if (limit <= 0 || limit > 100) throw new IllegalArgumentException("Invalid generated cleanup bound");
        var result = new java.util.ArrayList<GeneratedValueSnapshotPin>();
        try (var statement = connection.prepareStatement("SELECT " + COLUMNS + " " + CLEANUP
                + " ORDER BY COALESCE(p.cleanup_retry_at,p.created_at),p.tenant_id,p.pin_owner LIMIT ?")) {
            setInstant(statement, 1, cutoff);
            setInstant(statement, 2, now);
            statement.setInt(3, limit);
            try (var row = statement.executeQuery()) {
                while (row.next()) result.add(map(row));
            }
        }
        return java.util.List.copyOf(result);
    }

    /** Rechecks current no-reader/no-execution eligibility under the original owner row lock. */
    public static Optional<GeneratedValueSnapshotPin> claimCleanup(Connection connection,
            String tenantId, String pinOwner, Instant cutoff, Instant now) throws SQLException {
        if (find(connection, tenantId, pinOwner, true).isEmpty()) return Optional.empty();
        try (var statement = connection.prepareStatement("SELECT 1 " + CLEANUP
                + " AND p.tenant_id=? AND p.pin_owner=?")) {
            setInstant(statement, 1, cutoff);
            setInstant(statement, 2, now);
            statement.setString(3, tenantId);
            statement.setString(4, pinOwner);
            try (var row = statement.executeQuery()) {
                if (!row.next()) return Optional.empty();
            }
        }
        try (var statement = connection.prepareStatement("UPDATE artifact_snapshot_pins "
                + "SET state='RELEASING',updated_at=?,cleanup_retry_at=? "
                + "WHERE owner_kind='GENERATED_VALUE' AND tenant_id=? AND pin_owner=? "
                + "AND state IN ('PINNED','RELEASING')")) {
            setInstant(statement, 1, now);
            setInstant(statement, 2, now.plus(CLEANUP_RETRY));
            statement.setString(3, tenantId);
            statement.setString(4, pinOwner);
            if (statement.executeUpdate() != 1) return Optional.empty();
        }
        return find(connection, tenantId, pinOwner, false);
    }

    /** Finalizes only the original claimed source release; uncertain provider results remain RELEASING. */
    public static boolean markReleased(Connection connection, String tenantId, String pinOwner, Instant now)
            throws SQLException {
        try (var statement = connection.prepareStatement("UPDATE artifact_snapshot_pins "
                + "SET state='RELEASED',released_at=COALESCE(released_at,?),updated_at=? "
                + "WHERE owner_kind='GENERATED_VALUE' AND tenant_id=? AND pin_owner=? "
                + "AND state='RELEASING'")) {
            setInstant(statement, 1, now);
            setInstant(statement, 2, now);
            statement.setString(3, tenantId);
            statement.setString(4, pinOwner);
            statement.executeUpdate();
        }
        return find(connection, tenantId, pinOwner, true)
                .map(held -> held.state() == SnapshotPinState.RELEASED).orElse(false);
    }

    public static Optional<GeneratedValueSnapshotPin> findForJob(Connection connection, String tenant, String job)
            throws SQLException {
        try (var statement = connection.prepareStatement(SELECT_JOB)) {
            return readOne(statement, tenant, job);
        }
    }

    private static Optional<GeneratedValueSnapshotPin> find(Connection connection, String tenant, String owner,
            boolean lock) throws SQLException {
        try (var statement = lock
                ? connection.prepareStatement(LOCK_OWNER)
                : connection.prepareStatement(SELECT_OWNER)) {
            return readOne(statement, tenant, owner);
        }
    }

    private static Optional<GeneratedValueSnapshotPin> readOne(PreparedStatement statement, String tenant, String key)
            throws SQLException {
        statement.setString(1, tenant);
        statement.setString(2, key);
        try (var result = statement.executeQuery()) {
            return result.next() ? Optional.of(map(result)) : Optional.empty();
        }
    }

    private static GeneratedValueSnapshotPin map(ResultSet row) throws SQLException {
        String tenant = row.getString("tenant_id");
        var source = CanonicalJsonMapper.readValueUnchecked(row.getString("generated_identity"),
                GeneratedValueSnapshotPin.Source.class);
        var authority = new GenerationSubmissionAuthority(tenant, row.getString("principal"),
                DeferredAuthorizationScopeCodec.decode(row.getBytes("authorization_scope_bytes")));
        var request = new Reservation(tenant, row.getString("generated_artifact_id"),
                row.getString("generated_generation"), row.getString("source_id"), row.getString("source_snapshot"),
                source, authority, row.getTimestamp("created_at").toInstant());
        if (!request.pinOwner().equals(row.getString("pin_owner"))) {
            throw new IllegalStateException("Generated durable pin identity differs from its original generation");
        }
        return new GeneratedValueSnapshotPin(request, SnapshotPinState.valueOf(row.getString("state")),
                row.getString("job_id"));
    }
}
