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
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Optional;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Existing V121 owner ledger, with the independent V338 generated-value identity. */
@Internal
public final class GeneratedValueSnapshotPinLedger {
    private static final String COLUMNS = "tenant_id,pin_owner,generated_artifact_id,generated_generation,"
            + "generated_identity,source_id,source_snapshot,principal,authorization_scope_bytes,state,job_id,"
            + "created_at";
    private static final String SELECT = "SELECT " + COLUMNS + " FROM artifact_snapshot_pins "
            + "WHERE owner_kind='GENERATED_VALUE' AND tenant_id=? AND ";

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

    public static Optional<GeneratedValueSnapshotPin> findForJob(Connection connection, String tenant, String job)
            throws SQLException {
        return select(connection, SELECT + "job_id=?", tenant, job);
    }

    private static Optional<GeneratedValueSnapshotPin> find(Connection connection, String tenant, String owner,
            boolean lock) throws SQLException {
        return select(connection, SELECT + "pin_owner=?" + (lock ? " FOR UPDATE" : ""), tenant, owner);
    }

    private static Optional<GeneratedValueSnapshotPin> select(Connection connection, String sql, String tenant,
            String key) throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            statement.setString(1, tenant);
            statement.setString(2, key);
            try (var result = statement.executeQuery()) {
                return result.next() ? Optional.of(map(result)) : Optional.empty();
            }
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
