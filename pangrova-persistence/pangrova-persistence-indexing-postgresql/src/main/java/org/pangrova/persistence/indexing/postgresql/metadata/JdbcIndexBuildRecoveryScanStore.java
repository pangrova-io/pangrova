package org.pangrova.persistence.indexing.postgresql.metadata;

import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import org.pangrova.persistence.indexing.api.metadata.IndexBuildGenerations.IndexBuildCandidate;
import org.pangrova.persistence.indexing.api.metadata.IndexBuildGenerations.IndexBuildRecoveryCursor;
import org.pangrova.persistence.indexing.api.metadata.IndexBuildGenerations.IndexBuildRecoveryPage;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static org.pangrova.persistence.indexing.postgresql.metadata.IndexMetadataMapper.mapDescriptor;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.canonicalInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Read-only recovery observations; descriptor and claim fences own every mutation. */
final class JdbcIndexBuildRecoveryScanStore extends JdbcIndexMetadataStoreBase {

    private static final String RECOVERY_CANDIDATES = """
            SELECT d.*, COALESCE(b.generation,d.generation) AS recovery_generation,
                   COALESCE(b.state,'BUILDING') AS recovery_state,
                   COALESCE(b.updated_at,d.updated_at) AS recovery_updated_at,
                   c.heartbeat_at AS claim_heartbeat_at
            FROM index_descriptors d
            LEFT JOIN index_generation_builds b ON b.index_id=d.index_id AND (
                (d.state='BUILDING' AND b.generation=d.generation) OR
                (d.state='READY' AND b.generation=d.generation+1) OR
                (d.state='STALE' AND (b.generation=d.generation+1 OR
                    (b.generation=d.generation AND b.state='FAILED'))))
            LEFT JOIN index_build_claims c ON c.index_id=d.index_id
                AND c.generation=COALESCE(b.generation,d.generation)
            WHERE d.state IN ('BUILDING','READY','STALE')
              AND (d.state='BUILDING' OR b.state IN ('BUILDING','FAILED'))
            """;
    private static final String SCALAR_RECOVERY = RECOVERY_CANDIDATES + """
              AND d.index_type = ANY (?)
              AND COALESCE(b.updated_at,d.updated_at) < ?
              AND (c.heartbeat_at IS NULL OR c.heartbeat_at < ?)
            """;
    private static final String RECOVERY_ORDER = " ORDER BY d.index_id,recovery_generation LIMIT ?";
    private static final String FIRST_SCALAR_RECOVERY_PAGE = SCALAR_RECOVERY + RECOVERY_ORDER;
    private static final String NEXT_SCALAR_RECOVERY_PAGE = SCALAR_RECOVERY + """
              AND d.index_id >= ?
              AND (d.index_id,COALESCE(b.generation,d.generation)) > (?,?)
            """ + RECOVERY_ORDER;
    private static final List<String> SCALAR_INDEX_TYPES = Arrays.stream(IndexType.values())
            .filter(type -> !type.requiresNativeArtifact()).map(Enum::name).toList();

    JdbcIndexBuildRecoveryScanStore(DataSource dataSource) {
        super(dataSource);
    }

    List<IndexBuildCandidate> findIndexBuildRecoveryCandidates() {
        return executeQuery(RECOVERY_CANDIDATES + " ORDER BY recovery_updated_at,d.index_id",
                statement -> { }, JdbcIndexBuildRecoveryScanStore::mapRecoveryCandidates);
    }

    IndexBuildRecoveryPage loadScalarBuildRecoveryPage(
            Instant cutoff, IndexBuildRecoveryCursor after, int limit) {
        Objects.requireNonNull(cutoff, "cutoff");
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        // Database timestamps lie on the microsecond grid. Strictly earlier
        // than a sub-microsecond cutoff includes its preceding grid point.
        Instant canonical = canonicalInstant(cutoff);
        Instant exclusive = canonical.equals(cutoff) ? canonical : canonical.plusNanos(1_000);
        String sql = after == null ? FIRST_SCALAR_RECOVERY_PAGE : NEXT_SCALAR_RECOVERY_PAGE;
        try (Connection connection = dataSource().getConnection();
             JdbcArraySelection types = JdbcArraySelection.create(connection, SCALAR_INDEX_TYPES);
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setArray(1, types.array());
            setInstant(statement, 2, exclusive);
            // Legacy claims store TIMESTAMP WITHOUT TIME ZONE; the existing
            // JDBC read interprets that wall clock using the JVM default zone.
            // Never let the database session zone choose that interpretation.
            statement.setObject(3, wallHeartbeatUpper(exclusive, ZoneId.systemDefault()));
            int parameter = 4;
            if (after != null) {
                statement.setString(parameter++, after.indexId());
                statement.setString(parameter++, after.indexId());
                statement.setInt(parameter++, after.generation());
            }
            statement.setInt(parameter, limit);
            try (ResultSet rows = statement.executeQuery()) {
                List<IndexBuildCandidate> observed = mapRecoveryCandidates(rows);
                if (observed.isEmpty()) {
                    return new IndexBuildRecoveryPage(List.of(), null, true);
                }
                var last = observed.get(observed.size() - 1);
                var position = new IndexBuildRecoveryCursor(last.descriptor().indexId(), last.generation());
                return new IndexBuildRecoveryPage(observed.stream()
                        .filter(candidate -> candidate.lastActivityAt().isBefore(cutoff)).toList(),
                        position, observed.size() < limit);
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Failed to read bounded scalar index build recovery page", failure);
        }
    }

    /**
     * Conservative local-time upper bound for a heartbeat before this instant.
     * At a backwards clock transition, an older instant can have a later
     * wall-clock value than the cutoff. Include the previous offset's upper
     * wall-time limit as well. The exact legacy JDBC Instant and the
     * transactional claim fence still make the final recovery decision.
     */
    static LocalDateTime wallHeartbeatUpper(Instant exclusive, ZoneId zone) {
        LocalDateTime upper = LocalDateTime.ofInstant(exclusive, zone);
        long maximumOffsetDifference =
                (long) ZoneOffset.MAX.getTotalSeconds() - ZoneOffset.MIN.getTotalSeconds();
        Instant earliest = exclusive.minusSeconds(maximumOffsetDifference);
        var rules = zone.getRules();
        var transition = rules.previousTransition(exclusive.plusNanos(1));
        while (transition != null && !transition.getInstant().isBefore(earliest)) {
            if (transition.isOverlap() && transition.getDateTimeBefore().isAfter(upper)) {
                upper = transition.getDateTimeBefore();
            }
            transition = rules.previousTransition(transition.getInstant());
        }
        return upper;
    }

    private static List<IndexBuildCandidate> mapRecoveryCandidates(ResultSet rows) throws SQLException {
        List<IndexBuildCandidate> candidates = new ArrayList<>();
        while (rows.next()) {
            candidates.add(new IndexBuildCandidate(mapDescriptor(rows),
                    rows.getInt("recovery_generation"), rows.getString("recovery_state"),
                    getInstant(rows, "recovery_updated_at"),
                    rows.getTimestamp("claim_heartbeat_at") == null ? null
                            : rows.getTimestamp("claim_heartbeat_at").toInstant()));
        }
        return List.copyOf(candidates);
    }

}
