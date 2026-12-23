package org.pangrova.persistence.indexing.postgresql.metadata;

import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredPublication;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeOutputCursor;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeOutputAbsence;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredOutput;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Records exact provider evidence under one original retirement owner; grants no provider access. */
final class JdbcNativeIndexRetiredOutputs {
    static final int MAX_PAGE_SIZE = 256;
    private static final Duration RETRY_WINDOW = Duration.ofMinutes(1);

    private static final String RETIRED_COHORT = """
            FROM index_generation_manifests m
            JOIN index_descriptors d ON d.index_id=m.index_id
            JOIN artifact_snapshot_pins p ON p.index_id=m.index_id AND p.generation=m.generation
                AND p.tenant_id=d.tenant_id AND p.source_id=m.source_id AND p.source_snapshot=m.source_snapshot
            JOIN artifact_build_jobs j ON j.tenant_id=p.tenant_id AND j.job_id=p.job_id
                AND j.artifact_id=m.index_id AND j.staging_generation=m.generation::text
                AND j.source_id=m.source_id AND j.source_snapshot=m.source_snapshot
                AND j.artifact_type=m.artifact_type AND j.manifest_sha256=m.manifest_sha256
                AND j.format_id=m.format_id AND j.format_major=m.format_major AND j.format_minor=m.format_minor
                AND j.schema_sha256=m.schema_sha256 AND j.writer_build_id=m.writer_build_id
                AND j.published_object_count=m.object_count AND j.published_row_count=m.row_count
                AND j.published_total_bytes=m.total_bytes
            WHERE m.state='RETIRED' AND m.retired_at IS NOT NULL
                AND p.owner_kind='INDEX' AND p.state='PINNED'
                AND NOT EXISTS (SELECT 1 FROM artifact_snapshot_pin_references r
                    WHERE r.tenant_id=p.tenant_id AND r.pin_owner=p.pin_owner)
                AND j.state='PUBLISHED' AND j.published_at IS NOT NULL
                AND j.expected_pages=j.completed_pages AND j.artifact_type IN ('TEXT_INDEX','VECTOR_INDEX')
            """;

    private static final String PUBLICATION = "SELECT 1 " + RETIRED_COHORT + """
                AND d.tenant_id=? AND m.index_id=? AND m.generation=? AND p.pin_owner=? AND j.job_id=?
                AND m.source_id=? AND m.source_snapshot=? AND m.manifest_sha256=?
            """;

    private static final String POLL = """
            SELECT d.tenant_id,m.index_id,m.generation,p.pin_owner,j.job_id,
                   m.source_id,m.source_snapshot,m.manifest_sha256
            """ + RETIRED_COHORT + """
                AND d.tenant_id=? AND m.retired_at < ?
                AND j.native_index_reclaimed_at IS NULL AND m.object_count>0
                AND (p.cleanup_retry_at IS NULL OR p.cleanup_retry_at<=CURRENT_TIMESTAMP)
                AND EXISTS (SELECT 1 FROM artifact_build_outputs o
                    WHERE o.tenant_id=j.tenant_id AND o.job_id=j.job_id)
                AND NOT EXISTS (SELECT 1 FROM artifact_build_outputs o
                    WHERE o.tenant_id=j.tenant_id AND o.job_id=j.job_id AND o.exact_revision_version IS NULL)
            ORDER BY COALESCE(p.cleanup_retry_at,m.retired_at),d.tenant_id,m.index_id,m.generation
            LIMIT ?
            """;

    private static final String OUTPUTS = """
            SELECT page_id,object_id,opaque_uri,checksum_sha256,size_bytes,exact_revision_provider,
                   exact_revision_scope_sha256,exact_revision_key,exact_revision_version
            FROM artifact_build_outputs
            WHERE tenant_id=? AND job_id=?
            """;

    private static final String OUTPUT_PAGE_ORDER = " ORDER BY page_id,object_id LIMIT ?";
    private static final String OUTPUT_PAGE_CURSOR = " AND (page_id,object_id) > (?,?)";
    private static final String PENDING_OUTPUTS = OUTPUTS + " AND native_index_reclaimed_at IS NULL";
    private static final String OUTPUT_PAGE = OUTPUTS + OUTPUT_PAGE_ORDER;
    private static final String OUTPUT_PAGE_AFTER = OUTPUTS + OUTPUT_PAGE_CURSOR + OUTPUT_PAGE_ORDER;
    private static final String PENDING_OUTPUT_PAGE = PENDING_OUTPUTS + OUTPUT_PAGE_ORDER;

    private static final String FULL_OUTPUT_IDENTITY = """
            WHERE tenant_id=? AND job_id=? AND page_id=? AND object_id=? AND opaque_uri=?
                AND checksum_sha256=? AND size_bytes=? AND exact_revision_provider=?
                AND exact_revision_scope_sha256=? AND exact_revision_key=? AND exact_revision_version=?
            """;

    private JdbcNativeIndexRetiredOutputs() {}

    static List<NativeRetiredPublication> poll(Connection connection, String tenantId, Instant cutoff, int limit)
            throws SQLException {
        if (tenantId == null || tenantId.isBlank() || limit < 1 || limit > MAX_PAGE_SIZE) {
            throw new IllegalArgumentException("Native retirement discovery requires a bounded page");
        }
        try (var query = connection.prepareStatement(POLL)) {
            query.setString(1, tenantId);
            org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant(query, 2, cutoff);
            query.setInt(3, limit);
            var found = new ArrayList<NativeRetiredPublication>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    found.add(new NativeRetiredPublication(rows.getString(1), rows.getString(2), rows.getInt(3),
                            rows.getString(4), rows.getString(5), rows.getString(6), rows.getString(7),
                            rows.getString(8)));
                }
            }
            return List.copyOf(found);
        }
    }


    /**
     * Return an empty optional for an unbound publication, not an empty page.
     * An empty page only means there are no later rows for the matching identity.
     * The caller must separately obtain and maintain execution authority, prove
     * references have drained, and validate the provider scope before any I/O.
     */
    static Optional<List<NativeRetiredOutput>> readPage(
            Connection connection, NativeRetiredPublication publication, Optional<NativeOutputCursor> after,
            int maxRows) throws SQLException {
        return readPage(connection, publication, after, maxRows, false);
    }

    static boolean reserveAttempt(Connection connection, NativeRetiredPublication publication,
            Runnable requireCurrent) throws SQLException {
        requireCurrent.run();
        if (connection.getAutoCommit()
                || connection.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalArgumentException("Native retirement requires a current owner transaction");
        }
        if (!lockPin(connection, publication) || !matches(connection, publication)) return false;
        // Both checks use one statement clock sampled after the original publication pin lock.
        try (var update = connection.prepareStatement("""
                UPDATE artifact_snapshot_pins p
                SET cleanup_retry_at=statement_timestamp() + ? * INTERVAL '1 second'
                WHERE p.tenant_id=? AND p.pin_owner=? AND p.job_id=?
                  AND p.owner_kind='INDEX' AND p.state='PINNED'
                  AND (p.cleanup_retry_at IS NULL OR p.cleanup_retry_at<=statement_timestamp())
                  AND EXISTS (SELECT 1 FROM artifact_build_jobs j
                     WHERE j.tenant_id=p.tenant_id AND j.job_id=p.job_id AND j.native_index_reclaimed_at IS NULL)
                """)) {
            update.setLong(1, RETRY_WINDOW.toSeconds());
            update.setString(2, publication.tenantId());
            update.setString(3, publication.pinOwner());
            update.setString(4, publication.jobId());
            boolean reserved = update.executeUpdate() == 1;
            requireCurrent.run();
            return reserved;
        }
    }

    static Optional<List<NativeRetiredOutput>> readPendingPage(Connection connection,
            NativeRetiredPublication publication, int maxRows) throws SQLException {
        return readPage(connection, publication, Optional.empty(), maxRows, true);
    }

    /** The durable, original exact page handoff precedes any provider reclaim request. */
    static boolean reserveOutputPage(Connection connection, NativeRetiredPublication publication, int maxRows,
            List<NativeRetiredOutput> outputs, Runnable requireCurrent) throws SQLException {
        requireCurrent.run();
        outputs = List.copyOf(outputs);
        if (outputs.isEmpty() || outputs.size() > maxRows) return false;
        var current = readPendingPage(connection, publication, maxRows);
        if (current.isEmpty() || !outputs.equals(current.orElseThrow())) return false;
        var identities = outputs.stream().map(output -> {
            var revision = output.revision();
            return new JdbcObjectVersionCustodyFence.ObjectVersion(revision.provider().name(),
                    revision.objectKey(), revision.versionId());
        }).toList();
        // The same provider/bucket/key route was authorized before this handoff.
        // Recheck its exact immutable URI from the current durable output page.
        var original = outputs.get(0).revision();
        String provider = original.provider().name();
        String bucket = java.net.URI.create(outputs.get(0).opaqueUri()).getRawAuthority();
        if (bucket == null || bucket.isBlank()) return false;
        String prefix = provider.toLowerCase(java.util.Locale.ROOT) + "://" + bucket + "/";
        if (outputs.stream().anyMatch(output -> !provider.equals(output.revision().provider().name())
                || !output.opaqueUri().equals(prefix + output.revision().objectKey()))) {
            return false;
        }
        JdbcObjectVersionCustodyFence.lock(connection, identities, true);
        if (JdbcObjectVersionCustodyFence.activeDatasetMedia(connection, provider, bucket, identities)) return false;
        try (var update = connection.prepareStatement("""
                UPDATE artifact_build_outputs SET native_index_reclaim_reserved_at=
                    COALESCE(native_index_reclaim_reserved_at,clock_timestamp())
                """ + FULL_OUTPUT_IDENTITY + " AND native_index_reclaimed_at IS NULL")) {
            for (var output : outputs) {
                requireCurrent.run();
                bindOutputIdentity(update, 1, publication, output);
                if (update.executeUpdate() != 1) throw new IllegalStateException("Native reclaim page changed");
            }
        }
        requireCurrent.run();
        return true;
    }

    private static Optional<List<NativeRetiredOutput>> readPage(Connection connection,
            NativeRetiredPublication publication, Optional<NativeOutputCursor> after, int maxRows, boolean pendingOnly)
            throws SQLException {
        Objects.requireNonNull(publication, "publication");
        Objects.requireNonNull(after, "after");
        if (maxRows < 1 || maxRows > MAX_PAGE_SIZE || connection.getAutoCommit()
                || connection.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalArgumentException("Native retirement requires a bounded transaction page");
        }
        // Acquire the reader enrollment fence first. A subsequent READ
        // COMMITTED statement observes readers that committed while waiting.
        if (!lockPin(connection, publication) || !matches(connection, publication)) {
            return Optional.empty();
        }
        try (var statement = prepareOutputPage(connection, after, pendingOnly)) {
            statement.setString(1, publication.tenantId());
            statement.setString(2, publication.jobId());
            if (after.isPresent()) {
                NativeOutputCursor cursor = after.orElseThrow();
                statement.setString(3, cursor.pageId());
                statement.setString(4, cursor.objectId());
            }
            statement.setInt(after.isPresent() ? 5 : 3, maxRows);
            var result = new ArrayList<NativeRetiredOutput>();
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    ExactObjectRevision revision = ExactObjectRevision.restore(rows.getString(6), rows.getString(7),
                            rows.getString(8), rows.getString(9), rows.getLong(5))
                            .orElseThrow(() -> new IllegalStateException("Original Native index version is unproved"));
                    result.add(new NativeRetiredOutput(
                            new NativeOutputCursor(rows.getString(1), rows.getString(2)), rows.getString(3),
                            rows.getString(4), revision));
                }
            }
            return Optional.of(List.copyOf(result));
        }
    }

    /** Rechecks one complete ordered provider evidence page under the original reader fence. */
    static boolean matchesObservationPage(
            Connection connection, NativeRetiredPublication publication, Optional<NativeOutputCursor> after,
            int maxRows, List<NativeOutputAbsence> observations) throws SQLException {
        if (observations.isEmpty() || observations.size() > maxRows
                || observations.stream().anyMatch(observation -> !publication.equals(observation.publication()))) {
            return false;
        }
        var expected = readPage(connection, publication, after, maxRows);
        return expected.isPresent() && expected.orElseThrow().equals(
                observations.stream().map(NativeOutputAbsence::output).toList());
    }

    /**
     * Record an already observed provider page under the original live owner.
     * The caller owns transaction commit/rollback and the retirement lease;
     * this method never deletes an object or releases a source pin.
     */
    static boolean recordObservationPage(
            Connection connection, NativeRetiredPublication publication, Optional<NativeOutputCursor> after,
            int maxRows, List<NativeOutputAbsence> observations, Instant now, Runnable requireCurrent)
            throws SQLException {
        return storeObservations(connection, publication, after, maxRows, observations, now, requireCurrent, false);
    }

    static boolean recordPendingPage(Connection connection, NativeRetiredPublication publication, int maxRows,
            List<NativeOutputAbsence> observations, Instant now, Runnable requireCurrent) throws SQLException {
        return storeObservations(connection, publication, Optional.empty(), maxRows, observations, now,
                requireCurrent, true);
    }

    private static PreparedStatement prepareOutputPage(Connection connection,
            Optional<NativeOutputCursor> after, boolean pendingOnly) throws SQLException {
        if (pendingOnly) {
            // Newly confirmed rows leave the pending set, so the next page starts at its first remaining member.
            if (after.isPresent()) {
                throw new IllegalArgumentException("Pending Native retirement pages have no cursor");
            }
            return connection.prepareStatement(PENDING_OUTPUT_PAGE);
        }
        return after.isPresent() ? connection.prepareStatement(OUTPUT_PAGE_AFTER)
                : connection.prepareStatement(OUTPUT_PAGE);
    }

    private static boolean storeObservations(Connection connection, NativeRetiredPublication publication,
            Optional<NativeOutputCursor> after, int maxRows, List<NativeOutputAbsence> observations, Instant now,
            Runnable requireCurrent, boolean pendingOnly) throws SQLException {
        observations = List.copyOf(observations);
        Objects.requireNonNull(now, "now");
        requireCurrent.run();
        if (observations.isEmpty() || observations.size() > maxRows
                || observations.stream().anyMatch(observation -> !publication.equals(observation.publication()))) {
            return false;
        }
        var current = readPage(connection, publication, after, maxRows, pendingOnly);
        if (current.isEmpty() || !current.orElseThrow().equals(
                observations.stream().map(NativeOutputAbsence::output).toList())) {
            return false;
        }
        try (var update = connection.prepareStatement("""
                UPDATE artifact_build_outputs SET
                    native_index_reclaimed_at=COALESCE(native_index_reclaimed_at,?),
                    native_index_reclaim_observation=COALESCE(native_index_reclaim_observation,?),
                    native_index_reclaim_absence_reason=COALESCE(native_index_reclaim_absence_reason,?)
                """ + FULL_OUTPUT_IDENTITY + " AND (native_index_reclaim_reserved_at IS NOT NULL"
                + " OR native_index_reclaimed_at IS NOT NULL)")) {
            for (var observation : observations) {
                requireCurrent.run();
                org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant(update, 1, now);
                update.setString(2, observation.evidence().observation().name());
                update.setString(3, observation.evidence().absenceReason().name());
                bindOutputIdentity(update, 4, publication, observation.output());
                if (update.executeUpdate() != 1) {
                    throw new IllegalStateException("Original Native index output changed during retirement receipt");
                }
            }
        }
        requireCurrent.run();
        return true;
    }

    /**
     * Seal the original published job only after every immutable member has
     * a committed provider observation and the original manifest totals agree.
     * Publication excludes intermediate WORK_UNIT objects from its totals, but
     * retirement requires a version receipt for those objects too.
     * This does not release the pin or delete any metadata.
     */
    static boolean sealRetirement(Connection connection, NativeRetiredPublication publication, Instant now,
            Runnable requireCurrent) throws SQLException {
        Objects.requireNonNull(now, "now");
        if (connection.getAutoCommit()
                || connection.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalArgumentException("Native retirement requires a current owner transaction");
        }
        requireCurrent.run();
        if (!lockPin(connection, publication) || !matches(connection, publication)) return false;
        try (var update = connection.prepareStatement("""
                UPDATE artifact_build_jobs j SET native_index_reclaimed_at=COALESCE(native_index_reclaimed_at,?)
                WHERE j.tenant_id=? AND j.job_id=? AND j.manifest_sha256=?
                  AND j.state='PUBLISHED' AND j.artifact_type IN ('TEXT_INDEX','VECTOR_INDEX')
                  AND j.published_object_count>0 AND j.published_total_bytes>0
                  AND EXISTS (SELECT 1 FROM artifact_build_outputs o
                      WHERE o.tenant_id=j.tenant_id AND o.job_id=j.job_id
                      HAVING COUNT(*) FILTER (WHERE o.object_scope<>'WORK_UNIT')=j.published_object_count
                         AND SUM(o.size_bytes) FILTER (WHERE o.object_scope<>'WORK_UNIT')=j.published_total_bytes
                         AND COUNT(*) FILTER (WHERE o.native_index_reclaimed_at IS NOT NULL
                              AND o.exact_revision_version IS NOT NULL)=COUNT(*))
                """)) {
            org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant(update, 1, now);
            update.setString(2, publication.tenantId());
            update.setString(3, publication.jobId());
            update.setString(4, publication.manifestSha256());
            boolean sealed = update.executeUpdate() == 1;
            requireCurrent.run();
            return sealed;
        }
    }

    /** Reload first accepted provider evidence for this exact original byte identity only. */
    static Optional<ExactObjectReclaimEvidence> findObservation(Connection connection,
            NativeRetiredPublication publication, NativeRetiredOutput output) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT native_index_reclaim_observation, native_index_reclaim_absence_reason
                FROM artifact_build_outputs
                """ + FULL_OUTPUT_IDENTITY + " AND native_index_reclaimed_at IS NOT NULL")) {
            bindOutputIdentity(query, 1, publication, output);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                return Optional.of(new ExactObjectReclaimEvidence(output.revision(), output.checksumSha256(),
                        ExactObjectReclaimObservation.valueOf(rows.getString(1)),
                        ExactObjectAbsenceReason.valueOf(rows.getString(2))));
            }
        }
    }

    private static void bindOutputIdentity(
            PreparedStatement query, int next, NativeRetiredPublication publication, NativeRetiredOutput output)
            throws SQLException {
        var revision = output.revision();
        query.setString(next++, publication.tenantId());
        query.setString(next++, publication.jobId());
        query.setString(next++, output.cursor().pageId());
        query.setString(next++, output.cursor().objectId());
        query.setString(next++, output.opaqueUri());
        query.setString(next++, output.checksumSha256());
        query.setLong(next++, revision.sizeBytes());
        query.setString(next++, revision.provider().name());
        query.setString(next++, revision.scopeSha256());
        query.setString(next++, revision.objectKey());
        query.setString(next, revision.versionId());
    }

    private static boolean lockPin(Connection connection, NativeRetiredPublication publication) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT 1 FROM artifact_snapshot_pins
                WHERE tenant_id=? AND pin_owner=? AND owner_kind='INDEX'
                FOR UPDATE
                """)) {
            statement.setString(1, publication.tenantId());
            statement.setString(2, publication.pinOwner());
            try (var rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static boolean matches(Connection connection, NativeRetiredPublication publication) throws SQLException {
        try (var statement = connection.prepareStatement(PUBLICATION + " FOR SHARE OF m,p,j,d")) {
            statement.setString(1, publication.tenantId());
            statement.setString(2, publication.indexId());
            statement.setInt(3, publication.generation());
            statement.setString(4, publication.pinOwner());
            statement.setString(5, publication.jobId());
            statement.setString(6, publication.sourceId());
            statement.setString(7, publication.snapshot());
            statement.setString(8, publication.manifestSha256());
            try (var rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }
}
