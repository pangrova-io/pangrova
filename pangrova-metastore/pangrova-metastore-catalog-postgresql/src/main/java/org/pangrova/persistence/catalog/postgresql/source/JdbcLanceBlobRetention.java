package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.protocol.catalog.LanceBlobRetention.Claim;
import org.pangrova.protocol.catalog.LanceBlobRetention.Member;
import org.pangrova.protocol.catalog.LanceBlobRetention.Request;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** A terminal Blob publication can retire at most its own immutable slots. No object discovery. */
final class JdbcLanceBlobRetention {
    private JdbcLanceBlobRetention() {}

    static void requireAdmission(Connection c, Request request) throws SQLException {
        var run = request.run();
        var source = request.current().reference();
        var table = request.current().table().key().table();
        var lease = "table-maintenance:" + run.tableId();
        try (var statement = c.prepareStatement("""
                SELECT r.run_id FROM table_control_maintenance_run r
                JOIN table_control_registry t USING(table_id)
                JOIN table_control_name_reservation n USING(table_id)
                JOIN distributed_lease l ON l.lease_key=?
                WHERE r.table_id=? AND r.run_id=? AND n.catalog_name=? AND n.schema_name=? AND n.table_name=?
                    AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='LANCE'
                    AND t.format_table_uuid=? AND t.format_location=? AND t.catalog_incarnation_id=?
                    AND t.catalog_revision=? AND r.state='RUNNING' AND r.operation='EXPIRE_SNAPSHOTS'
                    AND r.actor=? AND r.version_before=? AND r.details->>'maintenance_tenant'=?
                    AND r.details->>'lease_holder'=l.holder_id AND r.details->>'lease_epoch'=l.epoch::text
                    AND l.holder_id=? AND l.epoch=? AND r.details->>'retention_arg0'=?
                    AND r.details->>'retention_arg1'=? AND r.details->>'retention_arg2'=?
                    AND lower(r.details->>'retention_arg3')=?
                FOR SHARE OF r,t,n,l
                """)) {
            int i = 1;
            statement.setString(i++, lease);
            statement.setObject(i++, run.tableId());
            statement.setObject(i++, run.runId());
            statement.setString(i++, source.deployment().catalog());
            statement.setString(i++, table.schema());
            statement.setString(i++, table.table());
            statement.setString(i++, source.tableId());
            statement.setString(i++, source.datasetUri());
            statement.setString(i++, source.deployment().incarnation());
            statement.setLong(i++, source.deployment().revision());
            statement.setString(i++, request.actor());
            statement.setString(i++, run.versionBefore());
            statement.setString(i++, source.tenant());
            statement.setString(i++, run.holder());
            statement.setLong(i++, run.epoch());
            statement.setString(i++, table.schema() + "." + table.table());
            statement.setString(i++, Long.toString(request.retainLast()));
            statement.setString(i++, Long.toString(request.cutoffMillis()));
            statement.setString(i, Boolean.toString(request.dryRun()));
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new SecurityException("Blob expiration lacks its original maintenance run");
            }
        }
        try (var check = c.prepareStatement("""
                SELECT 1 FROM distributed_lease WHERE lease_key=? AND expires_at>clock_timestamp()
                    AND CAST(? AS timestamptz)<=clock_timestamp()
                """)) {
            check.setString(1, lease);
            check.setTimestamp(2, Timestamp.from(Instant.ofEpochMilli(request.cutoffMillis())));
            try (var row = check.executeQuery()) {
                if (!row.next()) throw new SecurityException("Invalid Blob retention cutoff or expired lease");
            }
        }
    }

    /** One bounded publication per call. A failed, already fenced transfer is selected first. */
    static Optional<Claim> reserve(Connection c, Request request) throws SQLException {
        var eligible = select(c, request, Optional.empty());
        if (eligible.isEmpty()) return Optional.empty();
        var selected = eligible.orElseThrow();
        var claim = roster(c, request, selected);
        if (!lockExtentAndRecheck(c, request, claim)) return Optional.empty();
        if (activeDatasetMedia(c, request.current().reference().datasetUri(),
                claim.members().stream().map(Member::revision).toList())) {
            return Optional.empty();
        }
        requireExtentIfSelected(c, request, claim);
        if (!request.dryRun() && !selected.retired()) {
            // Admission triggers take a SHARE lock on this same row. Recheck the
            // roots after waiting for that lock before making the claim durable.
            try (var update = c.prepareStatement("""
                    UPDATE managed_lance_blob_retention SET retired_at=clock_timestamp(),retirement_run=?
                    WHERE fingerprint=? AND retired_at IS NULL AND confirmed_at IS NULL
                    """)) {
                update.setObject(1, request.run().runId());
                update.setString(2, claim.fingerprint());
                if (update.executeUpdate() != 1) throw new IllegalStateException("Blob retirement election changed");
            }
        }
        requireAdmission(c, request);
        return Optional.of(claim);
    }

    static void requireOriginal(Connection c, Request request, Claim original) throws SQLException {
        if (request.dryRun()) throw new SecurityException("A dry run has no Blob reclaim authority");
        var selected = select(c, request, Optional.of(original.fingerprint())).orElseThrow(
                () -> new SecurityException("Blob retirement no longer qualifies"));
        if (!selected.retired() || !original.equals(roster(c, request, selected))) {
            throw new SecurityException("Blob retirement differs from the original roster");
        }
        if (!lockExtentAndRecheck(c, request, original)) {
            throw new SecurityException("Original extent pack acquired another owner");
        }
        if (activeDatasetMedia(c, request.current().reference().datasetUri(),
                original.members().stream().map(Member::revision).toList())) {
            throw new SecurityException("Blob retirement object is retained by an original Dataset media root");
        }
        requireExtentIfSelected(c, request, original);
        requireAdmission(c, request);
    }

    private static boolean lockExtentAndRecheck(Connection c, Request request, Claim claim) throws SQLException {
        var packs = claim.members().stream().map(Member::revision).map(revision -> new PackRegistration(
                revision.provider().name(), revision.objectKey(), revision.versionId()))
                .filter(PackRegistration::reservedExtentPath).toList();
        if (packs.isEmpty()) return true;
        JdbcObjectVersionCustodyFence.lockExtentPackPaths(c, packs, true);
        var fresh = select(c, request, Optional.of(claim.fingerprint()));
        return fresh.isPresent() && claim.equals(roster(c, request, fresh.orElseThrow()));
    }

    private static void requireExtentIfSelected(Connection c, Request request, Claim claim) throws SQLException {
        if (claim.members().stream().anyMatch(member -> member.path().startsWith("_pangrova/blob-extents/"))) {
            if (!request.extentRetirementQualified()) {
                throw new SecurityException("Original extent pack retirement is disabled");
            }
            JdbcLanceBlobExtentRetirement.requireOriginal(c, request.current().reference(), claim);
        }
    }

    /** Same physical-version fence and owner check as the typed source cleanup route. */
    static boolean activeDatasetMedia(Connection c, String datasetUri, List<ExactObjectRevision> revisions)
            throws SQLException {
        var uri = org.pangrova.common.file.StorageObjectScope.canonical("s3", datasetUri);
        JdbcObjectVersionCustodyFence.lock(c, revisions.stream().map(revision ->
                new JdbcObjectVersionCustodyFence.ObjectVersion(revision.provider().name(),
                        revision.objectKey(), revision.versionId())).toList(), true);
        return JdbcDatasetMediaCleanupProtection.active(c, StorageType.S3.name(), uri.getRawAuthority(), revisions);
    }

    static void confirm(Connection c, Request request, Claim claim, List<ExactObjectReclaimEvidence> evidence)
            throws SQLException {
        requireOriginal(c, request, claim);
        if (evidence.size() != claim.members().size()) {
            throw new IllegalArgumentException("Incomplete Blob retirement evidence");
        }
        try (var insert = c.prepareStatement("""
                INSERT INTO managed_lance_blob_absences(fingerprint,ordinal,observed_run,observation,absence_reason)
                SELECT fingerprint,ordinal,?,?,? FROM managed_lance_blob_expirable_members
                WHERE fingerprint=? AND relative_path=? AND version_id=? AND sha256=?
                """)) {
            for (int i = 0; i < evidence.size(); i++) {
                var member = claim.members().get(i);
                var proof = evidence.get(i);
                member.requireEvidence(proof);
                insert.setObject(1, request.run().runId());
                insert.setString(2, proof.observation().name());
                insert.setString(3, proof.absenceReason().name());
                insert.setString(4, claim.fingerprint());
                insert.setString(5, member.path());
                insert.setString(6, member.revision().versionId());
                insert.setString(7, member.sha256());
                if (insert.executeUpdate() != 1) throw new IllegalStateException("Blob absence member changed");
            }
        }
        try (var update = c.prepareStatement("""
                UPDATE managed_lance_blob_retention SET confirmed_at=clock_timestamp()
                WHERE fingerprint=? AND retired_at IS NOT NULL AND confirmed_at IS NULL
                """)) {
            update.setString(1, claim.fingerprint());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Blob retirement receipt changed");
        }
        requireAdmission(c, request);
    }

    private record Selection(String fingerprint, int count, boolean retired) {}

    private static Optional<Selection> select(Connection c, Request request, Optional<String> fingerprint)
            throws SQLException {
        var source = request.current().reference();
        // The current accepted table is append-only. The old DATA and MEDIA must
        // still point at exactly the same physical owners in the retained head.
        try (var query = c.prepareStatement("""
                SELECT t.fingerprint,t.retired_at IS NOT NULL,a.expected
                FROM managed_lance_blob_retirable a
                JOIN managed_lance_blob_retention t USING(fingerprint)
                JOIN managed_source_publications p USING(fingerprint)
                WHERE a.run_id=? AND a.live_fingerprint=? AND a.dry_run=?
                    AND (? OR NOT managed_lance_blob_has_extent_lineage(p.fingerprint))
                    AND (CAST(? AS text) IS NULL OR t.fingerprint=?)
                ORDER BY t.retired_at NULLS LAST,t.terminal_at,t.fingerprint LIMIT 1 FOR UPDATE OF p,t
                """)) {
            query.setObject(1, request.run().runId());
            query.setString(2, source.membershipId());
            query.setString(3, Boolean.toString(request.dryRun()));
            query.setBoolean(4, request.extentRetirementQualified());
            query.setString(5, fingerprint.orElse(null));
            query.setString(6, fingerprint.orElse(null));
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                return Optional.of(new Selection(rows.getString(1), rows.getInt(3), rows.getBoolean(2)));
            }
        }
    }

    private static Claim roster(Connection c, Request request, Selection selected) throws SQLException {
        var source = request.current().reference();
        var root = URI.create(source.datasetUri()).getRawPath().substring(1);
        var members = new ArrayList<Member>();
        try (var query = c.prepareStatement("""
                SELECT relative_path,scope_sha256,object_key,version_id,bytes,sha256
                FROM managed_lance_blob_expirable_members WHERE fingerprint=? ORDER BY ordinal LIMIT 259
                """)) {
            query.setString(1, selected.fingerprint());
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var revision = new ExactObjectRevision(StorageType.S3, rows.getString(2), rows.getString(3),
                            rows.getString(4), rows.getLong(5));
                    if (!source.exactRevisionScopeSha256().equals(revision.scopeSha256())
                            || !revision.objectKey().equals(root + "/" + rows.getString(1))) {
                        throw new SecurityException("Blob retirement escapes the exact admitted route");
                    }
                    members.add(new Member(rows.getString(1), revision, rows.getString(6)));
                }
            }
        }
        if (members.size() != selected.count()) throw new IllegalStateException("Incomplete Blob retirement roster");
        return new Claim(selected.fingerprint(), members);
    }

    static void requireReadable(Connection c, String fingerprint) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT retired_at FROM managed_lance_blob_retention WHERE fingerprint=? FOR SHARE
                """)) {
            query.setString(1, fingerprint);
            try (var row = query.executeQuery()) {
                if (row.next() && row.getTimestamp(1) != null) {
                    throw new IllegalStateException("The managed Blob snapshot has expired");
                }
            }
        }
    }
}
