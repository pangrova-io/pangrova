package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Reads the exact original Stage copy lineage. A historical receipt without its actual
 * admission/closed result remains unresolved; retention evidence is never repaired by a reader.
 */
final class JdbcStageCopyEvidence {
    private static final int MAX_CONTROL_RESULT_BYTES = 65_536;
    private static final String COPY_RECEIPT_PREDICATES = """
            SELECT r.source_sha256,r.blob_tenant_scope,r.content_sha256,r.content_bytes,
                   r.mime_type,r.backend_sha256,
                   r.governed_file_uri,r.joined_result_sha256 IS NOT NULL AS joined,
                   p.nonce_sha256 IS NOT NULL AS prepared_exact,
                   (r.verified_nonce_sha256 IS NULL AND r.governed_file_uri IS NULL OR
                       v.nonce_sha256 IS NOT NULL AND r.governed_file_uri IS NOT NULL) AS verified_exact,
                   (r.joined_result_sha256 IS NULL OR
                       r.verified_nonce_sha256=r.joined_nonce_sha256 AND v.closed_kind='RESULT'
                       AND v.closed_succeeded
                       AND v.closed_result_sha256=r.joined_result_sha256
                       AND v.closed_result_sha256=encode(sha256(v.closed_result_bytes),'hex')) AS joined_exact
            FROM stage_import_copy_receipts r
            LEFT JOIN stage_import_copy_admissions p ON p.nonce_sha256=r.prepared_nonce_sha256
                AND p.import_id=r.import_id AND p.source_sha256=r.source_sha256 AND p.redeemed
                AND p.manifest_sha256=? AND p.execution_id=?
            LEFT JOIN stage_import_copy_admissions v ON v.nonce_sha256=r.verified_nonce_sha256
                AND v.import_id=r.import_id AND v.source_sha256=r.source_sha256 AND v.redeemed
                AND v.manifest_sha256=? AND v.execution_id=?
            WHERE r.import_id=?
            """;
    private static final String COPY_RECEIPTS = COPY_RECEIPT_PREDICATES + " ORDER BY r.source_sha256";
    private static final String PAGE_COPY_RECEIPTS = COPY_RECEIPT_PREDICATES
            + " AND r.source_sha256=ANY(?) ORDER BY r.source_sha256";
    private static final String SUCCESSFUL_ADMISSION_PREDICATES = """
            SELECT a.attempt_json->>'publicationMode' FROM stage_import_copy_admissions a
            WHERE a.execution_id=? AND a.import_id=? AND a.closed_succeeded
              AND NOT EXISTS (SELECT 1 FROM stage_import_copy_receipts r
                  WHERE r.import_id=a.import_id AND r.source_sha256=a.source_sha256
                    AND r.verified_nonce_sha256=a.nonce_sha256 AND r.joined_nonce_sha256=a.nonce_sha256
                    AND r.joined_result_sha256=a.closed_result_sha256)
            """;
    private static final String SUCCESSFUL_ADMISSIONS = SUCCESSFUL_ADMISSION_PREDICATES + " LIMIT 1";
    private static final String PAGE_SUCCESSFUL_ADMISSIONS = SUCCESSFUL_ADMISSION_PREDICATES
            + " AND a.source_sha256=ANY(?) LIMIT 1";
    private static final String MISSING_EXACT_WITNESS = """
            AND NOT EXISTS (SELECT 1 FROM stage_import_exact_joined_selections j
                WHERE j.nonce_sha256=a.nonce_sha256 AND a.closed_kind='RESULT'
                  AND j.closed_result_sha256=a.closed_result_sha256
                  AND a.closed_result_sha256=encode(sha256(a.closed_result_bytes),'hex')
                  AND stage_exact_joined_selection_matches(j.nonce_sha256,j.candidate_publication_id,
                      j.selected_publication_id))
            """;
    private static final String SUCCESSFUL_EXACT_ADMISSIONS = SUCCESSFUL_ADMISSION_PREDICATES
            + MISSING_EXACT_WITNESS + " LIMIT 1";
    private static final String PAGE_SUCCESSFUL_EXACT_ADMISSIONS = SUCCESSFUL_ADMISSION_PREDICATES
            + " AND a.source_sha256=ANY(?) " + MISSING_EXACT_WITNESS + " LIMIT 1";

    private JdbcStageCopyEvidence() {}

    record Ledger(List<StageImportManifest.CopyReceipt> prepared,
            List<StageImportManifest.VerifiedCopy> verified, Set<String> joined) {
        Ledger {
            prepared = List.copyOf(prepared);
            verified = List.copyOf(verified);
            joined = Set.copyOf(joined);
        }
    }

    static Optional<StageImportManifest.CopyReceipt> prepared(StageImportStore.State state, String source) {
        return state.prepared().stream()
                .filter(receipt -> Sha256Digests.equalSha256(receipt.sourceSha256(), source)).findFirst();
    }

    static byte[] boundedResult(byte[] result) {
        if (result == null || result.length == 0 || result.length > MAX_CONTROL_RESULT_BYTES) {
            throw JdbcStageImportStore.denied();
        }
        return result.clone();
    }

    static void insertPrepared(Connection connection, StageImportManifest manifest,
            StageImportManifest.CopyReceipt receipt, String nonceHash, boolean exact) throws SQLException {
        String sql = exact ? """
                INSERT INTO stage_import_copy_receipts(import_id,tenant_id,source_sha256,blob_tenant_scope,
                content_sha256,content_bytes,mime_type,backend_sha256,prepared_nonce_sha256,exact_publication_cohort)
                VALUES(?,?,?,?,?,?,?,?,?,TRUE)
                """ : """
                INSERT INTO stage_import_copy_receipts(import_id,tenant_id,source_sha256,blob_tenant_scope,
                content_sha256,content_bytes,mime_type,backend_sha256,prepared_nonce_sha256)
                VALUES(?,?,?,?,?,?,?,?,?)
                """;
        try (var insert = connection.prepareStatement(sql)) {
            insert.setObject(1, manifest.importId());
            insert.setString(2, manifest.tenantId());
            insert.setString(3, receipt.sourceSha256());
            insert.setString(4, receipt.object().tenantScope());
            insert.setString(5, receipt.object().checksum());
            insert.setLong(6, receipt.object().size());
            insert.setString(7, receipt.mimeType());
            insert.setString(8, receipt.backendSha256());
            insert.setString(9, nonceHash);
            if (insert.executeUpdate() != 1) throw JdbcStageImportStore.denied();
        }
    }

    /** Orders inheritance of positive snapshot FILE roots for one exact table. */
    static void lockPublicationTable(Connection connection, String tenantId, String tableId) throws SQLException {
        try (var lock = connection.prepareStatement("""
                SELECT pg_advisory_xact_lock(207578819,hashtext(json_build_array(?::text,?::text)::text))
                """)) {
            lock.setString(1, tenantId);
            lock.setString(2, tableId);
            lock.execute();
        }
    }

    static void retainSnapshotRoots(Connection connection, StageImportStore.State state,
            StageImportStore.SnapshotPublication publication, StageImportStore.StageWriteIntent binding)
            throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_snapshot_blob_roots
                    (import_id,tenant_id,table_id,snapshot_version,blob_tenant_scope,content_sha256,
                     content_bytes,backend_sha256)
                SELECT DISTINCT import_id,tenant_id,?,?,blob_tenant_scope,content_sha256,content_bytes,backend_sha256
                FROM stage_import_copy_receipts WHERE import_id=? AND joined_result_sha256 IS NOT NULL
                """)) {
            insert.setString(1, publication.tableId());
            insert.setLong(2, publication.snapshotVersion());
            insert.setObject(3, state.manifest().importId());
            if (insert.executeUpdate() <= 0) throw JdbcStageImportStore.denied();
        }
        try (var inherited = connection.prepareStatement("""
                INSERT INTO stage_import_snapshot_blob_roots
                    (import_id,tenant_id,table_id,snapshot_version,blob_tenant_scope,content_sha256,
                     content_bytes,backend_sha256)
                SELECT DISTINCT ?,tenant_id,table_id,?,blob_tenant_scope,content_sha256,content_bytes,backend_sha256
                FROM stage_import_snapshot_blob_roots WHERE tenant_id=? AND table_id=? AND snapshot_version=?
                ON CONFLICT DO NOTHING
                """)) {
            inherited.setObject(1, state.manifest().importId());
            inherited.setLong(2, publication.snapshotVersion());
            inherited.setString(3, state.manifest().tenantId());
            inherited.setString(4, publication.tableId());
            inherited.setLong(5, binding.baseVersion());
            inherited.executeUpdate();
        }
    }

    static Ledger read(Connection connection, StageImportManifest manifest, String manifestSha256) throws SQLException {
        return read(connection, manifest, manifestSha256, null);
    }

    /** A public observation page reuses exactly the existing lineage predicates for its selected immutable sources. */
    static Ledger readPage(Connection connection, StageImportManifest manifest, String manifestSha256,
            List<String> selected) throws SQLException {
        if (selected.size() > StageImportJobStore.MAX_PAGE_SOURCES
                || Set.copyOf(selected).size() != selected.size()) throw unresolved();
        if (selected.isEmpty()) return new Ledger(List.of(), List.of(), Set.of());
        return read(connection, manifest, manifestSha256, List.copyOf(selected));
    }

    private static Ledger read(Connection connection, StageImportManifest manifest, String manifestSha256,
            List<String> selected) throws SQLException {
        var prepared = new ArrayList<StageImportManifest.CopyReceipt>();
        var verified = new ArrayList<StageImportManifest.VerifiedCopy>();
        var joined = new HashSet<String>();
        Map<String, StageImportManifest.Source> sources = manifest.sources().stream().collect(
                Collectors.toUnmodifiableMap(StageImportManifest.Source::sha256, source -> source));
        if (selected != null && !sources.keySet().containsAll(selected)) throw unresolved();
        try (var filter = new SourceSelection(connection, selected);
                var query = selected == null ? connection.prepareStatement(COPY_RECEIPTS)
                        : connection.prepareStatement(PAGE_COPY_RECEIPTS)) {
            query.setString(1, manifestSha256);
            query.setString(2, manifest.executionId());
            query.setString(3, manifestSha256);
            query.setString(4, manifest.executionId());
            query.setObject(5, manifest.importId());
            filter.bind(query, 6);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (!rows.getBoolean("prepared_exact") || !rows.getBoolean("verified_exact")
                            || !rows.getBoolean("joined_exact")) {
                        throw unresolved();
                    }
                    try {
                        var receipt = new StageImportManifest.CopyReceipt(rows.getString("source_sha256"),
                                new BlobObjectId(rows.getString("blob_tenant_scope"), rows.getString("content_sha256"),
                                        rows.getLong("content_bytes")), rows.getString("backend_sha256"),
                                rows.getString("mime_type"));
                        var source = sources.get(receipt.sourceSha256());
                        if (source == null || selected != null && !selected.contains(receipt.sourceSha256())) {
                            throw unresolved();
                        }
                        new StageImportManifest.CopyScope(manifest.tenantId(), manifest.profileName(),
                                manifest.backendSha256(), source).requireReceipt(receipt);
                        prepared.add(receipt);
                        String uri = rows.getString("governed_file_uri");
                        if (uri != null) verified.add(new StageImportManifest.VerifiedCopy(receipt, uri));
                        if (rows.getBoolean("joined")) joined.add(receipt.sourceSha256());
                    } catch (IllegalArgumentException malformedHistory) {
                        // Keep the original raw retention row; never reinterpret an invalid content
                        // identity as a verified copy (including historical noncanonical empty digests).
                        throw unresolved(malformedHistory);
                    }
                }
            }
        }
        requireSuccessfulAdmissions(connection, manifest, selected);
        return new Ledger(prepared, verified, joined);
    }

    private static void requireSuccessfulAdmissions(Connection connection, StageImportManifest manifest,
            List<String> selected) throws SQLException {
        // Use the original execution identity (existing execution/task index) and exact source primary key.
        // A successful admission without its matching receipt is not an idempotent success or a root.
        try (var filter = new SourceSelection(connection, selected);
                var query = selected == null ? connection.prepareStatement(SUCCESSFUL_ADMISSIONS)
                        : connection.prepareStatement(PAGE_SUCCESSFUL_ADMISSIONS)) {
            query.setString(1, manifest.executionId());
            query.setObject(2, manifest.importId());
            filter.bind(query, 3);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return;
                // A missing governed join is never success. Only an explicit exact task has a
                // distinct durable witness; verify every unmatched admission, not just this row.
                if (!org.pangrova.common.enums.StagePublicationMode.EXACT_VERSIONED.name().equals(rows.getString(1))) {
                    throw unresolved();
                }
            }
        }
        try (var filter = new SourceSelection(connection, selected);
                var query = connection.prepareStatement(selected == null
                        ? SUCCESSFUL_EXACT_ADMISSIONS : PAGE_SUCCESSFUL_EXACT_ADMISSIONS)) {
            query.setString(1, manifest.executionId());
            query.setObject(2, manifest.importId());
            filter.bind(query, 3);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw unresolved();
            }
        }
    }

    /** Bounded page IDs are an actual typed PostgreSQL parameter, never SQL text. */
    private static final class SourceSelection implements AutoCloseable {
        private final Array ids;

        SourceSelection(Connection connection, List<String> selected) throws SQLException {
            ids = selected == null ? null : connection.createArrayOf("bpchar", selected.toArray(String[]::new));
        }

        void bind(PreparedStatement query, int parameter) throws SQLException {
            if (ids != null) query.setArray(parameter, ids);
        }

        @Override
        public void close() throws SQLException {
            if (ids != null) ids.free();
        }
    }

    private static IllegalStateException unresolved() {
        return unresolved(null);
    }

    private static IllegalStateException unresolved(Throwable cause) {
        return new IllegalStateException(
                "Stage copy evidence lineage is incomplete or differs from its exact admission", cause);
    }
}
