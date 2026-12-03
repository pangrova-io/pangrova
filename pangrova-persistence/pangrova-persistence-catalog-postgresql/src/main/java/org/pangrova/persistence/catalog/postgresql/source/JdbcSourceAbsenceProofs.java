package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCleanupAbsenceProof;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;

/** Immutable provider observations committed atomically with the original typed retirement. */
final class JdbcSourceAbsenceProofs {
    private JdbcSourceAbsenceProofs() {}

    static void retain(Connection connection, SourceCleanupBatch batch, SourceCleanupAbsenceProof proof)
            throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException("Exact source absence must commit in its retirement transaction");
        }
        proof.requireMatches(batch);
        String state;
        try (var statement = connection.prepareStatement("SELECT state FROM managed_source_cleanup_batches "
                + "WHERE cleanup_id=? AND fingerprint=? FOR UPDATE")) {
            statement.setString(1, batch.cleanupId());
            statement.setString(2, batch.fingerprint());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Missing original typed retirement");
                state = rows.getString(1);
            }
        }
        // The initial observation is immutable. A lost completion response can
        // yield a different later ALREADY_ABSENT observation, not a new census.
        if ("DELETED".equals(state)) {
            requireStored(connection, batch);
            return;
        }
        try (var statement = connection.prepareStatement("INSERT INTO managed_source_cleanup_absence_proofs "
                + "(cleanup_id,fingerprint,exact_receipt_sha256,absence_sha256,member_count) VALUES(?,?,?,?,?) "
                + "ON CONFLICT DO NOTHING")) {
            statement.setString(1, batch.cleanupId());
            statement.setString(2, batch.fingerprint());
            statement.setString(3, batch.exactReceiptSha256());
            statement.setString(4, proof.sha256());
            statement.setInt(5, proof.observations().size());
            if (statement.executeUpdate() == 1) insertMembers(connection, batch, proof);
        }
        var stored = requireStored(connection, batch);
        if (!Sha256Digests.equalSha256(stored.sha256(), proof.sha256())) {
            throw new IllegalStateException("Pending exact absence receipt differs from its immutable observation");
        }
    }

    private static void insertMembers(Connection connection, SourceCleanupBatch batch, SourceCleanupAbsenceProof proof)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO managed_source_cleanup_absence_members
                    (cleanup_id,ordinal,fingerprint,relative_path,provider,scope_sha256,object_key,version_id,
                     size_bytes,checksum_sha256,observation,absence_reason) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                """)) {
            for (int index = 0; index < proof.observations().size(); index++) {
                var evidence = proof.observations().get(index);
                var revision = evidence.revision();
                int column = 1;
                statement.setString(column++, batch.cleanupId());
                statement.setInt(column++, index);
                statement.setString(column++, batch.fingerprint());
                statement.setString(column++, batch.objects().get(index).relativePath());
                statement.setString(column++, revision.provider().name());
                statement.setString(column++, revision.scopeSha256());
                statement.setString(column++, revision.objectKey());
                statement.setString(column++, revision.versionId());
                statement.setLong(column++, revision.sizeBytes());
                statement.setString(column++, evidence.checksumSha256());
                statement.setString(column++, evidence.observation().name());
                statement.setString(column, evidence.absenceReason().name());
                if (statement.executeUpdate() != 1) throw new IllegalStateException("Missing provider observation");
            }
        }
    }

    private static SourceCleanupAbsenceProof requireStored(Connection connection, SourceCleanupBatch batch)
            throws SQLException {
        String digest;
        try (var statement = connection.prepareStatement("SELECT absence_sha256 FROM "
                + "managed_source_complete_absence_proofs WHERE cleanup_id=? AND fingerprint=? "
                + "AND exact_receipt_sha256=?")) {
            statement.setString(1, batch.cleanupId());
            statement.setString(2, batch.fingerprint());
            statement.setString(3, batch.exactReceiptSha256());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException(
                            "Completed typed retirement lacks qualified provider absence proof");
                }
                digest = rows.getString(1);
            }
        }
        var observations = new ArrayList<ExactObjectReclaimEvidence>();
        try (var statement = connection.prepareStatement("""
                SELECT ordinal,relative_path,provider,scope_sha256,object_key,version_id,size_bytes,
                    checksum_sha256,observation,absence_reason
                FROM managed_source_cleanup_absence_members WHERE cleanup_id=? ORDER BY ordinal LIMIT 17
                """)) {
            statement.setString(1, batch.cleanupId());
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    int index = observations.size();
                    if (index >= batch.objects().size() || rows.getInt(1) != index
                            || !batch.objects().get(index).relativePath().equals(rows.getString(2))) {
                        throw new IllegalStateException("Stored source absence membership differs");
                    }
                    var revision = new ExactObjectRevision(StorageType.valueOf(rows.getString(3)),
                            rows.getString(4), rows.getString(5), rows.getString(6), rows.getLong(7));
                    observations.add(new ExactObjectReclaimEvidence(revision, rows.getString(8),
                            ExactObjectReclaimObservation.valueOf(rows.getString(9)),
                            ExactObjectAbsenceReason.valueOf(rows.getString(10))));
                }
            }
        }
        var stored = SourceCleanupAbsenceProof.of(batch, observations);
        if (!Sha256Digests.equalSha256(stored.sha256(), digest)) {
            throw new IllegalStateException("Stored source absence receipt digest differs");
        }
        return stored;
    }
}
