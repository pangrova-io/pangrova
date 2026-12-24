package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobAppendParent;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Optional;

/** Reopen only an already accepted, independently observed original V289 Blob parent. */
final class JdbcLanceBlobParents {
    private JdbcLanceBlobParents() {}

    static Optional<LanceBlobAppendParent> original(Connection c, SourcePublicationReservation reservation,
            byte[] writeBinding) throws SQLException {
        if (reservation.base().version() == 0) {
            if (reservation.baseSnapshot().isPresent()) {
                throw new IllegalStateException("Original Blob CREATE cannot inherit an accepted parent");
            }
            return Optional.empty();
        }
        var parent = reservation.baseSnapshot().orElseThrow();
        // The legacy accepted header rejects a newer closure before the old OSS
        // qualification or any membership roster lookup can reinterpret it.
        var closure = JdbcSourceExactClosures.accepted(c, parent).orElseThrow(() ->
                new IllegalStateException("Managed Blob APPEND lacks its original exact accepted parent"));
        if (parent.datasetUri().startsWith("oss://") && (!LanceBlobAppendParent.isOriginalOssAppend(writeBinding)
                || !JdbcLanceBlobStages.hasOriginalOssSeal(c, parent, true))) {
            throw new IllegalStateException("Original OSS Blob APPEND requires its accepted independent parent");
        }
        if (closure.dataObjects() <= 0 || closure.dataObjects() >= LanceBlobAppendParent.MAX_MEMBERS
                || reservation.base().rows() <= 0 || reservation.base().rows() >= LanceBlobAppendParent.MAX_ROWS) {
            throw new IllegalStateException("Original Blob APPEND parent exceeds its bounded cohort");
        }
        byte[] inventory;
        byte[] observation;
        try (var query = c.prepareStatement("""
                SELECT b.inventory_bytes,b.candidate_observation_bytes,p.row_count
                FROM managed_source_publications p JOIN managed_lance_blob_stages b USING(fingerprint)
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                WHERE p.fingerprint=? AND p.state='ACCEPTED'
                    AND b.retirement_bytes IS NOT NULL AND b.candidate_observation_bytes IS NOT NULL
                    AND s.invocation_id=b.invocation_id
                    AND s.response_sha256=sha256(b.retirement_bytes)
                    AND s.candidate_observation_sha256=sha256(b.candidate_observation_bytes)
                    AND (SELECT count(*) FROM managed_lance_blob_stage_members m
                        WHERE m.fingerprint=b.fingerprint AND m.state='VERIFIED')=b.member_count
                """)) {
            query.setString(1, parent.membershipId());
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getLong("row_count") != reservation.base().rows()) {
                    throw new IllegalStateException("Managed Blob APPEND needs the retained original V289 proof");
                }
                inventory = row.getBytes("inventory_bytes");
                observation = row.getBytes("candidate_observation_bytes");
            }
        }
        var members = new ArrayList<ExactReceipt>();
        JdbcSourceExactClosures.visitAcceptedMembers(c, parent, members::add);
        return Optional.of(LanceBlobAppendParent.original(reservation, closure, members, writeBinding,
                inventory, observation, JdbcSourceExactClosures.blobSegmentManifest(c, parent.membershipId(),
                        parent.datasetUri())));
    }
}
