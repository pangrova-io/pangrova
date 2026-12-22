package org.pangrova.testing.integration.control.file;

import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.sql.Connection;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public final class StageDisplacedEvidenceAssertions {
    private StageDisplacedEvidenceAssertions() {}

    @FunctionalInterface
    public interface OwnerBoundReclaimer {
        ExactObjectReclaimEvidence reclaim(UUID candidate) throws IOException;
    }

    /** Local fixture only: exercise the exact SDK boundary without introducing a production grant. */
    public static void verifyProviderRetirement(Connection connection, ObjectStoreAccessor accessor,
            ObjectLocation destination, UUID winner, OwnerBoundReclaimer reclaimer) throws Exception {
        try (var query = connection.prepareStatement("""
                SELECT j.candidate_publication_id,r.provider,r.scope_sha256,r.object_key,loser.version_id,
                       r.content_bytes,r.content_sha256,
                       retained.provider,retained.scope_sha256,retained.object_key,winner.version_id,
                       retained.content_bytes
                FROM stage_import_exact_joined_selections j
                JOIN stage_import_exact_publication_reservations r ON r.publication_id=j.candidate_publication_id
                JOIN stage_import_exact_publication_acks loser ON loser.publication_id=r.publication_id
                JOIN stage_import_exact_publication_reservations retained ON retained.publication_id=?
                JOIN stage_import_exact_publication_acks winner ON winner.publication_id=retained.publication_id
                WHERE j.selected_publication_id=retained.publication_id
                  AND j.candidate_publication_id<>retained.publication_id
                """)) {
            query.setObject(1, winner);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var id = rows.getObject(1, UUID.class);
                var revision = ExactObjectRevision.restore(rows.getString(2), rows.getString(3), rows.getString(4),
                        rows.getString(5), rows.getLong(6)).orElseThrow();
                String digest = rows.getString(7);
                var retained = ExactObjectRevision.restore(rows.getString(8), rows.getString(9), rows.getString(10),
                        rows.getString(11), rows.getLong(12)).orElseThrow();
                assertThat(rows.next()).isFalse();
                var replacement = accessor.putReservedRevision(destination,
                        destination.requireRevisionPath(revision.provider(), revision),
                        new ByteArrayInputStream(new byte[]{99}), 1, null);
                assertThat(replacement.versionId()).isNotEqualTo(revision.versionId());
                assertThatThrownBy(() -> accessor.reclaimRevisionWithEvidence(destination, revision,
                        digest, () -> { throw new IllegalStateException("Retirement owner changed"); }))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("Retirement owner changed");
                assertThat(accessor.statRevision(destination, revision).size()).isEqualTo(revision.sizeBytes());
                var first = reclaimer.reclaim(id);
                assertThat(first.revision()).isEqualTo(revision);
                assertThat(first.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
                var retry = reclaimer.reclaim(id);
                assertThat(retry.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
                assertThat(accessor.statRevision(destination, replacement).size()).isOne();
                assertThat(accessor.statRevision(destination, retained).size()).isEqualTo(retained.sizeBytes());
            }
        }
    }
}
