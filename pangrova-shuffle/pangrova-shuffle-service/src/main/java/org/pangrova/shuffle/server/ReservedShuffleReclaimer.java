package org.pangrova.shuffle.server;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Slot;

import static org.pangrova.shuffle.server.persistence.JdbcTransactions.transaction;

/**
 * Reclaims only an acknowledged historical revision after positive terminal handoff,
 * reservation settlement and exact verifier exit. A missing allocation, stale clock
 * or empty listing alone never confers deletion authority.
 */
final class ReservedShuffleReclaimer {
    private static final long LEASE_MILLIS = Duration.ofMinutes(5).toMillis();

    private final DataSource db;
    private final ObjectStoreAccessor storage;
    private final ObjectLocation location;

    ReservedShuffleReclaimer(DataSource db, ObjectStoreAccessor storage, ObjectLocation location) {
        this.db = Objects.requireNonNull(db);
        this.storage = Objects.requireNonNull(storage);
        this.location = Objects.requireNonNull(location);
        if (storage.storageType() != location.profile().type()) throw new IllegalArgumentException("Wrong provider");
    }

    private record Ticket(UUID token, Slot slot, ExactObjectRevision receipt) {}

    /** Returns false when no eligible revision was found; failure leaves a replayable exact intent. */
    boolean reclaimOne() throws IOException {
        Optional<Ticket> found = claim();
        if (found.isEmpty()) return false;
        var ticket = found.orElseThrow();
        var slot = ticket.slot();
        slot.require(ticket.receipt());
        if (!slot.path().equals(location.requireRevisionPath(storage.storageType(), ticket.receipt()))) {
            throw new SecurityException("Retired object key differs from the tracked submission");
        }
        // On failure this lease backs off. When it expires another worker may retry the very
        // same immutable revision; never translate a timeout or DELETE 2xx alone into reclaimed.
        storage.reclaimRevision(location, ticket.receipt(), slot.sha256());
        transaction(db, c -> {
            try (var s = c.prepareStatement("""
                    UPDATE shuffle_object_submission SET reclaimed_at=clock_timestamp()
                    WHERE submission_id=? AND reclaim_token=? AND reclaimed_at IS NULL
                      AND reclaim_eligible_after > clock_timestamp()
                    """)) {
                s.setObject(1, slot.id());
                s.setObject(2, ticket.token());
                if (s.executeUpdate() != 1) throw new IllegalStateException("Exact reclaim lease was lost");
            }
            return null;
        });
        return true;
    }

    private Optional<Ticket> claim() {
        UUID token = UUID.randomUUID();
        return transaction(db, c -> {
            try (var s = c.prepareStatement("""
                    WITH candidate AS MATERIALIZED (
                        SELECT s.submission_id FROM shuffle_object_submission s
                        JOIN shuffle_reserved_retirement t
                          USING (allocation_incarnation,shuffle_id,query_id,provider,scope_sha256)
                        WHERE s.retirement_protocol=1 AND s.provider=? AND s.scope_sha256=?
                          AND s.stage IN ('ACKNOWLEDGED','PUBLISHED','SUPERSEDED')
                          AND s.version_id IS NOT NULL AND s.reclaimed_at IS NULL
                          AND (s.reclaim_eligible_after IS NULL OR s.reclaim_eligible_after<=clock_timestamp())
                          AND NOT EXISTS (SELECT 1 FROM shuffle_allocation a
                                          WHERE a.allocation_incarnation=s.allocation_incarnation)
                          AND NOT EXISTS (SELECT 1 FROM shuffle_object_verifier v WHERE v.submission_id=s.submission_id)
                          AND NOT EXISTS (SELECT 1 FROM shuffle_write_intent i
                                          WHERE i.reservation_id=s.reservation_id
                                            AND i.admission_allocation=s.allocation_incarnation)
                        ORDER BY t.retired_at,s.submission_id LIMIT 1 FOR UPDATE OF s SKIP LOCKED
                    )
                    UPDATE shuffle_object_submission s
                    SET reclaim_token=?,reclaim_eligible_after=clock_timestamp()+? * INTERVAL '1 millisecond'
                    FROM candidate c WHERE s.submission_id=c.submission_id RETURNING s.*
                    """)) {
                s.setString(1, location.profile().type().name());
                s.setString(2, location.revisionScopeSha256());
                s.setObject(3, token);
                s.setLong(4, LEASE_MILLIS);
                try (var r = s.executeQuery()) {
                    if (!r.next()) return Optional.empty();
                    Slot slot = ShuffleObjectPublications.slot(r);
                    var receipt = new ExactObjectRevision(slot.provider(), slot.scope(), slot.physicalKey(),
                            r.getString("version_id"), slot.size());
                    return Optional.of(new Ticket(token, slot, receipt));
                }
            }
        });
    }
}
