package org.pangrova.shuffle.server;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import static org.pangrova.shuffle.server.persistence.JdbcTransactions.read;
import static org.pangrova.shuffle.server.persistence.JdbcTransactions.transaction;

/** PostgreSQL authority for unshared physical PUTs. A provider acknowledgement is not a logical publication. */
final class ShuffleObjectPublications {
    // Older readers compute a different physical path for this protocol and reject it before I/O.
    static final short TRACKED_VERIFICATION = 1;

    record Admission(UUID allocation, String query, String writer, String incarnation, long fence) {}

    record Slot(UUID id, UUID reservation, Admission admission, String shuffle, String logical, StorageType provider,
            String scope, String physicalKey, long size, String sha256, short retirementProtocol) {
        String path() {
            return physicalPath(admission.allocation(), reservation, id, retirementProtocol);
        }

        @Override
        public String toString() {
            return "Slot[provider=" + provider + ", size=" + size + ", identity=REDACTED]";
        }

        void require(ExactObjectRevision receipt) {
            if (provider != receipt.provider() || !Sha256Digests.equalSha256(scope, receipt.scopeSha256())
                    || !physicalKey.equals(receipt.objectKey()) || size != receipt.sizeBytes()) {
                throw new IllegalArgumentException("Physical revision differs from exact submission authority");
            }
        }
    }

    // '@' cannot occur in an admitted shuffle id. Legacy terminal prefix sweeps can never address this root.
    private static String physicalPath(UUID allocation, UUID reservation, UUID id, short protocol) {
        String root = protocol == TRACKED_VERIFICATION ? "@submissions/tracked/" : "@submissions/";
        return root + allocation + "/" + reservation + "/" + id;
    }

    record Winner(Slot slot, ExactObjectRevision revision) {
        Winner { slot.require(revision); }
    }

    private final DataSource db;

    ShuffleObjectPublications(DataSource db) { this.db = Objects.requireNonNull(db); }

    Slot reserve(UUID owner, String shuffle, String logical, ObjectLocation location, long size, String sha,
            ObjectStoreAccessor.TargetPreflight preflight) {
        if (size < 0 || !Sha256Digests.isSha256Hex(sha) || shuffle == null
                || !ShuffleAccessControl.validShuffleId(shuffle) || logical == null
                || !logical.startsWith(shuffle + "/")) {
            throw new IllegalArgumentException("Invalid reserved shuffle submission");
        }
        location.key(logical);
        var id = UUID.randomUUID();
        return transaction(db, c -> {
            var admission = authority(c, owner, shuffle, logical, true);
            String path = physicalPath(admission.allocation(), owner, id, TRACKED_VERIFICATION);
            var target = location.exactTarget(path, size);
            if (!target.equals(preflight.require(path, size))) {
                throw new IllegalArgumentException("Shuffle reservation differs from the validated provider target");
            }
            String key = target.objectKey();
            var slot = new Slot(id, owner, admission, shuffle, logical, location.profile().type(),
                    location.revisionScopeSha256(), key, size, sha, TRACKED_VERIFICATION);
            requireRoute(c, slot);
            try (var s = c.prepareStatement("""
                    INSERT INTO shuffle_object_submission (submission_id,reservation_id,shuffle_id,logical_key,
                        provider,scope_sha256,physical_key,size_bytes,sha256,allocation_incarnation,
                        query_id,writer_id,writer_incarnation,writer_fence,retirement_protocol)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """)) {
                int field = 1;
                s.setObject(field++, id);
                s.setObject(field++, owner);
                s.setString(field++, shuffle);
                s.setString(field++, logical);
                s.setString(field++, slot.provider().name());
                s.setString(field++, slot.scope());
                s.setString(field++, key);
                s.setLong(field++, size);
                s.setString(field++, sha);
                s.setObject(field++, admission.allocation());
                s.setString(field++, admission.query());
                s.setString(field++, admission.writer());
                s.setString(field++, admission.incarnation());
                s.setLong(field++, admission.fence());
                s.setShort(field, TRACKED_VERIFICATION);
                s.executeUpdate();
            }
            return slot;
        });
    }

    /** Exactly one transaction may grant the PUT. SUBMITTED with no reply is not retryable. */
    void start(Slot slot) {
        transaction(db, c -> {
            requireAuthority(c, slot, true);
            var held = lock(c, slot);
            if (!"RESERVED".equals(held.stage())) throw new IllegalStateException("PUT already issued or unknown");
            // First lock acquisition can wait longer than the one-second admission window.
            requireAuthority(c, slot, true);
            transition(c, slot, "SUBMITTED", null);
            return null;
        });
    }

    /** Retain a late acknowledgement even after the write owner was revoked. Never makes it readable. */
    void acknowledge(Slot slot, ExactObjectRevision receipt) {
        slot.require(receipt);
        transaction(db, c -> {
            var held = lock(c, slot);
            if (held.version() != null && held.version().equals(receipt.versionId())) return null;
            if (!"SUBMITTED".equals(held.stage())) throw new IllegalStateException("Conflicting or unissued receipt");
            transition(c, slot, "ACKNOWLEDGED", receipt.versionId());
            return null;
        });
    }

    Slot recover(UUID reservation, UUID submission) {
        return read(db, c -> {
            try (var s = c.prepareStatement("""
                    SELECT * FROM shuffle_object_submission WHERE reservation_id=? AND submission_id=?
                    """)) {
                s.setObject(1, reservation);
                s.setObject(2, submission);
                try (var r = s.executeQuery()) {
                    if (!r.next()) throw new SecurityException("Unknown reservation and submission");
                    return slot(r);
                }
            }
        });
    }

    Optional<ExactObjectRevision> acknowledged(Slot expected) {
        return read(db, c -> acknowledged(c, expected));
    }

    record Verification(ExactObjectRevision receipt, Runnable release) implements AutoCloseable {
        @Override
        public void close() { release.run(); }
    }

    Verification beginVerification(Slot expected) {
        return transaction(db, c -> {
            requireAuthority(c, expected, false);
            var receipt = acknowledged(c, expected).orElseThrow(
                    () -> new IllegalStateException("Provider did not acknowledge this exact submission"));
            var id = UUID.randomUUID();
            try (var s = c.prepareStatement("""
                    INSERT INTO shuffle_object_verifier(verification_id,submission_id) VALUES(?,?)
                    """)) {
                s.setObject(1, id);
                s.setObject(2, expected.id());
                s.executeUpdate();
            }
            return new Verification(receipt, () -> releaseVerification(id, expected.id()));
        });
    }

    private void releaseVerification(UUID id, UUID submission) {
        transaction(db, c -> {
            try (var s = c.prepareStatement("""
                    DELETE FROM shuffle_object_verifier WHERE verification_id=? AND submission_id=?
                    """)) {
                s.setObject(1, id);
                s.setObject(2, submission);
                s.executeUpdate();
            }
            return null;
        });
    }

    private static Optional<ExactObjectRevision> acknowledged(Connection c, Slot expected) throws SQLException {
        try (var s = c.prepareStatement("SELECT * FROM shuffle_object_submission WHERE submission_id=?")) {
            s.setObject(1, expected.id());
            try (var r = s.executeQuery()) {
                if (!r.next() || !expected.equals(slot(r))) throw new SecurityException("Submission authority differs");
                return Optional.ofNullable(r.getString("version_id")).map(version -> new ExactObjectRevision(
                        expected.provider(), expected.scope(), expected.physicalKey(), version, expected.size()));
            }
        }
    }

    /** Publish only a byte-verified revision while its durable writer authority remains live. */
    Winner publishVerified(Slot slot, ExactObjectRevision receipt, String observedSha) {
        slot.require(receipt);
        if (!Sha256Digests.equalSha256(slot.sha256(), observedSha)) {
            throw new IllegalArgumentException("Physical content differs from admitted digest");
        }
        return transaction(db, c -> {
            requireAuthority(c, slot, false);
            var held = lock(c, slot);
            if (!receipt.versionId().equals(held.version())) throw new IllegalStateException("Unacknowledged revision");
            try (var s = c.prepareStatement("""
                    INSERT INTO shuffle_object_publication(shuffle_id,logical_key,submission_id) VALUES(?,?,?)
                    ON CONFLICT (shuffle_id,logical_key) DO NOTHING
                    """)) {
                s.setString(1, slot.shuffle());
                s.setString(2, slot.logical());
                s.setObject(3, slot.id());
                s.executeUpdate();
            }
            // Separate statement observes a concurrent transaction's winning row under READ COMMITTED.
            Winner winner = find(c, slot.shuffle(), slot.logical()).orElseThrow();
            if (winner.slot().provider() != slot.provider()
                    || !Sha256Digests.equalSha256(winner.slot().scope(), slot.scope())
                    || winner.slot().size() != slot.size()
                    || !Sha256Digests.equalSha256(winner.slot().sha256(), slot.sha256())) {
                throw new IllegalStateException("Logical shuffle object has a conflicting publication");
            }
            // Row locks serialize ownership changes, not wall time. Do not publish if the
            // authorization expired while waiting for the unique-key CAS.
            requireAuthority(c, slot, false);
            transition(c, slot, winner.slot().id().equals(slot.id()) ? "PUBLISHED" : "SUPERSEDED", receipt.versionId());
            return winner;
        });
    }

    Optional<Winner> find(String shuffle, String logical) {
        return read(db, c -> find(c, shuffle, logical));
    }

    private static Optional<Winner> find(Connection c, String shuffle, String logical) throws SQLException {
        try (var s = c.prepareStatement("""
                SELECT s.* FROM shuffle_object_publication p JOIN shuffle_object_submission s USING(submission_id)
                WHERE p.shuffle_id=? AND p.logical_key=?
                """)) {
            s.setString(1, shuffle);
            s.setString(2, logical);
            try (var r = s.executeQuery()) {
                if (!r.next()) return Optional.empty();
                var slot = slot(r);
                return Optional.of(new Winner(slot, new ExactObjectRevision(slot.provider(), slot.scope(),
                        slot.physicalKey(), r.getString("version_id"), slot.size())));
            }
        }
    }

    static Slot slot(ResultSet r) throws SQLException {
        var admission = new Admission(r.getObject("allocation_incarnation", UUID.class), r.getString("query_id"),
                r.getString("writer_id"), r.getString("writer_incarnation"), r.getLong("writer_fence"));
        return new Slot(r.getObject("submission_id", UUID.class), r.getObject("reservation_id", UUID.class), admission,
                r.getString("shuffle_id"), r.getString("logical_key"), StorageType.valueOf(r.getString("provider")),
                r.getString("scope_sha256"), r.getString("physical_key"), r.getLong("size_bytes"),
                r.getString("sha256"), r.getShort("retirement_protocol"));
    }

    private record Held(String stage, String version) {}

    private static Held lock(Connection c, Slot expected) throws SQLException {
        try (var s = c.prepareStatement("SELECT * FROM shuffle_object_submission WHERE submission_id=? FOR UPDATE")) {
            s.setObject(1, expected.id());
            try (var r = s.executeQuery()) {
                if (!r.next() || !expected.equals(slot(r))) throw new SecurityException("Submission authority differs");
                return new Held(r.getString("stage"), r.getString("version_id"));
            }
        }
    }

    private static void transition(Connection c, Slot slot, String stage, String version) throws SQLException {
        try (var s = c.prepareStatement(
                "UPDATE shuffle_object_submission SET stage=?,version_id=? WHERE submission_id=?")) {
            s.setString(1, stage);
            s.setString(2, version);
            s.setObject(3, slot.id());
            if (s.executeUpdate() != 1) throw new IllegalStateException("Submission disappeared under lock");
        }
    }

    private static void requireRoute(Connection c, Slot slot) throws SQLException {
        try (var s = c.prepareStatement("""
                INSERT INTO shuffle_reserved_route (shuffle_id, provider, scope_sha256) VALUES(?,?,?)
                ON CONFLICT (shuffle_id) DO NOTHING
                """)) {
            s.setString(1, slot.shuffle());
            s.setString(2, slot.provider().name());
            s.setString(3, slot.scope());
            s.executeUpdate();
        }
        try (var s = c.prepareStatement(
                "SELECT provider,scope_sha256 FROM shuffle_reserved_route WHERE shuffle_id=?")) {
            s.setString(1, slot.shuffle());
            try (var r = s.executeQuery()) {
                if (!r.next() || !slot.provider().name().equals(r.getString(1))
                        || !Sha256Digests.equalSha256(slot.scope(), r.getString(2))) {
                    throw new SecurityException("Shuffle reserved object route changed");
                }
            }
        }
    }

    private static void requireAuthority(Connection c, Slot slot, boolean submitting) throws SQLException {
        if (!slot.admission().equals(authority(c, slot.reservation(), slot.shuffle(), slot.logical(), submitting))) {
            throw new SecurityException("Submission belongs to a different allocation or issuing owner");
        }
    }

    private static Admission authority(Connection c, UUID reservation, String shuffle, String logical,
            boolean submitting) throws SQLException {
        // Acquire the same execution-anchor lock as terminal sealing, THEN read fresh fence facts.
        try (var s = c.prepareStatement("""
                SELECT e.execution_id FROM public.execution_anchor e
                JOIN shuffle_allocation a ON a.query_id=e.execution_id
                WHERE a.shuffle_id=? FOR SHARE OF e
                """)) {
            s.setString(1, shuffle);
            try (var r = s.executeQuery()) {
                if (!r.next()) throw new SecurityException("Shuffle execution authority is absent");
            }
        }
        try (var s = c.prepareStatement("""
                SELECT i.object_key,a.allocation_incarnation,a.query_id,i.admission_owner,i.admission_incarnation,
                       i.admission_fence FROM shuffle_write_intent i JOIN shuffle_allocation a USING(shuffle_id)
                JOIN shuffle_query_scope q USING(query_id) JOIN public.execution_anchor e ON e.execution_id=q.query_id
                WHERE i.reservation_id=? AND i.shuffle_id=?
                  AND (CASE WHEN ? THEN i.admission_until ELSE i.recovery_after END) > clock_timestamp()
                  AND e.expires_at>clock_timestamp() AND e.recovery_drain_state=0
                  AND (e.owner_id,e.owner_incarnation,e.fencing_token)
                        =(q.owner_id,q.owner_incarnation,q.owner_fencing_token)
                  AND (i.admission_owner,i.admission_incarnation,i.admission_fence)
                        =(q.owner_id,q.owner_incarnation,q.owner_fencing_token)
                  AND i.admission_allocation=a.allocation_incarnation AND q.state='ACTIVE'
                  AND (a.state='REGISTERED' OR (a.state='FINALIZED' AND right(i.object_key,1)<>'/'))
                  AND NOT EXISTS (SELECT 1 FROM shuffle_cleanup_intent x WHERE x.query_id=q.query_id)
                  AND NOT EXISTS (SELECT 1 FROM shuffle_uncertain_write_tombstone t WHERE t.shuffle_id=i.shuffle_id)
                FOR SHARE OF q,a,i
                """)) {
            s.setObject(1, reservation);
            s.setString(2, shuffle);
            s.setBoolean(3, submitting);
            try (var r = s.executeQuery()) {
                if (!r.next()) throw new SecurityException("Shuffle write reservation is expired or fenced");
                String permitted = r.getString(1);
                boolean authorized = permitted.endsWith("/") ? logical.startsWith(permitted)
                        : logical.equals(permitted);
                if (!authorized) throw new SecurityException("Logical object outside reservation scope");
                return new Admission(r.getObject("allocation_incarnation", UUID.class), r.getString("query_id"),
                        r.getString("admission_owner"), r.getString("admission_incarnation"),
                        r.getLong("admission_fence"));
            }
        }
    }
}
