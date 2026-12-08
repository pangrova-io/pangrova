package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.file.ExactObjectRevision;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Private independently committed metadata segments. Only their frozen V253 seal becomes readable. */
final class JdbcDatasetPhysicalManifestIntakes {
    private static final Duration LEASE = Duration.ofMinutes(5);

    private JdbcDatasetPhysicalManifestIntakes() {}

    record Claim(Key key, String buildId, String logicalManifestSha256, String storageScopeSha256) {}

    record Progress(int segments, int members, long retainedBytes) {
        static Progress empty() { return new Progress(0, 0, 0); }
    }

    record StagedMember(DatasetPhysicalManifest.Member member, ExactObjectRevision revision, long retainedBytes) {}

    record Segment(Progress before, List<StagedMember> members, long retainedBytes) {
        Segment {
            members = List.copyOf(members);
            if (members.isEmpty() || members.size() > DatasetPhysicalManifest.MAX_PAGE_MEMBERS
                    || retainedBytes <= 0 || retainedBytes > DatasetPhysicalManifest.MAX_PAGE_BYTES
                    || members.stream().mapToLong(StagedMember::retainedBytes).sum() != retainedBytes) {
                throw new IllegalArgumentException("Invalid physical Dataset intake segment");
            }
        }

        Progress after() {
            return new Progress(Math.addExact(before.segments(), 1),
                    Math.addExact(before.members(), members.size()),
                    Math.addExact(before.retainedBytes(), retainedBytes));
        }
    }

    /** Caller must lock and revalidate the exact published Dataset owner first. */
    static Claim open(Connection connection, Version version, String scope, Instant now) throws SQLException {
        var key = version.definition().key();
        try (var delete = connection.prepareStatement("DELETE FROM dataset_physical_manifest_intakes"
                + WHERE_KEY + " AND lease_until<=?")) {
            setInstant(delete, bindKey(delete, key, 1), now);
            delete.executeUpdate();
        }
        var claim = new Claim(key, UUID.randomUUID().toString(),
                version.snapshot().orElseThrow().manifestSha256(), scope);
        try (var insert = connection.prepareStatement("""
                INSERT INTO dataset_physical_manifest_intakes(tenant_id,catalog_name,schema_name,dataset_name,
                    version,build_id,logical_manifest_sha256,storage_scope_sha256,lease_until)
                VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING
                """)) {
            int index = bindKey(insert, key, 1);
            insert.setString(index++, claim.buildId());
            insert.setString(index++, claim.logicalManifestSha256());
            insert.setString(index++, scope);
            setInstant(insert, index, now.plus(LEASE));
            if (insert.executeUpdate() != 1) {
                throw new IllegalStateException("Physical Dataset intake is already active; retry later");
            }
        }
        return claim;
    }

    /** Requires the same live immutable version and build, and an exact expected progress vector. */
    static void append(Connection connection, Claim claim, Segment segment, Instant now) throws SQLException {
        require(connection, claim, segment.before(), false, now);
        Progress after = segment.after();
        if (after.members() > DatasetPhysicalManifest.MAX_ROOT_MEMBERS
                || after.retainedBytes() > DatasetPhysicalManifest.MAX_ROOT_BYTES) {
            throw new IllegalStateException("Physical Dataset intake exceeds its configured budget");
        }
        try (var insert = connection.prepareStatement("""
                INSERT INTO dataset_physical_manifest_intake_members(build_id,member_id,object_key,object_version,
                    data_object_id,split_base64,split_sha256,retained_bytes) VALUES(?,?,?,?,?,?,?,?)
                """)) {
            for (var entry : segment.members()) {
                var member = entry.member();
                insert.setString(1, claim.buildId());
                insert.setString(2, member.memberId());
                insert.setString(3, entry.revision().objectKey());
                insert.setString(4, entry.revision().versionId());
                insert.setString(5, member.split().dataObjectId());
                insert.setString(6, member.split().canonicalSplitBase64());
                insert.setString(7, member.split().splitSha256());
                insert.setLong(8, entry.retainedBytes());
                insert.addBatch();
            }
            if (insert.executeBatch().length != segment.members().size()) {
                throw new IllegalStateException("Physical Dataset staged member batch differs");
            }
        }
        update(connection, claim, after, false, now);
    }

    static void freeze(Connection connection, Claim claim, Progress expected, Instant now) throws SQLException {
        require(connection, claim, expected, false, now);
        update(connection, claim, expected, true, now);
    }

    static void requireFrozen(Connection connection, Claim claim, Progress expected, Instant now) throws SQLException {
        require(connection, claim, expected, true, now);
    }

    record PageProgress(int pages, int members, String previousMemberId) {}

    /** Durable exact cursor for the next independently committed physical locator page. */
    static PageProgress pageProgress(Connection connection, Claim claim) throws SQLException {
        try (var select = connection.prepareStatement("""
                SELECT prepared_page_count,prepared_member_count,prepared_last_member_id
                FROM dataset_physical_manifest_intakes WHERE build_id=?
                """)) {
            select.setString(1, claim.buildId());
            try (var row = select.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Physical Dataset intake lost its prepared pages");
                return new PageProgress(row.getInt(1), row.getInt(2), row.getString(3));
            }
        }
    }

    /** Renew only the already locked exact build; source ownership is independently revalidated. */
    static void renewFrozen(Connection connection, Claim claim, Progress progress, Instant now) throws SQLException {
        update(connection, claim, progress, true, now);
    }

    /** Lock the build row, in owner-then-build order. The reaper only needs the build lock. */
    private static void require(Connection connection, Claim claim, Progress expected, boolean frozen, Instant now)
            throws SQLException {
        try (var select = connection.prepareStatement("""
                SELECT logical_manifest_sha256,storage_scope_sha256,lease_until,
                    frozen,segment_count,member_count,retained_bytes
                FROM dataset_physical_manifest_intakes
                """ + WHERE_KEY + " AND build_id=? FOR UPDATE")) {
            select.setString(bindKey(select, claim.key(), 1), claim.buildId());
            try (var row = select.executeQuery()) {
                if (!row.next() || !getInstant(row, "lease_until").isAfter(now)
                        || !claim.logicalManifestSha256().equals(row.getString("logical_manifest_sha256"))
                        || !claim.storageScopeSha256().equals(row.getString("storage_scope_sha256"))
                        || row.getBoolean("frozen") != frozen
                        || !expected.equals(new Progress(row.getInt("segment_count"), row.getInt("member_count"),
                                row.getLong("retained_bytes")))) {
                    throw new IllegalStateException("Physical Dataset intake lost its frozen build or exact progress");
                }
            }
        }
    }

    private static void update(Connection connection, Claim claim, Progress progress, boolean frozen, Instant now)
            throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE dataset_physical_manifest_intakes
                SET segment_count=?,member_count=?,retained_bytes=?,frozen=?,lease_until=? WHERE build_id=?
                """)) {
            update.setInt(1, progress.segments());
            update.setInt(2, progress.members());
            update.setLong(3, progress.retainedBytes());
            update.setBoolean(4, frozen);
            setInstant(update, 5, now.plus(LEASE));
            update.setString(6, claim.buildId());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Physical Dataset intake lost its build");
        }
    }

    static void discard(Connection connection, Claim claim) throws SQLException {
        try (var delete = connection.prepareStatement("DELETE FROM dataset_physical_manifest_intakes"
                + WHERE_KEY + " AND build_id=?")) {
            delete.setString(bindKey(delete, claim.key(), 1), claim.buildId());
            delete.executeUpdate();
        }
    }

    static int reclaimExpired(Connection connection, int limit, Instant now) throws SQLException {
        try (var delete = connection.prepareStatement("""
                DELETE FROM dataset_physical_manifest_intakes target USING (
                    SELECT build_id FROM dataset_physical_manifest_intakes
                    WHERE lease_until<=? ORDER BY lease_until,build_id LIMIT ? FOR UPDATE SKIP LOCKED
                ) expired WHERE target.build_id=expired.build_id
                """)) {
            setInstant(delete, 1, now);
            delete.setInt(2, limit);
            return delete.executeUpdate();
        }
    }

    @FunctionalInterface
    interface SegmentSink {
        void append(Segment segment);
    }

    /** One page-sized input segment. The total budget remains independent of segment memory. */
    static final class Writer {
        private final DatasetPhysicalManifest.MemberVerifier verifier;
        private final SegmentSink sink;
        private final List<StagedMember> members = new ArrayList<>();
        private Progress progress = Progress.empty();
        private long bytes;
        private boolean failed;

        Writer(DatasetPhysicalManifest.MemberVerifier verifier, SegmentSink sink) {
            this.verifier = verifier;
            this.sink = sink;
        }

        void accept(DatasetPhysicalManifest.Member member) {
            if (failed) throw new IllegalStateException("Physical Dataset intake is aborted");
            try {
                var revision = verifier.require(member);
                long cost = DatasetPhysicalManifest.retainedBytes(revision, member.split());
                if (progress.members() + members.size() >= DatasetPhysicalManifest.MAX_ROOT_MEMBERS
                        || cost > DatasetPhysicalManifest.MAX_ROOT_BYTES - progress.retainedBytes() - bytes
                        || cost <= 0 || cost > DatasetPhysicalManifest.MAX_PAGE_BYTES) {
                    throw new IllegalStateException("Physical Dataset intake exceeds its configured budget");
                }
                if (members.size() == DatasetPhysicalManifest.MAX_PAGE_MEMBERS
                        || cost > DatasetPhysicalManifest.MAX_PAGE_BYTES - bytes) flush();
                members.add(new StagedMember(member, revision, cost));
                bytes += cost;
            } catch (RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        Progress finish() {
            if (failed) throw new IllegalStateException("Physical Dataset intake is aborted");
            flush();
            return progress;
        }

        private void flush() {
            if (members.isEmpty()) return;
            var segment = new Segment(progress, members, bytes);
            sink.append(segment);
            progress = segment.after();
            members.clear();
            bytes = 0;
        }
    }
}
