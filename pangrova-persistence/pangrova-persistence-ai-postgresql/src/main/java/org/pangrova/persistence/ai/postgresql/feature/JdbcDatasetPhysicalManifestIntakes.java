package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.ai.control.feature.DatasetPhysicalLocator;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.canonicalInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Private independently committed metadata segments. Only their frozen V253 seal becomes readable. */
final class JdbcDatasetPhysicalManifestIntakes {
    private static final Duration LEASE = Duration.ofMinutes(5);

    private JdbcDatasetPhysicalManifestIntakes() {}

    /** One sequential writer owns this token. Takeover keeps the build ID but advances the lease. */
    static final class Claim {
        private final Key key;
        private final String buildId;
        private final String logicalManifestSha256;
        private final String storageScopeSha256;
        private Instant leaseUntil;

        private Claim(Version version, String buildId, String scope, Instant leaseUntil) {
            key = version.definition().key();
            this.buildId = buildId;
            logicalManifestSha256 = version.snapshot().orElseThrow().manifestSha256();
            storageScopeSha256 = scope;
            this.leaseUntil = leaseUntil;
        }

        Key key() { return key; }
        String buildId() { return buildId; }
        String logicalManifestSha256() { return logicalManifestSha256; }
        String storageScopeSha256() { return storageScopeSha256; }
        Instant leaseUntil() { return leaseUntil; }
    }

    record Frozen(Claim claim, Progress progress) {}

    record Progress(int segments, int members, long retainedBytes) {
        static Progress empty() { return new Progress(0, 0, 0); }
    }

    record StagedMember(DatasetPhysicalManifest.Member member, int occurrenceId,
            DatasetPhysicalLocator.Identity locator, long retainedBytes) {}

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

    /**
     * Avoid connector enumeration while this exact owner's previous private
     * build exists. Only explicit recovery may claim a frozen build.
     * Caller holds the existing lifecycle row lock; open still arbitrates
     * competing first seals after the connector enumeration.
     */
    static void requireAvailable(Connection connection, Key key) throws SQLException {
        try (var select = connection.prepareStatement(
                "SELECT 1 FROM dataset_physical_manifest_intakes" + WHERE_KEY)) {
            bindKey(select, key, 1);
            try (var rows = select.executeQuery()) {
                if (rows.next()) throw pendingIntake();
            }
        }
    }

    private static IllegalStateException pendingIntake() {
        return new IllegalStateException("Physical Dataset intake is already active or awaiting cleanup; retry later");
    }

    /** Caller must lock and revalidate the exact published Dataset owner first. */
    static Claim open(Connection connection, Version version, String scope, Instant now) throws SQLException {
        var key = version.definition().key();
        var claim = new Claim(version, UUID.randomUUID().toString(), scope, canonicalInstant(now.plus(LEASE)));
        try (var insert = connection.prepareStatement("""
                INSERT INTO dataset_physical_manifest_intakes(tenant_id,catalog_name,schema_name,dataset_name,
                    version,build_id,logical_manifest_sha256,storage_scope_sha256,lease_until)
                VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING
                """)) {
            int index = bindKey(insert, key, 1);
            insert.setString(index++, claim.buildId());
            insert.setString(index++, claim.logicalManifestSha256());
            insert.setString(index++, scope);
            setInstant(insert, index, claim.leaseUntil());
            if (insert.executeUpdate() != 1) {
                throw pendingIntake();
            }
        }
        return claim;
    }

    /** Owner lock first. Whichever locks the intake first wins between recovery and reclamation. */
    static Optional<Frozen> resume(Connection connection, Version version, String scope, Instant now)
            throws SQLException {
        try (var select = connection.prepareStatement("""
                SELECT build_id,logical_manifest_sha256,storage_scope_sha256,lease_until,
                    frozen,segment_count,member_count,retained_bytes,reclaiming
                FROM dataset_physical_manifest_intakes
                """ + WHERE_KEY + " FOR UPDATE")) {
            bindKey(select, version.definition().key(), 1);
            try (var row = select.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var claim = new Claim(version, row.getString("build_id"), scope, getInstant(row, "lease_until"));
                if (row.getBoolean("reclaiming") || !row.getBoolean("frozen") || claim.leaseUntil().isAfter(now)) {
                    throw pendingIntake();
                }
                if (!claim.logicalManifestSha256().equals(row.getString("logical_manifest_sha256"))
                        || !scope.equals(row.getString("storage_scope_sha256"))) {
                    throw new IllegalStateException("Frozen Dataset intake differs from its retained publication");
                }
                var progress = new Progress(row.getInt("segment_count"), row.getInt("member_count"),
                        row.getLong("retained_bytes"));
                update(connection, claim, progress, true, now);
                return Optional.of(new Frozen(claim, progress));
            }
        }
    }

    /** Requires the same live immutable version and build, and an exact expected progress vector. */
    static void append(Connection connection, Claim claim, Segment segment, Instant now) throws SQLException {
        require(connection, claim, segment.before(), false, now);
        Progress after = segment.after();
        if (after.members() > DatasetPhysicalManifest.MAX_ROOT_MEMBERS
                || after.retainedBytes() > DatasetPhysicalManifest.MAX_ROOT_BYTES) {
            throw new IllegalStateException("Physical Dataset intake exceeds its configured budget");
        }
        insertMembers(connection, claim.buildId(), segment.members());
        update(connection, claim, after, false, now);
    }

    /**
     * Send the already bounded intake segment as one fixed SQL statement. Parallel typed arrays
     * preserve the row fields and the original transaction, exact member count and unique constraints.
     */
    private static void insertMembers(Connection connection, String buildId, List<StagedMember> members)
            throws SQLException {
        int count = members.size();
        String[] ids = new String[count];
        Integer[] occurrences = new Integer[count];
        String[] domains = new String[count];
        String[] keys = new String[count];
        String[] revisions = new String[count];
        String[] objects = new String[count];
        String[] descriptors = new String[count];
        String[] digests = new String[count];
        long[] retained = new long[count];
        for (int index = 0; index < count; index++) {
            var entry = members.get(index);
            var member = entry.member();
            ids[index] = member.memberId();
            occurrences[index] = entry.occurrenceId();
            domains[index] = entry.locator().domain().name();
            keys[index] = entry.locator().key();
            revisions[index] = entry.locator().revision();
            objects[index] = member.split().dataObjectId();
            descriptors[index] = member.split().canonicalSplitBase64();
            digests[index] = member.split().splitSha256();
            retained[index] = entry.retainedBytes();
        }
        try (var insert = connection.prepareStatement("""
                INSERT INTO dataset_physical_manifest_intake_members(build_id,member_id,occurrence_id,
                    locator_domain,locator_key,locator_revision,data_object_id,split_base64,split_sha256,retained_bytes)
                SELECT ?,batch.* FROM unnest(?::text[],?::integer[],?::text[],?::text[],?::text[],?::text[],
                    ?::text[],?::text[],?::bigint[])
                    AS batch(member_id,occurrence_id,locator_domain,locator_key,locator_revision,data_object_id,
                        split_base64,split_sha256,retained_bytes)
                """)) {
            insert.setString(1, buildId);
            insert.setObject(2, ids);
            insert.setObject(3, occurrences);
            insert.setObject(4, domains);
            insert.setObject(5, keys);
            insert.setObject(6, revisions);
            insert.setObject(7, objects);
            insert.setObject(8, descriptors);
            insert.setObject(9, digests);
            insert.setObject(10, retained);
            if (insert.executeUpdate() != count) {
                throw new IllegalStateException("Physical Dataset staged member batch differs");
            }
        }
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
                    frozen,segment_count,member_count,retained_bytes,reclaiming
                FROM dataset_physical_manifest_intakes
                """ + WHERE_KEY + " AND build_id=? FOR UPDATE")) {
            select.setString(bindKey(select, claim.key(), 1), claim.buildId());
            try (var row = select.executeQuery()) {
                if (!row.next() || row.getBoolean("reclaiming") || !claim.leaseUntil().isAfter(now)
                        || !claim.leaseUntil().equals(getInstant(row, "lease_until"))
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
        Instant until = canonicalInstant(now.plus(LEASE));
        if (until.isBefore(claim.leaseUntil())) until = claim.leaseUntil();
        try (var update = connection.prepareStatement("""
                UPDATE dataset_physical_manifest_intakes
                SET segment_count=?,member_count=?,retained_bytes=?,frozen=?,lease_until=?
                WHERE build_id=? AND lease_until=? AND NOT reclaiming
                """)) {
            update.setInt(1, progress.segments());
            update.setInt(2, progress.members());
            update.setLong(3, progress.retainedBytes());
            update.setBoolean(4, frozen);
            setInstant(update, 5, until);
            update.setString(6, claim.buildId());
            setInstant(update, 7, claim.leaseUntil());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Physical Dataset intake lost its build");
            claim.leaseUntil = until;
        }
    }

    static void discard(Connection connection, Claim claim) throws SQLException {
        JdbcDatasetPhysicalManifestReclamation.discard(connection, claim);
    }

    static int reclaimExpired(Connection connection, int limit, Instant now) throws SQLException {
        return JdbcDatasetPhysicalManifestReclamation.reclaimExpired(connection, limit, now);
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
                var verified = verifier.verify(member);
                var locator = verified.locator();
                long cost = locator.retainedBytes(member.split());
                if (progress.members() + members.size() >= DatasetPhysicalManifest.MAX_ROOT_MEMBERS
                        || cost > DatasetPhysicalManifest.MAX_ROOT_BYTES - progress.retainedBytes() - bytes
                        || cost <= 0 || cost > DatasetPhysicalManifest.MAX_PAGE_BYTES) {
                    throw new IllegalStateException("Physical Dataset intake exceeds its configured budget");
                }
                if (members.size() == DatasetPhysicalManifest.MAX_PAGE_MEMBERS
                        || cost > DatasetPhysicalManifest.MAX_PAGE_BYTES - bytes) flush();
                members.add(new StagedMember(member, verified.occurrenceId(), locator.identity(), cost));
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
