package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.page.GenerationSplit;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/**
 * A transaction-private external member sort: one bounded JDBC input batch, a skinny ordered
 * digest scan, and one bounded descriptor output page. The temporary rows never become user
 * metadata or a read grant; only the existing immutable V253 seal commits.
 */
final class JdbcDatasetPhysicalManifestSeal {
    private static final int DIGEST_FETCH = 256;

    private JdbcDatasetPhysicalManifestSeal() {}

    static DatasetPhysicalManifest.Header seal(Connection connection, Version version,
            String storageScopeSha256, DatasetPhysicalManifest.Members source, Clock clock) throws SQLException {
        Objects.requireNonNull(source);
        var key = version.definition().key();
        var verifier = new DatasetPhysicalManifest.MemberVerifier(version, storageScopeSha256);
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        var identity = DatasetPhysicalManifest.PlanIdentity.forVersion(
                version, logical.normalizedPlanSha256(), storageScopeSha256);
        var existing = JdbcDatasetPhysicalManifests.find(connection, key);
        if (existing.isPresent()) {
            var header = existing.orElseThrow();
            if (!header.logicalManifestSha256().equals(identity.logicalManifestSha256())
                    || !header.storageScopeSha256().equals(identity.storageScopeSha256())) {
                throw new IllegalStateException("Physical Dataset manifest differs from its existing immutable seal");
            }
            // Same row lock serializes first publication; a concurrent opener reuses the seal.
            return header;
        }
        createStaging(connection);
        int count;
        try (var insert = connection.prepareStatement("""
                INSERT INTO pg_temp.dataset_physical_member_staging(member_id,object_key,object_version,
                    data_object_id,split_base64,split_sha256,retained_bytes)
                VALUES(?,?,?,?,?,?,?)
                """)) {
            var intake = new Intake(insert, verifier);
            source.visit(intake::accept);
            count = intake.finish();
        }
        var header = new DatasetPhysicalManifest.Header(
                digest(connection, identity, count), identity.logicalManifestSha256(),
                identity.storageScopeSha256(), count);
        int pages = writePages(connection, version, header);
        var sealedAt = clock.instant();
        if (!version.definition().retentionUntil().isAfter(sealedAt)) {
            throw new IllegalStateException("Physical Dataset retention expired during manifest preparation");
        }
        JdbcDatasetPhysicalManifests.insertHeader(connection, key, header, pages, sealedAt);
        return header;
    }

    private static void createStaging(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.executeUpdate("""
                    CREATE TEMP TABLE dataset_physical_member_staging (
                        member_id VARCHAR(64) COLLATE "C" PRIMARY KEY,
                        object_key TEXT COLLATE "C" NOT NULL,
                        object_version TEXT COLLATE "C" NOT NULL,
                        data_object_id TEXT NOT NULL, split_base64 TEXT NOT NULL,
                        split_sha256 VARCHAR(64) NOT NULL, retained_bytes BIGINT NOT NULL,
                        UNIQUE(object_key,object_version)
                    ) ON COMMIT DROP
                    """);
        }
    }

    /** Bound the driver's queued parameters by both descriptor count and actual retained bytes. */
    private static final class Intake {
        private final PreparedStatement insert;
        private final DatasetPhysicalManifest.MemberVerifier verifier;
        private long bytes;
        private long pendingBytes;
        private int count;
        private int pendingCount;
        private boolean failed;

        Intake(PreparedStatement insert, DatasetPhysicalManifest.MemberVerifier verifier) {
            this.insert = insert;
            this.verifier = verifier;
        }

        void accept(DatasetPhysicalManifest.Member member) {
            if (failed) throw new IllegalStateException("Physical Dataset member staging is aborted");
            try {
                var revision = verifier.require(member);
                long cost = DatasetPhysicalManifest.retainedBytes(revision, member.split());
                if (count >= DatasetPhysicalManifest.MAX_MEMBERS
                        || cost > DatasetPhysicalManifest.MAX_PLAN_BYTES - bytes
                        || cost > DatasetPhysicalManifest.MAX_PAGE_BYTES) {
                    throw new IllegalStateException("Physical Dataset member staging exceeds its configured budget");
                }
                if (pendingCount == DatasetPhysicalManifest.MAX_PAGE_MEMBERS
                        || cost > DatasetPhysicalManifest.MAX_PAGE_BYTES - pendingBytes) {
                    flush();
                }
                insert.setString(1, member.memberId());
                insert.setString(2, revision.objectKey());
                insert.setString(3, revision.versionId());
                insert.setString(4, member.split().dataObjectId());
                insert.setString(5, member.split().canonicalSplitBase64());
                insert.setString(6, member.split().splitSha256());
                insert.setLong(7, cost);
                insert.addBatch();
                bytes += cost;
                pendingBytes += cost;
                count++;
                pendingCount++;
            } catch (SQLException failure) {
                failed = true;
                throw new IllegalStateException("Cannot stage exact physical Dataset member", failure);
            } catch (RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        private void flush() throws SQLException {
            if (pendingCount == 0) return;
            var updated = insert.executeBatch();
            if (updated.length != pendingCount) {
                throw new IllegalStateException("Physical Dataset staged member count differs from its batch");
            }
            insert.clearBatch();
            pendingCount = 0;
            pendingBytes = 0;
        }

        int finish() throws SQLException {
            if (failed) throw new IllegalStateException("Physical Dataset member staging is aborted");
            flush();
            return count;
        }
    }

    /** The complete seal hash uses the original version and ordered member IDs, not descriptor heap state. */
    private static String digest(Connection connection, DatasetPhysicalManifest.PlanIdentity identity,
            int count) throws SQLException {
        var hash = identity.begin(count);
        int actual = 0;
        try (var statement = connection.prepareStatement("""
                SELECT member_id FROM pg_temp.dataset_physical_member_staging ORDER BY member_id
                """)) {
            statement.setFetchSize(DIGEST_FETCH);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    Sha256Digests.updateUtf8Frame(hash, rows.getString(1));
                    actual++;
                }
            }
        }
        if (actual != count) {
            throw new IllegalStateException("Physical Dataset staging count differs from its complete commitment");
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    /**
     * Determine the next actual page using a skinny ordered scan before fetching descriptor payloads.
     * The payload query is bounded by the page's exact member count and retained bytes, independently
     * of aggregate manifest size and descriptor-size skew. The temporary table is transaction-private.
     */
    private static int writePages(Connection connection, Version version, DatasetPhysicalManifest.Header header)
            throws SQLException {
        var key = version.definition().key();
        int ordinal = 0;
        int count = 0;
        String previous = "";
        try (var keys = connection.prepareStatement("""
                SELECT member_id,retained_bytes
                FROM pg_temp.dataset_physical_member_staging
                WHERE member_id>? ORDER BY member_id LIMIT ?
                """);
                var payload = connection.prepareStatement("""
                SELECT member_id,data_object_id,split_base64,split_sha256,retained_bytes
                FROM pg_temp.dataset_physical_member_staging
                WHERE member_id>? AND member_id<=? ORDER BY member_id LIMIT ?
                """)) {
            keys.setInt(2, DatasetPhysicalManifest.MAX_PAGE_MEMBERS);
            while (true) {
                var bounds = nextWindow(keys, previous);
                if (bounds.memberCount() == 0) break;
                if (bounds.memberCount() > header.memberCount() - count) {
                    throw new IllegalStateException("Physical Dataset page count exceeds its staged seal");
                }
                var members = readWindow(payload, previous, bounds);
                var page = DatasetPhysicalManifest.Page.of(header.planSha256(), ordinal, previous, members);
                try {
                    JdbcDatasetPhysicalManifests.insertPage(connection, key, page);
                } catch (IOException failure) {
                    throw new IllegalStateException("Cannot persist staged physical Dataset page", failure);
                }
                previous = page.lastMemberId();
                ordinal++;
                count += bounds.memberCount();
            }
        }
        if (count != header.memberCount()) {
            throw new IllegalStateException("Physical Dataset page member count differs from its staged seal");
        }
        return ordinal;
    }

    private static DatasetPhysicalPageWindow.Bounds nextWindow(PreparedStatement keys, String previous)
            throws SQLException {
        var window = pageWindow(previous);
        keys.setString(1, previous);
        try (var rows = keys.executeQuery()) {
            while (rows.next()) {
                if (!window.accept(rows.getString(1), rows.getLong(2))) break;
            }
        }
        return window.bounds();
    }

    private static List<DatasetPhysicalManifest.Member> readWindow(PreparedStatement payload,
            String previous, DatasetPhysicalPageWindow.Bounds expected) throws SQLException {
        payload.setString(1, previous);
        payload.setString(2, expected.lastMemberId());
        payload.setInt(3, expected.memberCount());
        var window = pageWindow(previous);
        var members = new ArrayList<DatasetPhysicalManifest.Member>(expected.memberCount());
        try (var rows = payload.executeQuery()) {
            while (rows.next()) {
                var id = rows.getString(1);
                long cost = rows.getLong(5);
                if (!window.accept(id, cost)) {
                    throw new IllegalStateException("Physical Dataset payload exceeds its planned page");
                }
                members.add(new DatasetPhysicalManifest.Member(id, new GenerationSplit(
                        rows.getString(2), rows.getString(3), rows.getString(4))));
            }
        }
        if (!expected.equals(window.bounds())) {
            throw new IllegalStateException("Physical Dataset payload differs from its planned page");
        }
        return members;
    }

    private static DatasetPhysicalPageWindow pageWindow(String previous) {
        return new DatasetPhysicalPageWindow(previous,
                DatasetPhysicalManifest.MAX_PAGE_MEMBERS, DatasetPhysicalManifest.MAX_PAGE_BYTES);
    }
}
