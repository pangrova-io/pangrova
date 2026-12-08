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

/**
 * Publish the complete frozen intake in one lifecycle transaction. Each descriptor segment was
 * staged independently; only the existing immutable V253 page/header seal becomes readable.
 */
final class JdbcDatasetPhysicalManifestSeal {
    private static final int DIGEST_FETCH = 256;

    private JdbcDatasetPhysicalManifestSeal() {}

    static DatasetPhysicalManifest.Header seal(Connection connection, Version version,
            JdbcDatasetPhysicalManifestIntakes.Claim claim, JdbcDatasetPhysicalManifestIntakes.Progress progress,
            Clock clock) throws SQLException {
        String storageScopeSha256 = claim.storageScopeSha256();
        JdbcDatasetPhysicalManifestIntakes.requireFrozen(connection, claim, progress, clock.instant());
        var key = version.definition().key();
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
        var header = new DatasetPhysicalManifest.Header(
                digest(connection, identity, claim.buildId(), progress), identity.logicalManifestSha256(),
                identity.storageScopeSha256(), progress.members());
        int pages = writePages(connection, version, header, claim.buildId());
        var sealedAt = clock.instant();
        if (!version.definition().retentionUntil().isAfter(sealedAt)) {
            throw new IllegalStateException("Physical Dataset retention expired during manifest preparation");
        }
        JdbcDatasetPhysicalManifests.insertHeader(connection, key, header, pages, sealedAt);
        return header;
    }

    /** The complete seal hash uses the original version and ordered member IDs, not descriptor heap state. */
    private static String digest(Connection connection, DatasetPhysicalManifest.PlanIdentity identity,
            String buildId, JdbcDatasetPhysicalManifestIntakes.Progress progress) throws SQLException {
        var hash = identity.begin(progress.members());
        int actual = 0;
        long retainedBytes = 0;
        try (var statement = connection.prepareStatement("""
                SELECT member_id,retained_bytes FROM dataset_physical_manifest_intake_members
                WHERE build_id=? ORDER BY member_id
                """)) {
            statement.setString(1, buildId);
            statement.setFetchSize(DIGEST_FETCH);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    Sha256Digests.updateUtf8Frame(hash, rows.getString(1));
                    actual++;
                    retainedBytes += rows.getLong(2);
                }
            }
        }
        if (actual != progress.members() || retainedBytes != progress.retainedBytes()) {
            throw new IllegalStateException("Physical Dataset staging count differs from its complete commitment");
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    /**
     * Determine the next actual page using a skinny ordered scan before fetching descriptor payloads.
     * The payload query is bounded by the page's exact member count and retained bytes, independently
     * of aggregate manifest size and descriptor-size skew. The exact frozen intake is locked.
     */
    private static int writePages(Connection connection, Version version, DatasetPhysicalManifest.Header header,
            String buildId) throws SQLException {
        var key = version.definition().key();
        int ordinal = 0;
        int count = 0;
        String previous = "";
        try (var keys = connection.prepareStatement("""
                SELECT member_id,retained_bytes
                FROM dataset_physical_manifest_intake_members
                WHERE build_id=? AND member_id>? ORDER BY member_id LIMIT ?
                """);
                var payload = connection.prepareStatement("""
                SELECT member_id,data_object_id,split_base64,split_sha256,retained_bytes
                FROM dataset_physical_manifest_intake_members
                WHERE build_id=? AND member_id>? AND member_id<=? ORDER BY member_id LIMIT ?
                """)) {
            keys.setString(1, buildId);
            keys.setInt(3, DatasetPhysicalManifest.MAX_PAGE_MEMBERS);
            payload.setString(1, buildId);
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
        keys.setString(2, previous);
        try (var rows = keys.executeQuery()) {
            while (rows.next()) {
                if (!window.accept(rows.getString(1), rows.getLong(2))) break;
            }
        }
        return window.bounds();
    }

    private static List<DatasetPhysicalManifest.Member> readWindow(PreparedStatement payload,
            String previous, DatasetPhysicalPageWindow.Bounds expected) throws SQLException {
        payload.setString(2, previous);
        payload.setString(3, expected.lastMemberId());
        payload.setInt(4, expected.memberCount());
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
