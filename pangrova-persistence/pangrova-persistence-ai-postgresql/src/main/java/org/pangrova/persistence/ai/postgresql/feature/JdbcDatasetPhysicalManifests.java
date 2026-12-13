package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetPhysicalPageCodec;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Complete one bounded physical descriptor seal under the original retained Dataset row lock. */
final class JdbcDatasetPhysicalManifests {
    private static final String SELECT_SEALED_PAGE = """
            SELECT p.*, (p.ordinal=m.page_count-1) AS final_page
            FROM dataset_physical_split_pages p JOIN dataset_physical_split_manifests m
            USING (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)
            """ + WHERE_KEY + " AND m.publication_state='SEALED'";

    private JdbcDatasetPhysicalManifests() {}

    static DatasetPhysicalManifest.Header seal(Connection connection, Version version,
            DatasetPhysicalManifest.Header header, DatasetPhysicalManifest.Pages source, Instant now)
            throws SQLException {
        var key = version.definition().key();
        // The bounded pre-materialized path is not an owner of a concurrent durable preparation.
        try (var statement = connection.prepareStatement(
                "SELECT 1 FROM dataset_physical_split_manifests" + WHERE_KEY + " AND publication_state='PREPARING'")) {
            bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("Physical Dataset has an active page preparation");
            }
        }
        var logical = JdbcDatasetDefinitions.requireLogical(connection, key);
        var verification = new DatasetPhysicalManifest.Verification(header, version, logical.normalizedPlanSha256());
        var existing = find(connection, key);
        if (existing.isPresent() && !existing.orElseThrow().equals(header)) {
            throw new IllegalStateException("Physical Dataset manifest differs from its existing immutable seal");
        }
        var aborted = new java.util.concurrent.atomic.AtomicBoolean();
        source.visit(page -> {
            if (aborted.get()) throw new IllegalStateException("Physical Dataset manifest seal is aborted");
            verification.accept(page);
            try {
                if (existing.isPresent()) {
                    if (!page(connection, key, header.planSha256(), page.previousMemberId())
                            .orElseThrow().page().equals(page)) {
                        throw new IllegalStateException(
                                "Physical Dataset manifest page differs from its sealed replay");
                    }
                } else {
                    insertPage(connection, key, page);
                }
            } catch (SQLException | IOException failure) {
                aborted.set(true);
                throw new IllegalStateException("Cannot record physical Dataset manifest page", failure);
            } catch (RuntimeException | Error failure) {
                aborted.set(true);
                throw failure;
            }
        });
        if (aborted.get()) throw new IllegalStateException("Physical Dataset manifest seal is aborted");
        int pageCount = verification.finish();
        if (existing.isEmpty()) insertHeader(connection, key, header, pageCount, now);
        return header;
    }

    static void insertHeader(Connection connection, Key key, DatasetPhysicalManifest.Header header,
            int pageCount, Instant now) throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO dataset_physical_split_manifests(tenant_id,catalog_name,schema_name,dataset_name,
                    version,plan_sha256,logical_manifest_sha256,storage_scope_sha256,
                    member_count,page_count,sealed_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?)
                """)) {
            int i = bindKey(statement, key, 1);
            statement.setString(i++, header.planSha256());
            statement.setString(i++, header.logicalManifestSha256());
            statement.setString(i++, header.storageScopeSha256());
            statement.setInt(i++, header.memberCount());
            statement.setInt(i++, pageCount);
            setInstant(statement, i, now);
            statement.executeUpdate();
        }
    }

    /** Insert an invisible root owned by one frozen intake. No physical readers acquire it. */
    static boolean hasPreparedHeader(Connection connection, JdbcDatasetPhysicalManifestIntakes.Claim claim,
            DatasetPhysicalManifest.Header expected) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT intake_build_id,plan_sha256,logical_manifest_sha256,storage_scope_sha256,member_count
                FROM dataset_physical_split_manifests
                """ + WHERE_KEY + " AND publication_state='PREPARING'")) {
            bindKey(statement, claim.key(), 1);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return false;
                var stored = new DatasetPhysicalManifest.Header(rows.getString("plan_sha256"),
                        rows.getString("logical_manifest_sha256"), rows.getString("storage_scope_sha256"),
                        rows.getInt("member_count"));
                if (!claim.buildId().equals(rows.getString("intake_build_id")) || !stored.equals(expected)) {
                    throw new IllegalStateException("Prepared Dataset root differs from the frozen inventory");
                }
                return true;
            }
        }
    }

    static void prepareHeader(Connection connection, JdbcDatasetPhysicalManifestIntakes.Claim claim,
            DatasetPhysicalManifest.Header header) throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO dataset_physical_split_manifests(tenant_id,catalog_name,schema_name,dataset_name,
                    version,plan_sha256,logical_manifest_sha256,storage_scope_sha256,
                    member_count,page_count,publication_state,intake_build_id)
                VALUES(?,?,?,?,?,?,?,?,?,0,'PREPARING',?)
                """)) {
            int i = bindKey(statement, claim.key(), 1);
            statement.setString(i++, header.planSha256());
            statement.setString(i++, header.logicalManifestSha256());
            statement.setString(i++, header.storageScopeSha256());
            statement.setInt(i++, header.memberCount());
            statement.setString(i, claim.buildId());
            statement.executeUpdate();
        }
    }

    /** A single CAS becomes visible; the SQL guard checks complete committed range progress. */
    static void publishPrepared(Connection connection, JdbcDatasetPhysicalManifestIntakes.Claim claim,
            DatasetPhysicalManifest.Header header, int pages, Instant now) throws SQLException {
        try (var statement = connection.prepareStatement("""
                UPDATE dataset_physical_split_manifests
                SET page_count=?,sealed_at=?,publication_state='SEALED',intake_build_id=NULL
                """ + WHERE_KEY + " AND publication_state='PREPARING' AND intake_build_id=? AND plan_sha256=?")) {
            statement.setInt(1, pages);
            setInstant(statement, 2, now);
            int i = bindKey(statement, claim.key(), 3);
            statement.setString(i++, claim.buildId());
            statement.setString(i, header.planSha256());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Physical Dataset manifest lost its prepared root");
            }
        }
    }

    static Optional<DatasetPhysicalManifest.Header> find(Connection connection, Key key) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT * FROM dataset_physical_split_manifests" + WHERE_KEY + " AND publication_state='SEALED'")) {
            bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(new DatasetPhysicalManifest.Header(rows.getString("plan_sha256"),
                        rows.getString("logical_manifest_sha256"), rows.getString("storage_scope_sha256"),
                        rows.getInt("member_count"))) : Optional.empty();
            }
        }
    }

    static void insertPage(Connection connection, Key key, DatasetPhysicalManifest.Page page)
            throws SQLException, IOException {
        String json = DatasetPhysicalPageCodec.writeMembers(page.members());
        try (var statement = connection.prepareStatement("""
                INSERT INTO dataset_physical_split_pages(tenant_id,catalog_name,schema_name,dataset_name,version,
                    plan_sha256,ordinal,previous_member_id,last_member_id,member_count,page_sha256,members_json)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                """)) {
            int i = bindKey(statement, key, 1);
            statement.setString(i++, page.planSha256());
            statement.setInt(i++, page.ordinal());
            statement.setString(i++, page.previousMemberId());
            statement.setString(i++, page.lastMemberId());
            statement.setInt(i++, page.members().size());
            statement.setString(i++, page.pageSha256());
            statement.setString(i, json);
            statement.executeUpdate();
        }
    }

    static Optional<DatasetPhysicalManifest.LocatedPage> page(Connection connection, Key key, String planSha,
            String previousMemberId) throws SQLException, IOException {
        try (var statement = connection.prepareStatement(SELECT_SEALED_PAGE
                + " AND plan_sha256=? AND previous_member_id=?")) {
            int i = bindKey(statement, key, 1);
            statement.setString(i++, planSha);
            statement.setString(i, previousMemberId);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                return Optional.of(new DatasetPhysicalManifest.LocatedPage(
                        readPage(rows), rows.getBoolean("final_page")));
            }
        }
    }

    /** The composite binary-collated page-ending index selects at most one bounded page. */
    static Optional<DatasetPhysicalManifest.LocatedPage> pageContaining(Connection connection, Key key,
            String planSha, String memberId) throws SQLException, IOException {
        try (var statement = connection.prepareStatement(SELECT_SEALED_PAGE + """
                 AND plan_sha256=? AND p.last_member_id COLLATE "C">=?
                 AND p.previous_member_id COLLATE "C"<?
                ORDER BY p.last_member_id COLLATE "C" LIMIT 1
                """)) {
            int i = bindKey(statement, key, 1);
            statement.setString(i++, planSha);
            statement.setString(i++, memberId);
            statement.setString(i, memberId);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var page = readPage(rows);
                if (page.members().stream().noneMatch(member -> member.memberId().equals(memberId))) {
                    return Optional.empty();
                }
                return Optional.of(new DatasetPhysicalManifest.LocatedPage(page, rows.getBoolean("final_page")));
            }
        }
    }

    private static DatasetPhysicalManifest.Page readPage(java.sql.ResultSet rows) throws SQLException, IOException {
        List<DatasetPhysicalManifest.Member> members =
                DatasetPhysicalPageCodec.readMembers(rows.getString("members_json"));
        var page = new DatasetPhysicalManifest.Page(rows.getString("plan_sha256"), rows.getInt("ordinal"),
                rows.getString("previous_member_id"), members, rows.getString("page_sha256"));
        if (!page.lastMemberId().equals(rows.getString("last_member_id"))
                || page.members().size() != rows.getInt("member_count")) {
            throw new IllegalStateException("Stored physical Dataset page index differs from its exact payload");
        }
        return page;
    }
}
