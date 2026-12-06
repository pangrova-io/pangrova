package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.json.CanonicalJsonMapper;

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
    private JdbcDatasetPhysicalManifests() {}

    static DatasetPhysicalManifest.Header seal(Connection connection, Version version,
            DatasetPhysicalManifest.Header header, DatasetPhysicalManifest.Pages source, Instant now)
            throws SQLException {
        var key = version.definition().key();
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
                            .orElseThrow().equals(page)) {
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
        if (existing.isEmpty()) {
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
        return header;
    }

    static Optional<DatasetPhysicalManifest.Header> find(Connection connection, Key key) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT * FROM dataset_physical_split_manifests" + WHERE_KEY)) {
            bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(new DatasetPhysicalManifest.Header(rows.getString("plan_sha256"),
                        rows.getString("logical_manifest_sha256"), rows.getString("storage_scope_sha256"),
                        rows.getInt("member_count"))) : Optional.empty();
            }
        }
    }

    private static void insertPage(Connection connection, Key key, DatasetPhysicalManifest.Page page)
            throws SQLException, IOException {
        String json = CanonicalJsonMapper.writeValueAsString(page.members());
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

    static Optional<DatasetPhysicalManifest.Page> page(Connection connection, Key key, String planSha,
            String previousMemberId) throws SQLException, IOException {
        try (var statement = connection.prepareStatement("SELECT * FROM dataset_physical_split_pages" + WHERE_KEY
                + " AND plan_sha256=? AND previous_member_id=?")) {
            int i = bindKey(statement, key, 1);
            statement.setString(i++, planSha);
            statement.setString(i, previousMemberId);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                List<DatasetPhysicalManifest.Member> members = CanonicalJsonMapper.readValue(
                        rows.getString("members_json"),
                        new com.fasterxml.jackson.core.type.TypeReference<List<DatasetPhysicalManifest.Member>>() {});
                var page = new DatasetPhysicalManifest.Page(planSha, rows.getInt("ordinal"), previousMemberId, members,
                        rows.getString("page_sha256"));
                if (!page.lastMemberId().equals(rows.getString("last_member_id"))
                        || page.members().size() != rows.getInt("member_count")) {
                    throw new IllegalStateException(
                            "Stored physical Dataset page index differs from its exact payload");
                }
                return Optional.of(page);
            }
        }
    }
}
