package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.text.Utf8Order;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.pangrova.ai.control.feature.DatasetExternalMediaManifest.MAX_DECLARED_MEMBERS;
import static org.pangrova.ai.control.feature.DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Bounded immutable metadata pages belonging to the original Dataset publication transaction. */
final class JdbcDatasetExternalMediaRoots {
    private static final String ROOTS = "training_dataset_external_media_roots";
    private static final String PAGES = "training_dataset_external_media_pages";

    private JdbcDatasetExternalMediaRoots() {}

    record MediaProofHeader(String definitionSha256, Instant retainThrough, int memberCount) {
        MediaProofHeader {
            if (memberCount < 1 || memberCount > MAX_DECLARED_MEMBERS) throw invalidPages();
        }
    }

    static Optional<DatasetExternalMediaManifest> find(Connection connection, Key key) throws SQLException {
        MediaProofHeader header;
        String root;
        try (var query = connection.prepareStatement(
                "SELECT definition_sha256,root_sha256,proof_metadata FROM " + ROOTS + WHERE_KEY)) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                header = CanonicalJsonMapper.readExactValueUnchecked(rows.getString(3), MediaProofHeader.class);
                if (!Sha256Digests.equalSha256(header.definitionSha256(), rows.getString(1))) throw invalidPages();
                root = rows.getString(2);
            }
        }
        var manifest = new DatasetExternalMediaManifest(header.definitionSha256(), header.retainThrough(),
                readMembers(connection, key, header.memberCount()));
        if (!Sha256Digests.equalSha256(manifest.sha256(), root)) throw invalidPages();
        return Optional.of(manifest);
    }

    private static List<DatasetExternalMediaManifest.Member> readMembers(Connection connection, Key key,
            int total) throws SQLException {
        var members = new ArrayList<DatasetExternalMediaManifest.Member>(total);
        try (var query = connection.prepareStatement(
                "SELECT ordinal,members,page_sha256 FROM " + PAGES + WHERE_KEY + " ORDER BY ordinal")) {
            bindKey(query, key, 1);
            int ordinal = 0;
            String previous = "";
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String canonicalPage = rows.getString(2);
                    if (rows.getInt(1) != ordinal++ || members.size() >= total
                            || !Sha256Digests.equalSha256(Sha256Digests.sha256Hex(canonicalPage), rows.getString(3))) {
                        throw invalidPages();
                    }
                    var page = CanonicalJsonMapper.readExactValueUnchecked(canonicalPage,
                            DatasetExternalMediaManifest.Member[].class);
                    if (page.length != Math.min(MAX_PAGE_MEMBERS, total - members.size())) throw invalidPages();
                    for (var member : page) {
                        if (Utf8Order.compareUnsigned(previous, member.memberId()) >= 0) throw invalidPages();
                        previous = member.memberId();
                        members.add(member);
                    }
                }
            }
        }
        if (members.size() != total) throw invalidPages();
        return members;
    }

    /**
     * Optional managed custody is positive original-owner evidence. Matching a caller's physical
     * coordinates, or an earlier Stage upload that never joined the accepted snapshot, is insufficient.
     */
    static void requireOriginalManagedCopies(Connection connection, Key key, Source accepted, String ownerId,
            DatasetExternalMediaManifest.Declaration declaration) throws SQLException {
        if (declaration.managedPublications().isEmpty()) return;
        if (!"LANCE".equals(accepted.format())) {
            throw new IllegalStateException("Managed Dataset copy lacks an original accepted FILE snapshot");
        }
        var source = accepted.id().split("\\.", -1);
        var owner = SnapshotPinTags.requireTrainingDatasetOwnerId(ownerId);
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_published_exact_file_references r
                JOIN managed_source_publications p USING(fingerprint)
                JOIN managed_source_retained_snapshot_pins h
                    ON (h.catalog_name,h.catalog_incarnation,h.tenant_id,h.table_id,h.published_version,h.fingerprint)
                     = (p.catalog_name,p.catalog_incarnation,p.tenant_id,p.table_id,p.published_version,p.fingerprint)
                WHERE p.tenant_id=r.tenant_id AND p.tenant_id=?
                    AND p.catalog_name=? AND p.schema_name=? AND p.table_name=? AND p.table_id=?
                    AND p.published_version=? AND p.dataset_uri=? AND p.state='ACCEPTED'
                    AND h.owner_namespace=? AND h.owner_generation=? AND h.owner_attempt=? AND h.released_at IS NULL
                    AND r.publication_id=? AND r.provider=? AND r.scope_sha256=?
                    AND r.object_key=? AND r.version_id=? AND r.content_bytes=? AND r.content_sha256=?
                LIMIT 1 FOR SHARE OF h,p
                """)) {
            for (var member : declaration.members()) {
                var copy = declaration.managedPublications().get(member.memberId());
                if (copy == null) continue;
                var revision = member.object();
                query.setString(1, key.id().tenantId());
                query.setString(2, source[0]);
                query.setString(3, source[1]);
                query.setString(4, source[2]);
                query.setString(5, accepted.uuid());
                query.setLong(6, Long.parseLong(accepted.snapshot()));
                query.setString(7, accepted.location());
                query.setString(8, owner.indexId());
                query.setInt(9, owner.generation());
                query.setString(10, owner.attemptId());
                query.setObject(11, copy);
                query.setString(12, revision.provider().name());
                query.setString(13, revision.scopeSha256());
                query.setString(14, revision.objectKey());
                query.setString(15, revision.versionId());
                query.setLong(16, revision.sizeBytes());
                query.setString(17, member.objectSha256());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) {
                        throw new IllegalStateException(
                                "Managed Dataset copy is not retained by the original accepted FILE snapshot");
                    }
                }
            }
        }
    }

    static void insert(Connection connection, Key key, DatasetExternalMediaManifest manifest, Instant now)
            throws SQLException {
        var header = new MediaProofHeader(manifest.definitionSha256(), manifest.retainThrough(),
                manifest.members().size());
        try (var statement = connection.prepareStatement("INSERT INTO " + ROOTS
                + "(tenant_id,catalog_name,schema_name,dataset_name,version,definition_sha256,root_sha256,"
                + "proof_metadata,recorded_at) VALUES(?,?,?,?,?,?,?,CAST(? AS jsonb),?)")) {
            int i = bindKey(statement, key, 1);
            statement.setString(i++, manifest.definitionSha256());
            statement.setString(i++, manifest.sha256());
            statement.setString(i++, CanonicalJsonMapper.writeValueAsStringUnchecked(header));
            setInstant(statement, i, now);
            one(statement, "record original external Dataset media proof");
        }
        insertPages(connection, key, manifest.members());
    }

    private static void insertPages(Connection connection, Key key, List<DatasetExternalMediaManifest.Member> members)
            throws SQLException {
        try (var statement = connection.prepareStatement("WITH payload(members) AS (VALUES(CAST(? AS jsonb))) "
                + "INSERT INTO " + PAGES + "(tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,"
                + "members,page_sha256) SELECT ?,?,?,?,?,?,members,encode(sha256(convert_to(members::text,"
                + "'UTF8')),'hex') FROM payload")) {
            for (int start = 0, ordinal = 0; start < members.size(); start += MAX_PAGE_MEMBERS, ordinal++) {
                statement.setString(1, CanonicalJsonMapper.writeValueAsStringUnchecked(
                        members.subList(start, Math.min(start + MAX_PAGE_MEMBERS, members.size()))));
                int i = bindKey(statement, key, 2);
                statement.setInt(i, ordinal);
                one(statement, "record immutable external Dataset media page");
            }
        }
    }

    private static IllegalStateException invalidPages() {
        return new IllegalStateException("External Dataset media proof pages cannot be reopened exactly");
    }
}
