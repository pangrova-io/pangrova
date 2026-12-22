package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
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
