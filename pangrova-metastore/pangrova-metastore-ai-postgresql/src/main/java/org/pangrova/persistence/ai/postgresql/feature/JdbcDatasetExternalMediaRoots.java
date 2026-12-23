package org.pangrova.persistence.ai.postgresql.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.ai.control.feature.DatasetDefinitionJson;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;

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

    record DerivationReceipt(String recipeSha256, Long predecessor) {
        DerivationReceipt {
            Sha256Digests.requireSha256(recipeSha256, "immutable media derivation recipe");
            if (predecessor != null && predecessor <= 0) {
                throw new IllegalArgumentException("Invalid derived media predecessor");
            }
        }

        static Optional<DerivationReceipt> from(JsonNode definition) {
            var recipe = definition.get("external_media_derivation");
            if (recipe == null) {
                return Optional.empty();
            }
            var previous = recipe.path("supersedes");
            if (previous.isNull()) {
                return Optional.of(new DerivationReceipt(DatasetDefinitionJson.fragmentSha256(recipe), null));
            }
            var version = previous.path("version");
            if (!previous.isObject() || !version.isIntegralNumber() || !version.canConvertToLong()) {
                throw new IllegalArgumentException("Invalid derived media predecessor");
            }
            return Optional.of(new DerivationReceipt(
                    DatasetDefinitionJson.fragmentSha256(recipe), version.longValue()));
        }
    }

    private record StoredMediaRoot(MediaProofHeader header, String root, List<String> pageDigests,
            Optional<DatasetExternalMediaQualityDecision> quality, Optional<DerivationReceipt> derivation) {
        private StoredMediaRoot {
            pageDigests = List.copyOf(pageDigests);
            if (pageDigests.size() != (header.memberCount() + MAX_PAGE_MEMBERS - 1) / MAX_PAGE_MEMBERS
                    || pageDigests.stream().anyMatch(digest -> !Sha256Digests.isSha256Hex(digest))) {
                throw invalidPages();
            }
        }
    }

    static Optional<DatasetExternalMediaManifest> find(Connection connection, Key key) throws SQLException {
        var stored = readRoot(connection, key);
        if (stored.isEmpty()) return Optional.empty();
        var original = stored.orElseThrow();
        var header = original.header();
        var members = new ArrayList<DatasetExternalMediaManifest.Member>(header.memberCount());
        var root = new DatasetExternalMediaManifest.RootAccumulator(
                header.definitionSha256(), header.retainThrough(), header.memberCount());
        try (var query = connection.prepareStatement(
                "SELECT ordinal,members,page_sha256 FROM " + PAGES + WHERE_KEY + " ORDER BY ordinal")) {
            bindKey(query, key, 1);
            int ordinal = 0;
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var page = checkedPage(original, ordinal++, rows.getInt(1), rows.getString(2), rows.getString(3));
                    try {
                        root.appendPage(page.members());
                    } catch (IllegalArgumentException failure) {
                        throw invalidPages();
                    }
                    members.addAll(page.members());
                }
            }
        }
        if (members.size() != header.memberCount()) throw invalidPages();
        if (!Sha256Digests.equalSha256(root.finish(), original.root())) throw invalidPages();
        // The bounded legacy/full-roster caller still checks shared-object byte identity in the original constructor.
        return Optional.of(new DatasetExternalMediaManifest(
                header.definitionSha256(), header.retainThrough(), members));
    }

    static Optional<DatasetExternalMediaManifest.Page> findPage(Connection connection, Key key, int ordinal)
            throws SQLException {
        var stored = readRoot(connection, key);
        if (stored.isEmpty()) return Optional.empty();
        var original = stored.orElseThrow();
        if (ordinal < 0 || ordinal >= original.pageDigests().size()) return Optional.empty();
        try (var query = connection.prepareStatement(
                "SELECT ordinal,members,page_sha256 FROM " + PAGES + WHERE_KEY + " AND ordinal=?")) {
            query.setInt(bindKey(query, key, 1), ordinal);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw invalidPages();
                return Optional.of(checkedPage(
                        original, ordinal, rows.getInt(1), rows.getString(2), rows.getString(3)));
            }
        }
    }

    static Optional<DatasetExternalMediaQualityDecision> quality(Connection connection, Key key) throws SQLException {
        return readRoot(connection, key).flatMap(StoredMediaRoot::quality);
    }

    static Optional<DerivationReceipt> derivation(Connection connection, Key key) throws SQLException {
        return readRoot(connection, key).flatMap(StoredMediaRoot::derivation);
    }

    private static Optional<StoredMediaRoot> readRoot(Connection connection, Key key) throws SQLException {
        try (var query = connection.prepareStatement(
                "SELECT definition_sha256,root_sha256,proof_metadata,page_sha256s,quality_decision,"
                        + "derivation_recipe_sha256,derivation_previous_version FROM "
                        + ROOTS + WHERE_KEY)) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var header = CanonicalJsonMapper.readExactValueUnchecked(rows.getString(3), MediaProofHeader.class);
                if (!Sha256Digests.equalSha256(header.definitionSha256(), rows.getString(1))) throw invalidPages();
                var encoded = rows.getArray(4);
                if (encoded == null) throw invalidPages();
                try {
                    String root = rows.getString(2);
                    var decision = Optional.ofNullable(rows.getString(5))
                            .map(DatasetExternalMediaQualityDecision::readStored);
                    decision.ifPresent(item -> item.require(header.definitionSha256(), root, item.policySha256(),
                            header.memberCount()));
                    var predecessor = rows.getObject(7, Long.class);
                    var derivation = Optional.ofNullable(rows.getString(6))
                            .map(digest -> new DerivationReceipt(digest, predecessor));
                    return Optional.of(new StoredMediaRoot(header, root, List.of((String[]) encoded.getArray()),
                            decision, derivation));
                } finally {
                    encoded.free();
                }
            }
        }
    }

    private static DatasetExternalMediaManifest.Page checkedPage(StoredMediaRoot stored, int expectedOrdinal,
            int ordinal, String canonicalPage, String pageDigest) {
        var header = stored.header();
        if (ordinal != expectedOrdinal || ordinal < 0 || ordinal >= stored.pageDigests().size()
                || !Sha256Digests.equalSha256(pageDigest, stored.pageDigests().get(ordinal))
                || !Sha256Digests.equalSha256(Sha256Digests.sha256Hex(canonicalPage), pageDigest)) {
            throw invalidPages();
        }
        var page = CanonicalJsonMapper.readExactValueUnchecked(canonicalPage,
                DatasetExternalMediaManifest.Member[].class);
        return new DatasetExternalMediaManifest.Page(stored.root(), header.definitionSha256(), header.retainThrough(),
                header.memberCount(), ordinal, List.of(page));
    }

    /**
     * Optional managed custody is positive original-owner evidence. Matching a caller's physical
     * coordinates, or an earlier Stage upload that never joined the accepted snapshot, is insufficient.
     */
    static void requireOriginalManagedCopies(Connection connection, Key key, Source accepted, String ownerId,
            DatasetExternalMediaManifest.Declaration declaration) throws SQLException {
        requireOriginalManagedCopies(connection, key, accepted, ownerId, declaration,
                declaration.managedPublications().keySet());
    }

    static void requireOriginalManagedCopies(Connection connection, Key key, Source accepted, String ownerId,
            DatasetExternalMediaManifest.Declaration declaration, java.util.Set<String> selected) throws SQLException {
        var publications = declaration.managedPublications();
        if (selected.stream().noneMatch(publications::containsKey)) return;
        if (!"LANCE".equals(accepted.format())) {
            throw new IllegalStateException("Managed Dataset copy lacks an original accepted FILE snapshot");
        }
        if (connection.getAutoCommit()
                || connection.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalStateException("Managed Dataset copy requires a READ COMMITTED custody transaction");
        }
        var source = accepted.id().split("\\.", -1);
        var owner = SnapshotPinTags.requireTrainingDatasetOwnerId(ownerId);
        // An inherited_membership alone is not an APPEND proof (UPDATE and MERGE also use it).
        // Only the original complete row inventory for a committed INSERT carries an ancestor forward.
        final String exactEvidence = """
                SELECT 1 FROM managed_source_publications p
                JOIN managed_source_retained_snapshot_pins h
                    ON (h.catalog_name,h.catalog_incarnation,h.tenant_id,h.table_id,h.published_version,h.fingerprint)
                     = (p.catalog_name,p.catalog_incarnation,p.tenant_id,p.table_id,p.published_version,p.fingerprint)
                WHERE p.tenant_id=?
                    AND p.catalog_name=? AND p.schema_name=? AND p.table_name=? AND p.table_id=?
                    AND p.published_version=? AND p.dataset_uri=? AND p.state='ACCEPTED'
                    AND h.owner_namespace=? AND h.owner_generation=? AND h.owner_attempt=? AND h.released_at IS NULL
                    AND EXISTS (
                        WITH RECURSIVE retained_ancestors(fingerprint, version, depth) AS (
                            SELECT p.fingerprint,p.published_version,0
                            UNION ALL
                            SELECT parent.fingerprint,parent.published_version,a.depth+1
                            FROM retained_ancestors a
                            JOIN managed_file_complete_snapshots proof USING(fingerprint)
                            JOIN managed_file_snapshot_coverage coverage USING(fingerprint)
                            JOIN managed_source_publications child USING(fingerprint)
                            JOIN managed_source_publications parent ON parent.fingerprint=proof.parent_fingerprint
                            WHERE a.depth<256 AND coverage.coverage='COMPLETE'
                              AND proof.parent_fingerprint=child.inherited_membership
                              AND parent.state='ACCEPTED' AND child.base_version=a.version-1
                              AND parent.published_version=child.base_version
                              AND (parent.catalog_name,parent.catalog_incarnation,parent.tenant_id,
                                   parent.schema_name,parent.table_name,parent.table_id,parent.generation,
                                   parent.dataset_uri,parent.exact_revision_scope_sha256)
                                 =(p.catalog_name,p.catalog_incarnation,p.tenant_id,p.schema_name,p.table_name,
                                   p.table_id,p.generation,p.dataset_uri,p.exact_revision_scope_sha256)
                        )
                        SELECT 1 FROM retained_ancestors a JOIN stage_published_exact_file_references r
                            ON r.fingerprint=a.fingerprint AND r.snapshot_version=a.version
                        WHERE r.tenant_id=p.tenant_id AND r.table_id=p.table_id
                            AND r.publication_id=? AND r.provider=? AND r.scope_sha256=?
                            AND r.object_key=? AND r.version_id=? AND r.content_bytes=? AND r.content_sha256=?
                            AND (a.depth=0 OR EXISTS (
                                SELECT 1 FROM managed_file_snapshot_blob_roots positive
                                WHERE positive.fingerprint=p.fingerprint
                                  AND positive.blob_tenant_scope=encode(sha256(convert_to(p.tenant_id,'UTF8')),'hex')
                                  AND positive.content_sha256=r.content_sha256
                                  AND positive.content_bytes=r.content_bytes
                            ))
                    )
                LIMIT 1
                """;
        try (var fence = connection.prepareStatement(exactEvidence + "FOR SHARE OF h,p");
                var evidence = connection.prepareStatement(exactEvidence)) {
            for (var member : declaration.members()) {
                var copy = publications.get(member.memberId());
                if (copy == null || !selected.contains(member.memberId())) continue;
                bindManagedCopy(fence, key, accepted, source, owner, member, copy);
                requireManagedCopy(fence);
                // Under READ COMMITTED, the lock-taking statement can have started before its wait
                // for a concurrent owner. Check the exact projection in a fresh statement while
                // the original publication and retained owner are still locked in this transaction.
                bindManagedCopy(evidence, key, accepted, source, owner, member, copy);
                requireManagedCopy(evidence);
            }
        }
    }

    private static void bindManagedCopy(java.sql.PreparedStatement query, Key key, Source accepted, String[] source,
            SnapshotPinTags.TrainingDatasetOwner owner, DatasetExternalMediaManifest.DeclaredMember member,
            java.util.UUID publication) throws SQLException {
        var revision = member.object();
        int parameter = 1;
        query.setString(parameter++, key.id().tenantId());
        query.setString(parameter++, source[0]);
        query.setString(parameter++, source[1]);
        query.setString(parameter++, source[2]);
        query.setString(parameter++, accepted.uuid());
        query.setLong(parameter++, Long.parseLong(accepted.snapshot()));
        query.setString(parameter++, accepted.location());
        query.setString(parameter++, owner.indexId());
        query.setInt(parameter++, owner.generation());
        query.setString(parameter++, owner.attemptId());
        query.setObject(parameter++, publication);
        query.setString(parameter++, revision.provider().name());
        query.setString(parameter++, revision.scopeSha256());
        query.setString(parameter++, revision.objectKey());
        query.setString(parameter++, revision.versionId());
        query.setLong(parameter++, revision.sizeBytes());
        query.setString(parameter, member.objectSha256());
    }

    private static void requireManagedCopy(java.sql.PreparedStatement query) throws SQLException {
        try (var rows = query.executeQuery()) {
            if (!rows.next()) {
                throw new IllegalStateException(
                        "Managed Dataset copy is not retained by the original accepted FILE snapshot");
            }
        }
    }

    /**
     * Stage the original immutable declaration on its existing Dataset pages before any provider proof.
     * Historical pre-intake versions keep their existing published receipt format.
     */
    static void stageInlineDeclaration(Connection connection, Key key, String definitionJson) throws SQLException {
        var document = CanonicalJsonMapper.readValueUnchecked(definitionJson, JsonNode.class);
        var declared = document.get("external_media");
        if (declared == null) return;
        try (var marker = connection.prepareStatement("UPDATE training_dataset_lifecycle "
                + "SET external_media_intake_required=true" + WHERE_KEY + " AND state='DEFINED'")) {
            bindKey(marker, key, 1);
            one(marker, "enroll original immutable media declaration pages");
        }
        if (DatasetMediaPageDeclaration.isPaged(declared)) {
            DatasetMediaPageDeclaration.readHeader(declared);
            return;
        }
        var declaration = DatasetExternalMediaManifest.Declaration.readExact(declared.toString());
        try (var insert = connection.prepareStatement("INSERT INTO " + PAGES
                + " (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,declaration,declaration_sha256)"
                + " SELECT ?,?,?,?,?,?,payload,encode(sha256(convert_to(payload::text,'UTF8')),'hex')"
                + " FROM (VALUES (CAST(? AS jsonb))) AS page(payload)")) {
            var members = declaration.members();
            for (int start = 0; start < members.size(); start += MAX_PAGE_MEMBERS) {
                int i = bindKey(insert, key, 1);
                insert.setInt(i++, start / MAX_PAGE_MEMBERS);
                var page = members.subList(start, Math.min(start + MAX_PAGE_MEMBERS, members.size()));
                var managed = new java.util.HashMap<String, java.util.UUID>();
                page.forEach(member -> Optional.ofNullable(declaration.managedPublications().get(member.memberId()))
                        .ifPresent(publication -> managed.put(member.memberId(), publication)));
                insert.setString(i, CanonicalJsonMapper.writeValueAsStringUnchecked(
                        new DatasetExternalMediaManifest.Declaration(page, managed)));
                one(insert, "record exact immutable Dataset media declaration page");
            }
        }
    }

    static void appendPagedDeclaration(Connection connection, Key key, DatasetMediaPageDeclaration.Header header,
            DatasetMediaPageDeclaration.Page page) throws SQLException {
        String leaf = page.require(header);
        String wire = page.canonicalWire();
        try (var query = connection.prepareStatement("SELECT declaration_wire,declaration_leaf_sha256,declared_siblings"
                + " FROM " + PAGES + WHERE_KEY + " AND ordinal=?")) {
            query.setInt(bindKey(query, key, 1), page.ordinal());
            try (var rows = query.executeQuery()) {
                if (rows.next()) {
                    var encoded = rows.getArray(3);
                    try {
                        if (!wire.equals(rows.getString(1)) || !Sha256Digests.equalSha256(leaf, rows.getString(2))
                                || encoded == null || !page.siblings().equals(List.of((String[]) encoded.getArray()))) {
                            throw new IllegalStateException("Original media declaration page cannot change on replay");
                        }
                        return;
                    } finally {
                        if (encoded != null) encoded.free();
                    }
                }
            }
        }
        var siblings = connection.createArrayOf("text", page.siblings().toArray(String[]::new));
        try (var insert = connection.prepareStatement("INSERT INTO " + PAGES
                + " (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,declaration,declaration_sha256,"
                + " declaration_wire,declaration_leaf_sha256,declared_siblings)"
                + " SELECT ?,?,?,?,?,?,payload,encode(sha256(convert_to(payload::text,'UTF8')),'hex'),?,?,?"
                + " FROM (VALUES (CAST(? AS jsonb))) AS page(payload)")) {
            int i = bindKey(insert, key, 1);
            insert.setInt(i++, page.ordinal());
            insert.setString(i++, wire);
            insert.setString(i++, leaf);
            insert.setArray(i++, siblings);
            insert.setString(i, wire);
            one(insert, "append original paged media declaration");
        } finally {
            siblings.free();
        }
    }

    private static boolean hasIntake(Connection connection, Key key) throws SQLException {
        try (var query = connection.prepareStatement(
                "SELECT external_media_intake_required FROM training_dataset_lifecycle" + WHERE_KEY)) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw invalidPages();
                return rows.getBoolean(1);
            }
        }
    }

    private static void requireDeclaredPage(Connection connection, Key key, int ordinal,
            DatasetExternalMediaManifest manifest, List<DatasetExternalMediaManifest.Member> members)
            throws SQLException {
        try (var query = connection.prepareStatement("SELECT declaration::text,declaration_sha256 FROM "
                + PAGES + WHERE_KEY + " AND ordinal=? AND members IS NULL")) {
            query.setInt(bindKey(query, key, 1), ordinal);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getString(1) == null
                        || !Sha256Digests.equalSha256(Sha256Digests.sha256Hex(rows.getString(1)), rows.getString(2))) {
                    throw invalidPages();
                }
                var original = DatasetExternalMediaManifest.Declaration.readExact(rows.getString(1));
                original.require(new DatasetExternalMediaManifest(manifest.definitionSha256(),
                        manifest.retainThrough(), members));
            }
        }
    }

    static void insert(Connection connection, Key key, DatasetExternalMediaManifest manifest,
            Optional<DatasetExternalMediaQualityDecision> quality, Optional<DerivationReceipt> derivation, Instant now)
            throws SQLException {
        var members = manifest.members();
        JdbcObjectVersionCustodyFence.requireAvailable(connection, members.stream()
                .map(member -> {
                    var version = member.object();
                    return new JdbcObjectVersionCustodyFence.VersionPin(member.profileIncarnation(),
                            member.profileRevision(), new JdbcObjectVersionCustodyFence.ObjectVersion(
                                    version.provider().name(), version.objectKey(), version.versionId()));
                })
                .toList());
        var pages = preparePageCommitments(connection, members);
        var header = new MediaProofHeader(manifest.definitionSha256(), manifest.retainThrough(),
                manifest.members().size());
        var commitments = connection.createArrayOf("text", pages.toArray(String[]::new));
        try (var statement = connection.prepareStatement("INSERT INTO " + ROOTS
                + "(tenant_id,catalog_name,schema_name,dataset_name,version,definition_sha256,root_sha256,"
                + "proof_metadata,recorded_at,page_sha256s,quality_decision,derivation_recipe_sha256,"
                + "derivation_previous_version) VALUES(?,?,?,?,?,?,?,CAST(? AS jsonb),?,?,CAST(? AS jsonb),?,?)")) {
            int i = bindKey(statement, key, 1);
            statement.setString(i++, manifest.definitionSha256());
            statement.setString(i++, manifest.sha256());
            statement.setString(i++, CanonicalJsonMapper.writeValueAsStringUnchecked(header));
            setInstant(statement, i++, now);
            statement.setArray(i++, commitments);
            statement.setString(i++, quality.map(CanonicalJsonMapper::writeValueAsStringUnchecked).orElse(null));
            statement.setString(i++, derivation.map(DerivationReceipt::recipeSha256).orElse(null));
            statement.setObject(i, derivation.map(DerivationReceipt::predecessor).orElse(null), java.sql.Types.BIGINT);
            one(statement, "record original external Dataset media proof");
        } finally {
            commitments.free();
        }
        if (hasIntake(connection, key)) {
            fillStagedProofPages(connection, key, manifest, pages);
        } else {
            insertHistoricalProofPages(connection, key, members, pages);
        }
    }

    private static void fillStagedProofPages(Connection connection, Key key, DatasetExternalMediaManifest manifest,
            List<String> commitments) throws SQLException {
        var members = manifest.members();
        try (var statement = connection.prepareStatement("UPDATE " + PAGES
                + " SET members=CAST(? AS jsonb),page_sha256=?" + WHERE_KEY
                + " AND ordinal=? AND members IS NULL AND declaration IS NOT NULL")) {
            for (int ordinal = 0; ordinal < commitments.size(); ordinal++) {
                int start = ordinal * MAX_PAGE_MEMBERS;
                var page = members.subList(start, Math.min(start + MAX_PAGE_MEMBERS, members.size()));
                requireDeclaredPage(connection, key, ordinal, manifest, page);
                statement.setString(1, CanonicalJsonMapper.writeValueAsStringUnchecked(page));
                statement.setString(2, commitments.get(ordinal));
                statement.setInt(bindKey(statement, key, 3), ordinal);
                one(statement, "record original verified Dataset media page");
            }
        }
    }

    private static void insertHistoricalProofPages(Connection connection, Key key,
            List<DatasetExternalMediaManifest.Member> members, List<String> commitments) throws SQLException {
        // Only definitions created before this intake migration have no durable declaration pages.
        try (var statement = connection.prepareStatement("INSERT INTO " + PAGES
                + "(tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,members,page_sha256) "
                + "VALUES(?,?,?,?,?,?,CAST(? AS jsonb),?)")) {
            for (int ordinal = 0; ordinal < commitments.size(); ordinal++) {
                int start = ordinal * MAX_PAGE_MEMBERS;
                var page = members.subList(start, Math.min(start + MAX_PAGE_MEMBERS, members.size()));
                int i = bindKey(statement, key, 1);
                statement.setInt(i++, ordinal);
                statement.setString(i++, CanonicalJsonMapper.writeValueAsStringUnchecked(page));
                statement.setString(i, commitments.get(ordinal));
                one(statement, "record immutable historical Dataset media page");
            }
        }
    }

    private static List<String> preparePageCommitments(Connection connection,
            List<DatasetExternalMediaManifest.Member> members) throws SQLException {
        var hashes = new ArrayList<String>();
        // Only one payload is canonicalized by PostgreSQL at a time. The publication retains
        // compact commitments until the original root and immutable pages commit together.
        try (var query = connection.prepareStatement(
                "SELECT encode(sha256(convert_to(CAST(? AS jsonb)::text,'UTF8')),'hex')")) {
            for (int start = 0; start < members.size(); start += MAX_PAGE_MEMBERS) {
                var page = members.subList(start, Math.min(start + MAX_PAGE_MEMBERS, members.size()));
                query.setString(1, CanonicalJsonMapper.writeValueAsStringUnchecked(page));
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) throw invalidPages();
                    hashes.add(rows.getString(1));
                }
            }
        }
        return List.copyOf(hashes);
    }

    private static IllegalStateException invalidPages() {
        return new IllegalStateException("External Dataset media proof pages cannot be reopened exactly");
    }
}
