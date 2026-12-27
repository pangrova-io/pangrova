package org.pangrova.persistence.ai.postgresql.feature;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaPageCodec;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.ai.control.feature.DatasetSimilarityReviewEvidence;
import org.pangrova.governance.api.quality.FrozenMediaValidatorReport;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.DatasetMediaPagedProof;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import java.util.Optional;
import java.util.Set;
import java.util.Map;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcDatasetPagedMediaDeclarationTest extends ContainerTestBase {
    @Test
    void boundedLargeOriginalDeclarationIsDurableAndCannotPublishWithoutProof() throws Exception {
        verifyPagedIntake(SharedPostgresContainer.migratedDataSource("media_paged_intake"));
    }

    static void verifyPagedIntake(DataSource db) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "large"), 1);
        var pages = pages(257, false);
        var original = enroll(store, key, pages.header());
        var now = original.createdAt();
        var first = pages.pages().get(0);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(key, original.definitionSha256(), "wrong", first, now))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(key, "0".repeat(64), "owner", first, now))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(
                key, original.definitionSha256(), "owner", pages.pages().get(1), now))
                .hasStackTraceContaining("globally ordered");
        var changed = new DatasetMediaPageDeclaration.Page(0, first.declaration(),
                first.siblings().stream().map(ignored -> "0".repeat(64)).toList());
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(key, original.definitionSha256(), "owner", changed, now))
                .isInstanceOf(IllegalArgumentException.class);
        for (var page : pages.pages()) {
            store.appendMediaDeclarationPage(key, original.definitionSha256(), "owner", page, now);
            store.appendMediaDeclarationPage(key, original.definitionSha256(), "owner", page, now);
        }
        assertThat(store.externalMediaPage(key, 0)).isEmpty();
        assertThat(store.externalMedia(key)).isEmpty();
        try (var c = db.getConnection(); var query = c.createStatement()) {
            try (var counts = query.executeQuery("""
                    SELECT l.media_declared_pages,count(p.ordinal),count(p.members),
                        sum(jsonb_array_length(p.declaration->'members'))
                    FROM training_dataset_lifecycle l JOIN training_dataset_external_media_pages p
                        USING (tenant_id,catalog_name,schema_name,dataset_name,version)
                    WHERE l.dataset_name='large' GROUP BY l.media_declared_pages
                    """)) {
                counts.next();
                assertThat(counts.getInt(1)).isEqualTo(33);
                assertThat(counts.getInt(2)).isEqualTo(33);
                assertThat(counts.getInt(3)).isZero();
                assertThat(counts.getInt(4)).isEqualTo(257);
            }
            assertThatThrownBy(() -> query.executeUpdate("""
                    UPDATE training_dataset_lifecycle SET media_declared_pages=34 WHERE dataset_name='large'
                    """)).hasMessageContaining("only advanced");
            assertThatThrownBy(() -> query.executeUpdate("""
                    UPDATE training_dataset_external_media_pages SET declaration_leaf_sha256=repeat('0',64)
                    WHERE dataset_name='large' AND ordinal=32
                    """)).hasMessageContaining("page is immutable");
        }

        var duplicateKey = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "duplicate"), 1);
        var duplicatePages = pages(9, true);
        var duplicate = enroll(store, duplicateKey, duplicatePages.header());
        store.appendMediaDeclarationPage(duplicateKey, duplicate.definitionSha256(), "owner",
                duplicatePages.pages().get(0), now);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(duplicateKey, duplicate.definitionSha256(),
                "owner", duplicatePages.pages().get(1), now)).hasStackTraceContaining("globally ordered");
        try (var c = db.getConnection(); var statement = c.createStatement()) {
            assertThatThrownBy(() -> statement.executeUpdate("""
                    UPDATE training_dataset_lifecycle SET state='PUBLISHING' WHERE dataset_name='duplicate'
                    """)).hasStackTraceContaining("complete original paged declaration");
        }
    }

    @Test
    void originalPagedProofSurvivesRestartAndPublishesOnlyCompleteTree() throws Exception {
        verifyPagedProof(SharedPostgresContainer.migratedDataSource("media_paged_proof"));
    }

    @Test
    void declarationIntakeFromPriorMigrationResumesWithoutManufacturedProof() throws Exception {
        verifyPagedProofUpgrade(SharedPostgresContainer.isolatedDataSource("media_paged_upgrade"));
    }

    static void verifyPagedProofUpgrade(DataSource db) throws Exception {
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("412").load().migrate();
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "verified"), 1);
        var pages = pages(257, false);
        var logical = enroll(store, key, pages.header());
        for (var page : pages.pages()) {
            store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", page, logical.createdAt());
        }
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("421").load().migrate();
        verifyPagedProof(db, true);
    }

    static void verifyPagedProof(DataSource db) throws Exception {
        verifyPagedProof(db, false);
    }

    private static void verifyPagedProof(DataSource db, boolean existingIntake) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "verified"), 1);
        var pages = pages(257, false);
        TrainingDatasetVersion logical;
        if (existingIntake) {
            try (var c = db.getConnection()) {
                logical = JdbcDatasetDefinitions.requireLogical(c, key);
            }
        } else {
            logical = enroll(store, key, pages.header());
            for (var page : pages.pages()) {
                store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", page, logical.createdAt());
            }
        }
        var now = logical.createdAt();
        assertThat(store.mediaDeclarationProgress(key, "owner", now).declaredPages()).isEqualTo(33);
        assertThat(store.mediaDeclarationProgress(key, "owner", now).verifiedPages()).isZero();
        assertThatThrownBy(() -> store.mediaDeclarationProgress(key, "other", now))
                .hasMessageContaining("original Dataset owner");
        var definition = store.find(key).orElseThrow().definition();
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("label", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", "verified"), Set.of(), Privilege.ALTER,
                    AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        store.reservePublication(key, intent, now);
        var hold = store.sourceHolds(key).get(0).hold();
        store.confirmSourceHold(key, intent, hold, ignored -> {}, now);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(scope), hold.readIdentity());
        var publication = new SnapshotPublication(manifest, hold.readIdentity(), now);
        String subject = "c".repeat(64);
        var initialAuthority = store.beginPagedMediaAuthority(key, intent, subject, now);
        assertThatThrownBy(() -> store.markPagedSnapshotPublished(key, publication, intent, initialAuthority, now))
                .hasMessageContaining("incomplete");
        assertThat(store.externalMediaPage(key, 0)).isEmpty();
        for (var expected : pages.pages()) {
            var restarted = JdbcDatasetReadBatchLookupTest.store(db);
            var captured = restarted.beginPagedMediaAuthority(key, intent, subject, now);
            var page = restarted.nextPagedMediaProof(key, intent, now).orElseThrow();
            assertThat(page).isEqualTo(expected);
            var proof = new DatasetExternalMediaManifest(logical.definitionSha256(), definition.retentionUntil(),
                    page.declaration().members().stream()
                            .map(member -> member.prove(member.object(), member.objectSha256(),
                                    definition.retentionUntil())).toList());
            if (page.ordinal() == 0) {
                var wrong = new ArrayList<>(proof.members());
                var first = wrong.get(0);
                wrong.set(0, new DatasetExternalMediaManifest.Member(first.memberId(), first.stageId(),
                        first.stageRevision(), first.profileIncarnation(), first.profileRevision(), first.path(),
                        first.object(), "0".repeat(64), first.offset(), first.length(), first.retainedUntil()));
                assertThatThrownBy(() -> restarted.recordPagedMediaProof(key, intent, page.ordinal(),
                        new DatasetExternalMediaManifest(logical.definitionSha256(), definition.retentionUntil(), wrong),
                        now)).isInstanceOf(IllegalArgumentException.class);
                assertThat(restarted.nextPagedMediaProof(key, intent, now)).contains(page);
            }
            restarted.recordPagedMediaProof(key, intent, page.ordinal(), proof, now);
            restarted.recordPagedMediaProof(key, intent, page.ordinal(), proof, now);
            var checked = restarted.recordPagedMediaAuthority(key, intent, captured, page.ordinal(), now);
            assertThat(checked.checkedPages()).isEqualTo(page.ordinal() + 1);
            assertThat(restarted.recordPagedMediaAuthority(key, intent, captured, page.ordinal(), now)).isEqualTo(checked);
            assertThat(restarted.externalMediaPage(key, page.ordinal())).isEmpty();
            if (page.ordinal() == 0) {
                try (var c = db.getConnection(); var q = c.createStatement()) {
                    q.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('changed_during_media')");
                }
                assertThatThrownBy(() -> restarted.recordPagedMediaAuthority(key, intent, checked, 0, now))
                        .hasMessageContaining("authorization changed");
                var recheck = restarted.beginPagedMediaAuthority(key, intent, subject, now);
                assertThat(recheck.generation()).isEqualTo(checked.generation() + 1);
                assertThat(recheck.checkedPages()).isZero();
                assertThat(recheck.provedPages()).isOne();
                assertThat(restarted.pagedMediaAuthorityPage(key, intent, recheck, now)).isEqualTo(page);
                try (var c = db.getConnection(); var q = c.createStatement()) {
                    assertThatThrownBy(() -> q.executeUpdate("""
                            UPDATE training_dataset_lifecycle SET media_authority_checked_pages=1
                            WHERE dataset_name='verified'
                            """)).hasMessageContaining("advances only");
                    assertThatThrownBy(() -> q.executeUpdate("""
                            UPDATE training_dataset_external_media_pages SET authorization_revision=
                                (SELECT revision FROM pangrova_authorization_revision WHERE singleton),authorization_generation=2
                            WHERE dataset_name='verified' AND ordinal=0
                            """)).hasMessageContaining("current original owner");
                }
                assertThat(restarted.recordPagedMediaAuthority(key, intent, recheck, 0, now).checkedPages()).isOne();
                try (var c = db.getConnection()) {
                    c.setAutoCommit(false);
                    var original = proof.members().get(0).object();
                    var exact = new JdbcObjectVersionCustodyFence.ObjectVersion(
                            original.provider().name(), original.objectKey(), original.versionId());
                    JdbcObjectVersionCustodyFence.lock(c, List.of(exact), true);
                    assertThat(JdbcObjectVersionCustodyFence.activeDatasetMedia(c, "S3", "bucket", List.of(exact)))
                            .isTrue();
                    c.rollback();
                }
            }
        }
        assertThat(store.nextPagedMediaProof(key, intent, now)).isEmpty();
        var beforeSubjectChange = store.beginPagedMediaAuthority(key, intent, subject, now);
        var newSubject = store.beginPagedMediaAuthority(key, intent, "d".repeat(64), now);
        assertThat(newSubject.revision()).isEqualTo(beforeSubjectChange.revision());
        assertThat(newSubject.generation()).isEqualTo(beforeSubjectChange.generation() + 1);
        assertThat(newSubject.provedPages()).isEqualTo(33);
        assertThat(newSubject.checkedPages()).isZero();
        assertThatThrownBy(() -> store.markPagedSnapshotPublished(key, publication, intent, beforeSubjectChange, now))
                .hasMessageContaining("authorization changed");
        assertThatThrownBy(() -> store.markPagedSnapshotPublished(key, publication, intent, newSubject, now))
                .hasMessageContaining("incomplete current Stage");
        var current = newSubject;
        for (int ordinal = 0; ordinal < 33; ordinal++) {
            var restarted = JdbcDatasetReadBatchLookupTest.store(db);
            assertThat(restarted.pagedMediaAuthorityPage(key, intent, current, now)).isEqualTo(pages.pages().get(ordinal));
            current = restarted.recordPagedMediaAuthority(key, intent, current, ordinal, now);
        }
        var finalWitness = current;
        assertThat(store.markPagedSnapshotPublished(key, publication, intent, finalWitness, now).state())
                .isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(store.markPagedSnapshotPublished(key, publication, intent, finalWitness, now).state())
                .isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(store.mediaDeclarationProgress(key, "owner", now).authorityCheckedPages()).isEqualTo(33);
        try (var c = db.getConnection(); var q = c.createStatement(); var rows = q.executeQuery("""
                SELECT publication_authorization_revision,publication_authorization_subject_sha256,
                    publication_authorization_generation FROM training_dataset_external_media_roots
                WHERE dataset_name='verified'
                """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(finalWitness.revision());
            assertThat(rows.getString(2)).isEqualTo(finalWitness.subjectSha256());
            assertThat(rows.getLong(3)).isEqualTo(finalWitness.generation());
        }
        assertThat(store.mediaDeclarationProgress(key, "owner", now).verifiedPages()).isEqualTo(33);
        assertThat(store.mediaDeclarationProgress(key, "owner", now).state()).isEqualTo("PUBLISHED");
        try (var c = db.getConnection(); var q = c.createStatement()) {
            assertThatThrownBy(() -> q.executeUpdate("""
                    DELETE FROM training_dataset_external_media_pages WHERE dataset_name='verified' AND ordinal=0
                    """)).hasMessageContaining("page is immutable");
        }
        var first = store.externalMediaPage(key, 0).orElseThrow();
        var last = store.externalMediaPage(key, 32).orElseThrow();
        assertThat(first.rootSha256()).isEqualTo(last.rootSha256());
        assertThat(first.memberCount()).isEqualTo(257);
        assertThat(last.members()).extracting(member -> member.memberId()).containsExactly("sample-000256");
        assertThat(last.nextPage()).isNull();
        assertThat(store.externalMediaDeclarationOrdinal(key, "sample-000256")).contains(32);
        assertThat(store.externalMediaDeclarationPage(key, 32)).contains(pages.pages().get(32));
        assertThatThrownBy(() -> store.externalMedia(key)).hasMessageContaining("bounded");
        assertThat(last.proofFormat()).isEqualTo(DatasetMediaPagedProof.FORMAT);
        verifyV17MediaMigrationOracle(db, store, key, first);
        assertThatThrownBy(() -> store.requireExternalMediaCustody(key, manifest, last.rootSha256(),
                Set.of("sample-000256"), now)).hasMessageContaining("Managed media lookup");
        var target = new DatasetExternalMediaAnnotation.Target(manifest, last.rootSha256(),
                "sample-000256", 0, 1, "b".repeat(64));
        var annotation = UUID.randomUUID();
        var submitted = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), annotation, null,
                DatasetExternalMediaAnnotation.Action.SUBMIT, target, "a".repeat(64));
        var accepted = store.appendExternalMediaAnnotation(key, submitted, "annotator", now);
        var restarted = JdbcDatasetReadBatchLookupTest.store(db);
        assertThat(restarted.appendExternalMediaAnnotation(key, submitted, "annotator", now)).isEqualTo(accepted);
        var approved = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), annotation, submitted.eventId(),
                DatasetExternalMediaAnnotation.Action.APPROVE, target, submitted.annotationSha256());
        assertThat(restarted.appendExternalMediaAnnotation(key, approved, "reviewer", now).command()).isEqualTo(approved);
        var wrongRoot = new DatasetExternalMediaAnnotation.Target(manifest, "d".repeat(64),
                target.memberId(), 0, 1, target.taxonomySha256());
        assertThatThrownBy(() -> restarted.appendExternalMediaAnnotation(key,
                new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), UUID.randomUUID(), null,
                        DatasetExternalMediaAnnotation.Action.SUBMIT, wrongRoot, submitted.annotationSha256()),
                "annotator", now)).hasMessageContaining("differs from the original release");
        var withdrawal = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), annotation, approved.eventId(),
                DatasetExternalMediaAnnotation.Action.WITHDRAW, target, submitted.annotationSha256());
        assertThat(restarted.appendExternalMediaAnnotation(key, withdrawal, "reviewer", now).command())
                .isEqualTo(withdrawal);

        try (var c = db.getConnection(); var q = c.createStatement()) {
            try (var rows = q.executeQuery("""
                    SELECT page_sha256s IS NULL,page_merkle_sha256 IS NOT NULL FROM training_dataset_external_media_roots
                    WHERE dataset_name='verified'
                    """)) {
                rows.next();
                assertThat(rows.getBoolean(1)).isTrue();
                assertThat(rows.getBoolean(2)).isTrue();
            }
            c.setAutoCommit(false);
            try {
                q.execute("ALTER TABLE training_dataset_external_media_proof_nodes "
                        + "DISABLE TRIGGER guard_dataset_media_proof_node");
                q.executeUpdate("""
                        UPDATE training_dataset_external_media_proof_nodes SET node_sha256=repeat('0',64)
                        WHERE dataset_name='verified' AND level=0 AND ordinal=0
                        """);
                assertThat(JdbcDatasetExternalMediaRoots.findPage(c, key, 32)).contains(last);
                assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.findPage(c, key, 0))
                        .hasMessageContaining("cannot be reopened exactly");
            } finally {
                c.rollback();
            }
        }
    }

    /** Read-only one-time source oracle. Existing root/quality/annotation identities
     * remain untouched: the new tree is not an asserted equivalent old V2 hash. */
    private static void verifyV17MediaMigrationOracle(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            Key key, DatasetExternalMediaManifest.Page first) throws Exception {
        var header = new DatasetExternalMediaPageCodec.Header(key.id(), key.version(), first.definitionSha256(),
                first.retainThrough(), first.memberCount());
        var oldLeaves = new ArrayList<String>();
        var newLeaves = new ArrayList<String>();
        var verified = new ArrayList<DatasetExternalMediaPageCodec.VerifiedPage>();
        String previous = null;
        try (var c = db.getConnection(); var stmt = c.prepareStatement("""
                SELECT ordinal,members::text,page_sha256,
                    encode(sha256(convert_to(members::text,'UTF8')),'hex')
                FROM training_dataset_external_media_pages
                WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                ORDER BY ordinal
                """)) {
            c.setReadOnly(true);
            stmt.setString(1, key.id().tenantId());
            stmt.setString(2, key.id().catalogName());
            stmt.setString(3, key.id().schemaName());
            stmt.setString(4, key.id().datasetName());
            stmt.setLong(5, key.version());
            try (var rows = stmt.executeQuery()) {
                while (rows.next()) {
                    int ordinal = rows.getInt(1);
                    assertThat(ordinal).isEqualTo(verified.size());
                    var oldPage = store.externalMediaPage(key, ordinal).orElseThrow();
                    assertThat(oldPage.rootSha256()).isEqualTo(first.rootSha256());
                    var original = CanonicalJsonMapper.readValue(rows.getString(2),
                            new com.fasterxml.jackson.core.type.TypeReference<
                                    List<DatasetExternalMediaManifest.Member>>() {});
                    assertThat(original).containsExactlyElementsOf(oldPage.members());
                    for (var member : original) {
                        if (previous != null) {
                            assertThat(org.pangrova.common.text.Utf8Order.compareUnsigned(previous, member.memberId()))
                                    .isNegative();
                        }
                        previous = member.memberId();
                    }
                    assertThat(rows.getString(3)).isEqualTo(rows.getString(4));
                    oldLeaves.add(DatasetMediaPagedProof.leaf(ordinal, rows.getString(3)));
                    var canonical = new DatasetExternalMediaPageCodec.Page(header, ordinal, original);
                    byte[] bytes = DatasetExternalMediaPageCodec.encode(canonical);
                    var page = DatasetExternalMediaPageCodec.decode(bytes, bytes.length, Sha256Digests.sha256Hex(bytes));
                    assertThat(page.page()).isEqualTo(canonical);
                    assertThat(page.contentSha256()).isNotEqualTo(rows.getString(3));
                    newLeaves.add(page.semanticLeaf());
                    verified.add(page);
                }
            }
        }
        assertThat(verified).hasSize(header.pageCount());
        assertThat(verified.stream().mapToInt(page -> page.page().members().size()).sum()).isEqualTo(header.memberCount());
        int width = 1;
        while (width < header.pageCount()) width = Math.multiplyExact(width, 2);
        while (oldLeaves.size() < width) {
            oldLeaves.add(DatasetMediaPagedProof.empty(0));
            newLeaves.add(DatasetExternalMediaPageCodec.empty(0));
        }
        var newLevels = new ArrayList<List<String>>();
        newLevels.add(List.copyOf(newLeaves));
        while (oldLeaves.size() > 1) {
            var oldNext = new ArrayList<String>();
            var newNext = new ArrayList<String>();
            for (int i = 0; i < oldLeaves.size(); i += 2) {
                oldNext.add(DatasetMediaPagedProof.combine(oldLeaves.get(i), oldLeaves.get(i + 1)));
                newNext.add(DatasetExternalMediaPageCodec.combine(newLeaves.get(i), newLeaves.get(i + 1)));
            }
            oldLeaves = oldNext;
            newLeaves = newNext;
            newLevels.add(List.copyOf(newNext));
        }
        String oldRoot = DatasetMediaPagedProof.root(header.definitionSha256(), header.retainThrough(),
                header.memberCount(), oldLeaves.get(0));
        String newRoot = DatasetExternalMediaPageCodec.root(header, newLeaves.get(0));
        assertThat(oldRoot).isEqualTo(first.rootSha256());
        assertThat(newRoot).isNotEqualTo(oldRoot);
        for (int ordinal = 0; ordinal < verified.size(); ordinal++) {
            int index = ordinal;
            var path = new ArrayList<String>();
            for (int level = 0; level + 1 < newLevels.size(); level++) {
                path.add(newLevels.get(level).get(index ^ 1));
                index >>>= 1;
            }
            verified.get(ordinal).requireSemanticRoot(path, newRoot);
            var selected = verified.get(ordinal);
            assertThatThrownBy(() -> selected.requireSemanticRoot(path, oldRoot))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        // The old source and its dependent references were never changed by comparison.
        assertThat(store.externalMediaPage(key, first.ordinal())).contains(first);
    }

    @Test
    void oldCompletePhysicalProofCannotPublishWithoutCurrentStageAuthority() throws Exception {
        verifyPriorProofNeedsStageAuthority(SharedPostgresContainer.isolatedDataSource("media_authority_upgrade"));
    }

    static void verifyPriorProofNeedsStageAuthority(DataSource db) throws Exception {
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("413").load().migrate();
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "priorproof"), 1);
        var historical = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "historical"), 1);
        var committed = pages(9, false);
        var prepared = preparePriorProof(store, key, committed);
        var history = preparePriorProof(store, historical, committed);
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            JdbcDatasetExternalMediaRoots.sealPaged(c, historical, committed.header(),
                    history.logical().definitionSha256(), history.horizon(), Optional.empty(), history.now());
            try (var update = c.prepareStatement("""
                    UPDATE training_dataset_lifecycle SET state='PUBLISHED',snapshot_manifest_sha256=?,
                        snapshot_source_identity=?,snapshot_published_at=? WHERE dataset_name='historical'
                    """)) {
                update.setString(1, history.publication().manifestSha256());
                update.setString(2, history.publication().sourceReadIdentity());
                update.setObject(3, history.now().atOffset(java.time.ZoneOffset.UTC));
                assertThat(update.executeUpdate()).isOne();
            }
            c.commit();
        }
        var original = store.externalMediaPage(historical, 0).orElseThrow();
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("421").load().migrate();
        assertThat(store.externalMediaPage(historical, 0)).contains(original);
        assertThat(store.mediaDeclarationProgress(historical, "owner", history.now()).authorityGeneration()).isZero();
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.sealPaged(c, key, committed.header(),
                    prepared.logical().definitionSha256(), prepared.horizon(), Optional.empty(), prepared.now()))
                    .hasMessageContaining("complete current original Stage authorization");
            c.rollback();
        }
        var witness = store.beginPagedMediaAuthority(key, prepared.intent(), "d".repeat(64), prepared.now());
        assertThat(witness.checkedPages()).isZero();
        assertThat(witness.provedPages()).isEqualTo(2);
        for (int ordinal = 0; ordinal < 2; ordinal++) {
            assertThat(store.pagedMediaAuthorityPage(key, prepared.intent(), witness, prepared.now()))
                    .isEqualTo(committed.pages().get(ordinal));
            witness = store.recordPagedMediaAuthority(key, prepared.intent(), witness, ordinal, prepared.now());
        }
        var oldWitness = witness;
        try (var c = db.getConnection(); var q = c.createStatement()) {
            q.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('changed_before_terminal_seal')");
        }
        assertThatThrownBy(() -> store.markPagedSnapshotPublished(
                key, prepared.publication(), prepared.intent(), oldWitness, prepared.now()))
                .hasMessageContaining("authorization changed");
        witness = store.beginPagedMediaAuthority(key, prepared.intent(), "d".repeat(64), prepared.now());
        assertThat(witness.checkedPages()).isZero();
        assertThat(witness.provedPages()).isEqualTo(2);
        for (int ordinal = 0; ordinal < 2; ordinal++) {
            assertThat(store.pagedMediaAuthorityPage(key, prepared.intent(), witness, prepared.now()))
                    .isEqualTo(committed.pages().get(ordinal));
            witness = store.recordPagedMediaAuthority(key, prepared.intent(), witness, ordinal, prepared.now());
        }
        assertThat(store.markPagedSnapshotPublished(key, prepared.publication(), prepared.intent(),
                witness, prepared.now()).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(store.externalMediaPage(key, 1)).isPresent();
        assertThat(store.externalMediaPage(historical, 0)).contains(original);
    }

    private record PriorProof(TrainingDatasetVersion logical, Intent intent, SnapshotPublication publication,
            Instant horizon, Instant now) {}

    private static PriorProof preparePriorProof(JdbcTrainingDatasetLifecycleStore store, Key key,
            CommittedPages committed) {
        var logical = enroll(store, key, committed.header());
        var now = logical.createdAt();
        for (var page : committed.pages()) {
            store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", page, now);
        }
        var definition = store.find(key).orElseThrow().definition();
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("label", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", key.id().datasetName()), Set.of(), Privilege.ALTER,
                    AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        store.reservePublication(key, intent, now);
        var hold = store.sourceHolds(key).get(0).hold();
        store.confirmSourceHold(key, intent, hold, ignored -> {}, now);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(scope), hold.readIdentity());
        var publication = new SnapshotPublication(manifest, hold.readIdentity(), now);
        for (var page : committed.pages()) {
            var proof = new DatasetExternalMediaManifest(logical.definitionSha256(), definition.retentionUntil(),
                    page.declaration().members().stream().map(member -> member.prove(
                            member.object(), member.objectSha256(), definition.retentionUntil())).toList());
            store.recordPagedMediaProof(key, intent, page.ordinal(), proof, now);
        }
        return new PriorProof(logical, intent, publication, definition.retentionUntil(), now);
    }

    @Test
    void retiredUnprovedDeclarationsShareBoundedMetadataMaintenance() throws Exception {
        verifyRetiredDeclarations(SharedPostgresContainer.migratedDataSource("media_declaration_reclaim"), false);
    }

    @Test
    void historicalRetiredIntakeRemainsAuditableAfterUpgrade() throws Exception {
        verifyRetiredDeclarations(SharedPostgresContainer.isolatedDataSource("media_declaration_reclaim_upgrade"), true);
    }

    static void verifyRetiredDeclarations(DataSource db, boolean upgrade) throws Exception {
        if (upgrade) {
            Flyway.configure().dataSource(db).locations("classpath:db/migration").target("413").load().migrate();
        }
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var committed = pages(9, false);
        var retired = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "retired"), 1);
        var active = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "active"), 1);
        var partial = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "partial"), 1);
        for (var key : List.of(retired, active, partial)) {
            var logical = enroll(store, key, committed.header());
            for (var page : committed.pages()) {
                store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", page, logical.createdAt());
            }
        }
        assertThat(store.retire(retired, Instant.parse("2026-09-19T00:00:00Z")).state()).isEqualTo(TrainingDatasetState.RETIRED);
        var partialDefinition = store.find(partial).orElseThrow().definition();
        var now = partialDefinition.retentionUntil().minusSeconds(30);
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("label", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", "partial"), Set.of(), Privilege.ALTER,
                    AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        store.reservePublication(partial, intent, now);
        var hold = store.sourceHolds(partial).get(0).hold();
        store.confirmSourceHold(partial, intent, hold, ignored -> {}, now);
        var declaration = store.nextPagedMediaProof(partial, intent, now).orElseThrow();
        String definitionSha;
        try (var c = db.getConnection()) {
            definitionSha = JdbcDatasetDefinitions.requireLogical(c, partial).definitionSha256();
        }
        var proof = new DatasetExternalMediaManifest(definitionSha, partialDefinition.retentionUntil(),
                declaration.declaration().members().stream().map(member -> member.prove(
                        member.object(), member.objectSha256(), partialDefinition.retentionUntil())).toList());
        store.recordPagedMediaProof(partial, intent, 0, proof, now);
        assertThat(store.retire(partial, now).state()).isEqualTo(TrainingDatasetState.RETIRING);
        if (upgrade) {
            try (var c = db.getConnection(); var q = c.createStatement()) {
                assertThat(JdbcRetiredDatasetManifestReclamation.reclaim(c, 1)).isZero();
                assertThatThrownBy(() -> q.executeUpdate("""
                        DELETE FROM training_dataset_external_media_pages WHERE dataset_name='retired' AND ordinal=0
                        """)).hasMessageContaining("page is immutable");
            }
            Flyway.configure().dataSource(db).locations("classpath:db/migration").target("415").load().migrate();
        }
        try (var c = db.getConnection(); var q = c.createStatement()) {
            assertThatThrownBy(() -> q.executeUpdate("""
                    DELETE FROM training_dataset_external_media_pages WHERE dataset_name='active' AND ordinal=0
                    """)).hasMessageContaining("page is immutable");
            assertThatThrownBy(() -> q.executeUpdate("""
                    DELETE FROM training_dataset_external_media_pages WHERE dataset_name='partial' AND ordinal=1
                    """)).hasMessageContaining("page is immutable");
            assertThatThrownBy(() -> q.executeUpdate("""
                    UPDATE training_dataset_lifecycle SET media_discarded_declaration_pages=1,
                        media_declaration_discarded_at=clock_timestamp() WHERE dataset_name='retired'
                    """)).hasMessageContaining("Discard audit");
        }
        try (var c = db.getConnection(); var q = c.createStatement()) {
            c.setAutoCommit(false);
            try (var locked = q.executeQuery("""
                    SELECT 1 FROM training_dataset_lifecycle WHERE dataset_name='retired' FOR UPDATE
                    """)) {
                assertThat(locked.next()).isTrue();
                assertThat(store.reclaimRetiredPhysicalManifests(1)).isZero();
            } finally {
                c.rollback();
            }
        }
        assertThat(store.reclaimRetiredPhysicalManifests(1)).isEqualTo(1);
        assertThat(store.reclaimRetiredPhysicalManifests(1)).isEqualTo(1);
        assertThat(store.reclaimRetiredPhysicalManifests(1)).isZero();
        var releaseTime = partialDefinition.retentionUntil().plusSeconds(1);
        var claims = store.claimSourceReleases(partial, releaseTime);
        assertThat(claims).hasSize(1);
        assertThat(store.reclaimRetiredPhysicalManifests(1)).isZero();
        assertThat(store.acknowledgeSourceRelease(claims.get(0), releaseTime).state())
                .isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(store.reclaimRetiredPhysicalManifests(1)).isEqualTo(1);
        assertThat(store.reclaimRetiredPhysicalManifests(1)).isZero();
        assertDiscardAudit(db);
    }

    private static void assertDiscardAudit(DataSource db) throws Exception {
        try (var c = db.getConnection(); var q = c.createStatement()) {
            assertThatThrownBy(() -> q.executeUpdate("""
                    DELETE FROM training_dataset_external_media_pages WHERE dataset_name='partial' AND ordinal=0
                    """)).hasMessageContaining("page is immutable");
            try (var rows = q.executeQuery("""
                    SELECT l.dataset_name,l.media_declared_pages,l.media_proved_pages,
                        l.media_discarded_declaration_pages,(l.media_declaration_discarded_at IS NOT NULL),
                        (SELECT count(*) FROM training_dataset_external_media_pages p
                            WHERE p.dataset_name=l.dataset_name),
                        (SELECT count(*) FROM training_dataset_external_media_proof_nodes n
                            WHERE n.dataset_name=l.dataset_name)
                    FROM training_dataset_lifecycle l ORDER BY l.dataset_name
                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("active");
                assertThat(rows.getInt(4)).isZero();
                assertThat(rows.getLong(6)).isEqualTo(2);
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("partial");
                assertThat(rows.getInt(2)).isEqualTo(2);
                assertThat(rows.getInt(3)).isEqualTo(1);
                assertThat(rows.getInt(4)).isEqualTo(1);
                assertThat(rows.getBoolean(5)).isTrue();
                assertThat(rows.getLong(6)).isEqualTo(1);
                assertThat(rows.getLong(7)).isEqualTo(1);
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("retired");
                assertThat(rows.getInt(2)).isEqualTo(2);
                assertThat(rows.getInt(3)).isZero();
                assertThat(rows.getInt(4)).isEqualTo(2);
                assertThat(rows.getBoolean(5)).isTrue();
                assertThat(rows.getLong(6)).isZero();
                assertThat(rows.getLong(7)).isZero();
                assertThat(rows.next()).isFalse();
            }
        }
    }

    @Test
    void originalPagedQualityAssignmentsAreAtomicAndCannotQualifyPublicationAlone() throws Exception {
        verifyPagedQualityIntake(SharedPostgresContainer.migratedDataSource("media_quality_paged_intake"));
    }

    static void verifyPagedQualityIntake(DataSource db) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "qualitypages"), 1);
        var media = pages(17, false);
        var quality = qualityPages(media);
        var logical = enroll(store, key, media.header(), quality.header());
        var now = logical.createdAt();
        var original = media.pages().get(0);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", original, now))
                .hasMessageContaining("Quality declaration requires");
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.appendPagedDeclaration(
                    c, key, media.header(), original, null)).hasMessageContaining("matching unsealed media declaration");
            c.rollback();
        }
        var other = quality.pages().get(1);
        var foreign = new DatasetMediaPageDeclaration.Page(0, original.declaration(), original.siblings(), other);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", foreign, now))
                .hasMessageContaining("exact original media page");
        var assignments = new ArrayList<>(quality.pages().get(0).assignments());
        var first = assignments.get(0);
        assignments.set(0, new DatasetPagedMediaQualityDeclaration.Assignment(first.memberId(), "substituted", first.split()));
        var changed = new DatasetMediaPageDeclaration.Page(0, original.declaration(), original.siblings(),
                new DatasetPagedMediaQualityDeclaration.Page(assignments, quality.pages().get(0).siblings()));
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", changed, now))
                .hasMessageContaining("original policy root");
        // Bypass the Java admission to prove the authoritative PostgreSQL guard independently.
        assertRawQualityPageRejected(db, key, media.header(), foreign, "exact original media page");
        assertRawQualityPageRejected(db, key, media.header(), changed, "original policy root");
        for (var page : media.pages()) {
            var qualified = new DatasetMediaPageDeclaration.Page(page.ordinal(), page.declaration(), page.siblings(),
                    quality.pages().get(page.ordinal()));
            store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", qualified, now);
            JdbcDatasetReadBatchLookupTest.store(db).appendMediaDeclarationPage(
                    key, logical.definitionSha256(), "owner", qualified, now);
        }
        assertThat(store.mediaDeclarationProgress(key, "owner", now).declaredPages()).isEqualTo(3);
        assertThat(store.mediaDeclarationProgress(key, "owner", now).verifiedPages()).isZero();
        assertThat(store.externalMedia(key)).isEmpty();
        try (var c = db.getConnection(); var q = c.createStatement()) {
            try (var rows = q.executeQuery("""
                    SELECT ordinal,quality_wire,quality_leaf_sha256 FROM training_dataset_external_media_pages
                    WHERE dataset_name='qualitypages' ORDER BY ordinal
                    """)) {
                for (int ordinal = 0; ordinal < 3; ordinal++) {
                    var declared = quality.pages().get(ordinal);
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isEqualTo(ordinal);
                    assertThat(rows.getString(2)).isEqualTo(declared.canonicalWire());
                    assertThat(rows.getString(3)).isEqualTo(DatasetPagedMediaQualityDeclaration.leafSha256(
                            ordinal, declared.assignments().size(), declared.canonicalWire()));
                }
                assertThat(rows.next()).isFalse();
            }
            assertThatThrownBy(() -> q.executeUpdate("""
                    UPDATE training_dataset_external_media_pages SET quality_leaf_sha256=repeat('0',64)
                    WHERE dataset_name='qualitypages' AND ordinal=0
                    """)).hasMessageContaining("immutable");
            assertThatThrownBy(() -> q.executeUpdate("""
                    UPDATE training_dataset_lifecycle SET state='PUBLISHED' WHERE dataset_name='qualitypages'
                    """)).isInstanceOf(java.sql.SQLException.class);
        }
        assertThat(store.retire(key, now).state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(store.reclaimRetiredPhysicalManifests(1)).isOne();
        assertThat(store.reclaimRetiredPhysicalManifests(2)).isEqualTo(2);
        assertThat(store.reclaimRetiredPhysicalManifests(1)).isZero();
    }

    private static void assertRawQualityPageRejected(DataSource db, Key key,
            DatasetMediaPageDeclaration.Header media, DatasetMediaPageDeclaration.Page page, String error)
            throws Exception {
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            var mediaSiblings = c.createArrayOf("text", page.siblings().toArray(String[]::new));
            var qualitySiblings = c.createArrayOf("text", page.quality().siblings().toArray(String[]::new));
            try (var insert = c.prepareStatement("""
                    INSERT INTO training_dataset_external_media_pages
                    (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,
                    declaration,declaration_sha256,declaration_wire,declaration_leaf_sha256,declared_siblings,
                    quality_wire,quality_leaf_sha256,quality_siblings)
                    SELECT ?,?,?,?,?,?,payload,encode(sha256(convert_to(payload::text,'UTF8')),'hex'),
                        ?,?,?,?,?,? FROM (VALUES (CAST(? AS jsonb))) AS page(payload)
                    """)) {
                int i = JdbcTrainingDatasetLifecycleStore.bindKey(insert, key, 1);
                insert.setInt(i++, page.ordinal());
                insert.setString(i++, page.canonicalWire());
                insert.setString(i++, page.require(media));
                insert.setArray(i++, mediaSiblings);
                String wire = page.quality().canonicalWire();
                insert.setString(i++, wire);
                insert.setString(i++, DatasetPagedMediaQualityDeclaration.leafSha256(
                        page.ordinal(), page.quality().assignments().size(), wire));
                insert.setArray(i++, qualitySiblings);
                insert.setString(i, page.canonicalWire());
                assertThatThrownBy(insert::executeUpdate).hasMessageContaining(error);
            } finally {
                c.rollback();
                mediaSiblings.free();
                qualitySiblings.free();
            }
        }
    }

    private record CommittedQuality(DatasetPagedMediaQualityDeclaration.Header header,
            List<DatasetPagedMediaQualityDeclaration.Page> pages) {}

    private static CommittedQuality qualityPages(CommittedPages media) {
        return qualityPages(media, false);
    }

    private static CommittedQuality qualityPages(CommittedPages media, boolean splitGroup) {
        return qualityPages(media, splitGroup, false);
    }

    private static CommittedQuality qualityPages(CommittedPages media, boolean splitGroup, boolean overlap) {
        return qualityPages(media, splitGroup, overlap, "NONE");
    }

    private static CommittedQuality qualityPages(CommittedPages media, boolean splitGroup, boolean overlap,
            String cohortMode) {
        return qualityPages(media, splitGroup, overlap, cohortMode, "NONE");
    }

    private static CommittedQuality qualityPages(CommittedPages media, boolean splitGroup, boolean overlap,
            String cohortMode, String validatorMode) {
        return qualityPages(media, splitGroup, overlap, cohortMode, validatorMode, "NONE");
    }

    private static CommittedQuality qualityPages(CommittedPages media, boolean splitGroup, boolean overlap,
            String cohortMode, String validatorMode, String similarityMode) {
        var assignments = media.pages().stream().map(page -> page.declaration().members().stream()
                .map(member -> {
                    boolean first = member.memberId().equals("sample-000000");
                    boolean last = member.memberId().equals("sample-000008");
                    var cohorts = new ArrayList<DatasetPagedMediaQualityDeclaration.Cohort>();
                    if (!"NONE".equals(cohortMode) && (first || (last && !"SINGLE".equals(cohortMode)))) {
                        cohorts.add(new DatasetPagedMediaQualityDeclaration.Cohort("episode", "EPISODE",
                                "CHANGED".equals(cohortMode) && last ? "d".repeat(64) : "e".repeat(64)));
                    }
                    if (!"NONE".equals(cohortMode) && !"SINGLE".equals(cohortMode)
                            && (last || member.memberId().equals("sample-000001"))) {
                        cohorts.add(new DatasetPagedMediaQualityDeclaration.Cohort("document", "DOCUMENT",
                                "f".repeat(64)));
                    }
                    return new DatasetPagedMediaQualityDeclaration.Assignment(member.memberId(),
                            splitGroup && (first || last) ? "shared-cohort" : "cohort-" + member.memberId(),
                            (splitGroup || overlap || "LEAK".equals(cohortMode)) && last ? "TEST" : "TRAIN", cohorts,
                            validatorObservation(member, validatorMode, last));
                }).toList()).toList();
        int depth = media.header().depth();
        int width = 1 << depth;
        var nodes = new ArrayList<List<String>>();
        var leaves = new ArrayList<String>();
        for (int i = 0; i < width; i++) {
            if (i < assignments.size()) {
                var page = new DatasetPagedMediaQualityDeclaration.Page(assignments.get(i), List.of());
                leaves.add(DatasetPagedMediaQualityDeclaration.leafSha256(i, page.assignments().size(), page.canonicalWire()));
            } else {
                leaves.add(DatasetPagedMediaQualityDeclaration.emptySha256(0));
            }
        }
        nodes.add(leaves);
        for (int level = 0; level < depth; level++) {
            var child = nodes.get(level);
            var parent = new ArrayList<String>();
            for (int i = 0; i < child.size(); i += 2) {
                parent.add(DatasetPagedMediaQualityDeclaration.combine(child.get(i), child.get(i + 1)));
            }
            nodes.add(parent);
        }
        var pages = new ArrayList<DatasetPagedMediaQualityDeclaration.Page>();
        for (int i = 0; i < assignments.size(); i++) {
            var siblings = new ArrayList<String>();
            for (int level = 0; level < depth; level++) siblings.add(nodes.get(level).get((i >>> level) ^ 1));
            pages.add(new DatasetPagedMediaQualityDeclaration.Page(assignments.get(i), siblings));
        }
        return new CommittedQuality(new DatasetPagedMediaQualityDeclaration.Header(
                DatasetPagedMediaQualityDeclaration.FORMAT, "quality-v2", List.of("TRAINING"), Map.of("TRAIN", 1),
                media.header().memberCount(), nodes.get(depth).get(0), validatorPlan(validatorMode),
                similarityReview(media, similarityMode)), pages);
    }

    private static DatasetSimilarityReviewEvidence similarityReview(CommittedPages media, String mode) {
        if (mode.equals("NONE")) return null;
        var review = new DatasetSimilarityReviewEvidence("a".repeat(64), "b".repeat(64), "generation-1",
                "COSINE_DISTANCE_PPM", 100_000, List.of("IMAGE", "TEXT"));
        String chain = null;
        for (var page : media.pages()) {
            var slices = new java.util.HashMap<String, String>();
            for (var member : page.declaration().members()) {
                byte[] bytes = fixtureBytes(false, Math.toIntExact(member.object().sizeBytes()));
                var slice = java.util.Arrays.copyOfRange(bytes, Math.toIntExact(member.offset()),
                        Math.toIntExact(member.offset() + member.length()));
                slices.put(member.memberId(), Sha256Digests.sha256Hex(slice));
            }
            chain = DatasetSimilarityReviewEvidence.pagedSourceChain(chain,
                    DatasetSimilarityReviewEvidence.pagedSourcePage(page.ordinal(), slices));
        }
        String binding = review.pagedSourceFingerprint(media.header().memberCount(), chain);
        return new DatasetSimilarityReviewEvidence(mode.equals("WRONG_MODEL") ? "c".repeat(64) : review.modelSha256(),
                review.reportSha256(), mode.equals("WRONG_GENERATION") ? "generation-2" : review.indexGeneration(),
                review.metric(), review.threshold(), review.modalities(),
                mode.equals("WRONG_SOURCE") ? "0".repeat(64) : binding);
    }

    private static DatasetPagedMediaQualityDeclaration.ValidatorPlan validatorPlan(String mode) {
        if (mode.equals("NONE")) return null;
        return new DatasetPagedMediaQualityDeclaration.ValidatorPlan(
                mode.equals("WRONG_PRODUCER") ? "a".repeat(64)
                        : FrozenMediaValidatorReport.producerIdentity("tenant-a", "owner"),
                "b".repeat(64), new FrozenMediaValidatorReport.Thresholds(
                        800_000, 900_000, 500_000, 250_000, 5, 2, 2, 2, 2,
                        mode.startsWith("TIME_") ? new FrozenMediaValidatorReport.TimeCoverage(1000, 4000, 1000, 2)
                                : null));
    }

    private static FrozenMediaValidatorReport.Observation validatorObservation(
            DatasetExternalMediaManifest.DeclaredMember member, String mode, boolean last) {
        if (mode.equals("NONE")) return null;
        byte[] bytes = fixtureBytes(false, Math.toIntExact(member.object().sizeBytes()));
        var slice = java.util.Arrays.copyOfRange(bytes, Math.toIntExact(member.offset()),
                Math.toIntExact(member.offset() + member.length()));
        boolean foreign = last && mode.equals("WRONG_DIGEST");
        boolean categoryB = last && !mode.equals("COVERAGE");
        String suffix = categoryB ? "b" : "a";
        return new FrozenMediaValidatorReport.Observation(member.memberId(),
                foreign ? "0".repeat(64) : Sha256Digests.sha256Hex(slice),
                !(last && mode.equals("MEMBER_INVALID")), true, true, 10,
                mode.equals("AGGREGATE") ? 8 : 10, 2, 0, last && mode.equals("CLOCK") ? 6 : 5,
                "category-" + suffix, "source-" + suffix, "region-" + suffix, "scene-" + suffix,
                mode.startsWith("TIME_") ? new FrozenMediaValidatorReport.EventTime(
                        last && mode.equals("TIME_PASS") ? 2000 : 1000, Sha256Digests.sha256Hex(slice)) : null);
    }

    @Test
    void pagedQualityVerifiesOriginalSlicesAndRejectsCrossPageCopyAndGroupLeakage() throws Exception {
        verifyPagedQualityProof(SharedPostgresContainer.migratedDataSource("media_quality_paged_proof"));
    }

    static void verifyPagedQualityProof(DataSource db) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var good = prepareQualityProof(store, "qualitygood", 17, false, false);
        String chain = null;
        for (int ordinal = 0; ordinal < 3; ordinal++) {
            var observed = proveQualityMediaPage(store, good, ordinal);
            var actual = observed.page();
            var verified = qualityFixtureSlices(actual.retained());
            var current = ordinal == 0 ? recheckQualityAuthorityAfterMutation(db, store, good, observed, verified)
                    : observed.authority();
            assertThat(store.recordPagedQualityProof(good.key(), good.intent(), current, ordinal,
                    verified, good.now())).isEqualTo(ordinal + 1);
            assertThat(store.recordPagedQualityProof(good.key(), good.intent(), current, ordinal,
                    verified, good.now())).isEqualTo(ordinal + 1);
            chain = DatasetPagedMediaQualityDeclaration.sliceChainSha256(chain,
                    DatasetPagedMediaQualityDeclaration.slicePageSha256(actual, verified));
            var changed = new java.util.HashMap<>(verified);
            changed.put(actual.retained().members().get(0).memberId(), "0".repeat(64));
            assertThatThrownBy(() -> store.recordPagedQualityProof(good.key(), good.intent(), current,
                    actual.declaration().ordinal(), changed, good.now())).hasMessageContaining("cannot change on replay");
        }
        assertThat(store.mediaDeclarationProgress(good.key(), "owner", good.now()).qualityProofPages()).isEqualTo(3);
        try (var c = db.getConnection(); var q = c.createStatement(); var rows = q.executeQuery("""
                SELECT media_quality_proved_pages,media_quality_slice_chain_sha256,media_quality_train_count,
                    (SELECT count(*) FROM training_dataset_paged_quality_members p WHERE p.dataset_name='qualitygood')
                FROM training_dataset_lifecycle WHERE dataset_name='qualitygood'
                """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getInt(1)).isEqualTo(3);
            assertThat(rows.getString(2)).isEqualTo(chain);
            assertThat(rows.getInt(3)).isEqualTo(17);
            assertThat(rows.getLong(4)).isEqualTo(17);
        }
        var authority = store.beginPagedMediaAuthority(good.key(), good.intent(), "d".repeat(64), good.now());
        assertThatThrownBy(() -> store.markPagedSnapshotPublished(
                good.key(), good.publication(), good.intent(), authority, good.now()))
                .hasStackTraceContaining("Original quality receipt requires complete current global proof");
        assertThat(store.externalMedia(good.key())).isEmpty();
        assertThat(store.advancePagedQualityScan(good.key(), good.intent(), authority, good.now())).isTrue();
        assertThat(store.mediaDeclarationProgress(good.key(), "owner", good.now()).qualityScannedMembers())
                .isEqualTo(17);
        try (var c = db.getConnection(); var q = c.createStatement()) {
            assertThatThrownBy(() -> q.executeUpdate("""
                    UPDATE training_dataset_lifecycle SET media_quality_scan_member='forged'
                    WHERE dataset_name='qualitygood'
                    """)).hasMessageContaining("cursor cannot be manufactured");
            q.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('quality_before_seal_changed')");
        }
        assertThatThrownBy(() -> store.markPagedSnapshotPublished(good.key(), good.publication(),
                good.intent(), authority, good.now())).hasMessageContaining("authorization changed");
        var sealAuthority = store.beginPagedMediaAuthority(good.key(), good.intent(), "d".repeat(64), good.now());
        for (int ordinal = 0; ordinal < 3; ordinal++) {
            sealAuthority = store.recordPagedMediaAuthority(good.key(), good.intent(), sealAuthority, ordinal, good.now());
        }
        store.markPagedSnapshotPublished(good.key(), good.publication(), good.intent(), sealAuthority, good.now());
        var passing = store.externalMediaQuality(good.key()).orElseThrow();
        assertThat(passing.algorithm()).isEqualTo(DatasetExternalMediaQualityDecision.EXACT_MEDIA_V2);
        var document = CanonicalJsonMapper.readValueUnchecked(
                good.logical().definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        var header = DatasetMediaPageDeclaration.readHeader(document.get("external_media"));
        var policy = DatasetPagedMediaQualityDeclaration.readHeader(document.get("external_media_quality"), header);
        assertThat(passing.policySha256()).isEqualTo(DatasetPagedMediaQualityDeclaration.policySha256(policy));
        try (var c = db.getConnection(); var q = c.createStatement()) {
            q.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('quality_read_authority_changed')");
        }
        var recheck = store.beginPublishedQualityAuthority(good.key(), passing.proofRootSha256(), "owner",
                "d".repeat(64), good.now());
        assertThat(recheck.checkedPages()).isZero();
        for (int ordinal = 0; ordinal < 3; ordinal++) {
            recheck = store.recordPublishedQualityAuthority(good.key(), passing.proofRootSha256(),
                    "owner", recheck, ordinal, good.now());
        }
        assertThat(recheck.checkedPages()).isEqualTo(3);
        assertThat(store.externalMediaQuality(good.key())).contains(passing);
        var overlap = prepareQualityProof(store, "qualityoverlap", 9, false, false, true);
        for (int ordinal = 0; ordinal < 2; ordinal++) {
            var observed = proveQualityMediaPage(store, overlap, ordinal);
            store.recordPagedQualityProof(overlap.key(), overlap.intent(), observed.authority(), ordinal,
                    qualityFixtureSlices(observed.page().retained()), overlap.now());
        }
        var checked = store.beginPagedMediaAuthority(overlap.key(), overlap.intent(), "d".repeat(64), overlap.now());
        assertThatThrownBy(() -> store.advancePagedQualityScan(overlap.key(), overlap.intent(), checked, overlap.now()))
                .hasStackTraceContaining("CROSS_SPLIT_OVERLAP");
        var large = prepareQualityProof(store, "qualitylarge", 129, false, false);
        for (int ordinal = 0; ordinal < 17; ordinal++) {
            var observed = proveQualityMediaPage(store, large, ordinal);
            store.recordPagedQualityProof(large.key(), large.intent(), observed.authority(), ordinal,
                    qualityFixtureSlices(observed.page().retained()), large.now());
        }
        var largeChecked = store.beginPagedMediaAuthority(large.key(), large.intent(), "d".repeat(64), large.now());
        assertThat(store.advancePagedQualityScan(large.key(), large.intent(), largeChecked, large.now())).isFalse();
        assertThat(store.mediaDeclarationProgress(large.key(), "owner", large.now()).qualityScannedMembers())
                .isEqualTo(128);
        assertThat(store.advancePagedQualityScan(large.key(), large.intent(), largeChecked, large.now())).isTrue();
        assertThat(store.mediaDeclarationProgress(large.key(), "owner", large.now()).qualityScannedMembers())
                .isEqualTo(129);
        store.markPagedSnapshotPublished(large.key(), large.publication(), large.intent(), largeChecked, large.now());
        verifyPagedQualityLeak(db, store, "qualitycopy", true, false, "DUPLICATE_SLICE_CONTENT");
        verifyPagedQualityLeak(db, store, "qualitygroup", false, true, "CROSS_SPLIT_GROUP");
    }

    @Test
    void completeOriginalPagedSimilarityReviewBindsActualSourceModelAndGeneration() throws Exception {
        verifyCompletePagedSimilarityReview(SharedPostgresContainer.migratedDataSource("media_quality_similarity"));
    }

    static void verifyCompletePagedSimilarityReview(DataSource db) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        for (String mode : List.of("PASS", "WRONG_SOURCE", "WRONG_MODEL", "WRONG_GENERATION")) {
            String name = "similarity" + mode.toLowerCase(Locale.ROOT).replace("_", "");
            int members = mode.equals("PASS") ? 129 : 9;
            int pages = (members + 7) / 8;
            var input = prepareQualityProof(store, name, members, false, false, false, "NONE", "NONE", mode);
            for (int ordinal = 0; ordinal < pages; ordinal++) {
                var observed = proveQualityMediaPage(store, input, ordinal);
                var slices = qualityFixtureSlices(observed.page().retained());
                store.recordPagedQualityProof(input.key(), input.intent(), observed.authority(), ordinal,
                        slices, input.now());
                // Exact receipt repeat cannot advance the independent source chain twice.
                store.recordPagedQualityProof(input.key(), input.intent(), observed.authority(), ordinal,
                        slices, input.now());
            }
            var current = store.beginPagedMediaAuthority(input.key(), input.intent(), "d".repeat(64), input.now());
            int scanPages = (members + 127) / 128;
            for (int scan = 0; scan < scanPages; scan++) {
                assertThat(store.advancePagedQualityScan(input.key(), input.intent(), current, input.now()))
                        .isEqualTo(scan + 1 == scanPages);
            }
            if (!mode.equals("PASS")) {
                assertThatThrownBy(() -> store.markPagedSnapshotPublished(input.key(), input.publication(),
                        input.intent(), current, input.now()))
                        .hasStackTraceContaining("External similarity evidence differs from complete verified");
                continue;
            }
            store.markPagedSnapshotPublished(input.key(), input.publication(), input.intent(), current, input.now());
            var receipt = store.externalMediaQuality(input.key()).orElseThrow();
            assertThat(receipt.similarityEvidence()).isNotNull();
            assertThat(receipt.similarityEvidence().sourceBindingSha256())
                    .isEqualTo("54590439b56e4962d45f5cf82f3f0e023ac81375938417dd5a5cb8bab05ff42d");
            var document = CanonicalJsonMapper.readValueUnchecked(input.logical().definitionJson(),
                    com.fasterxml.jackson.databind.JsonNode.class);
            var media = DatasetMediaPageDeclaration.readHeader(document.get("external_media"));
            var policy = DatasetPagedMediaQualityDeclaration.readHeader(document.get("external_media_quality"), media);
            assertThat(receipt.similarityEvidence()).isEqualTo(policy.similarityEvidence());
            assertThat(receipt.policySha256()).isEqualTo(DatasetPagedMediaQualityDeclaration.policySha256(policy));
            receipt.requirePolicy(document.get("external_media_quality"));
            try (var c = db.getConnection(); var q = c.createStatement(); var rows = q.executeQuery("""
                    SELECT media_similarity_pages,media_similarity_roster_sha256
                    FROM training_dataset_lifecycle WHERE dataset_name='similaritypass'
                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isEqualTo(pages);
                assertThat(receipt.similarityEvidence().pagedSourceFingerprint(members, rows.getString(2)))
                        .isEqualTo(receipt.similarityEvidence().sourceBindingSha256());
                assertThatThrownBy(() -> q.executeUpdate("""
                        UPDATE training_dataset_lifecycle SET media_similarity_roster_sha256=repeat('a',64)
                        WHERE dataset_name='similaritypass'
                        """)).hasMessageContaining("advances only from its exact verified page");
            }
        }
    }

    @Test
    void priorValidatorQualityReceiptRemainsExactAcrossSimilarityUpgrade() throws Exception {
        verifyPriorValidatorSimilarityUpgrade(SharedPostgresContainer.isolatedDataSource("media_similarity_upgrade"));
    }

    @Test
    void historicalSingleSourcePagesRemainExactAcrossTimeAndMultiSourceUpgrade() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("media_time_source_upgrade");
        verifyPriorValidatorSimilarityUpgrade(db);
        var before = originalValidatorPages(db);
        assertThat(before).hasSize(2);
        var upgrade = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("426").load();
        assertThat(upgrade.migrate().migrationsExecuted).isEqualTo(2);
        upgrade.validate();
        assertThat(originalValidatorPages(db)).isEqualTo(before);
    }

    private static List<String> originalValidatorPages(DataSource db) throws SQLException {
        var evidence = new ArrayList<String>();
        try (var connection = db.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT to_jsonb(p)::text FROM training_dataset_external_media_pages p
                        WHERE dataset_name='priorvalidator' ORDER BY ordinal
                        """)) {
            while (rows.next()) {
                evidence.add(rows.getString(1));
            }
        }
        return List.copyOf(evidence);
    }

    static void verifyPriorValidatorSimilarityUpgrade(DataSource db) throws Exception {
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("423").load().migrate();
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var input = prepareQualityProof(store, "priorvalidator", 9, false, false, false, "NONE", "PASS");
        for (int ordinal = 0; ordinal < 2; ordinal++) {
            var observed = proveQualityMediaPage(store, input, ordinal);
            store.recordPagedQualityProof(input.key(), input.intent(), observed.authority(), ordinal,
                    qualityFixtureSlices(observed.page().retained()), input.now());
        }
        var current = store.beginPagedMediaAuthority(input.key(), input.intent(), "d".repeat(64), input.now());
        assertThat(store.advancePagedQualityScan(input.key(), input.intent(), current, input.now())).isTrue();
        store.markPagedSnapshotPublished(input.key(), input.publication(), input.intent(), current, input.now());
        var receipt = store.externalMediaQuality(input.key()).orElseThrow();
        var page = store.externalMediaPage(input.key(), 1).orElseThrow();
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("424").load().migrate();
        assertThat(store.externalMediaQuality(input.key())).contains(receipt);
        assertThat(store.externalMediaPage(input.key(), 1)).contains(page);
        assertThat(receipt.similarityEvidence()).isNull();
    }

    @Test
    void priorCohortQualityReceiptRemainsExactAcrossValidatorUpgrade() throws Exception {
        verifyPriorCohortValidatorUpgrade(SharedPostgresContainer.isolatedDataSource("media_validator_upgrade"));
    }

    static void verifyPriorCohortValidatorUpgrade(DataSource db) throws Exception {
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("422").load().migrate();
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var input = prepareQualityProof(store, "priorcohort", 9, false, false, false, "PASS");
        for (int ordinal = 0; ordinal < 2; ordinal++) {
            var observed = proveQualityMediaPage(store, input, ordinal);
            store.recordPagedQualityProof(input.key(), input.intent(), observed.authority(), ordinal,
                    qualityFixtureSlices(observed.page().retained()), input.now());
        }
        var checked = store.beginPagedMediaAuthority(input.key(), input.intent(), "d".repeat(64), input.now());
        assertThat(store.advancePagedQualityScan(input.key(), input.intent(), checked, input.now())).isTrue();
        store.markPagedSnapshotPublished(input.key(), input.publication(), input.intent(), checked, input.now());
        var receipt = store.externalMediaQuality(input.key()).orElseThrow();
        var original = store.externalMediaPage(input.key(), 1).orElseThrow();
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("423").load().migrate();
        assertThat(store.externalMediaQuality(input.key())).contains(receipt);
        assertThat(store.externalMediaPage(input.key(), 1)).contains(original);
        try (var c = db.getConnection(); var q = c.createStatement()) {
            q.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('validator_upgrade_current_authority')");
        }
        var current = store.beginPublishedQualityAuthority(input.key(), receipt.proofRootSha256(), "owner",
                "d".repeat(64), input.now());
        for (int ordinal = 0; ordinal < 2; ordinal++) {
            current = store.recordPublishedQualityAuthority(input.key(), receipt.proofRootSha256(), "owner",
                    current, ordinal, input.now());
        }
        assertThat(current.checkedPages()).isEqualTo(2);
        assertThat(store.externalMediaQuality(input.key())).contains(receipt);
    }

    @Test
    void producerAttestedPagedValidatorBindsActualSlicesAndGlobalThresholds() throws Exception {
        verifyProducerAttestedPagedValidator(SharedPostgresContainer.migratedDataSource("media_quality_validator"));
    }

    static void verifyProducerAttestedPagedValidator(DataSource db) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        for (String mode : List.of("PASS", "WRONG_PRODUCER", "WRONG_DIGEST", "MEMBER_INVALID", "CLOCK",
                "AGGREGATE", "COVERAGE")) {
            String name = "validator" + mode.toLowerCase(Locale.ROOT).replace("_", "");
            var input = prepareQualityProof(store, name, 9, false, false, false, "NONE", mode);
            var first = proveQualityMediaPage(store, input, 0);
            var firstSlices = qualityFixtureSlices(first.page().retained());
            if (mode.equals("WRONG_PRODUCER")) {
                assertThatThrownBy(() -> store.recordPagedQualityProof(input.key(), input.intent(),
                        first.authority(), 0, firstSlices, input.now())).hasStackTraceContaining("validator plan");
                continue;
            }
            store.recordPagedQualityProof(input.key(), input.intent(), first.authority(), 0, firstSlices, input.now());
            var second = proveQualityMediaPage(store, input, 1);
            var lastSlices = qualityFixtureSlices(second.page().retained());
            if (List.of("WRONG_DIGEST", "MEMBER_INVALID", "CLOCK").contains(mode)) {
                assertThatThrownBy(() -> store.recordPagedQualityProof(input.key(), input.intent(),
                        second.authority(), 1, lastSlices, input.now())).hasStackTraceContaining("validator blocked");
                assertThat(store.mediaDeclarationProgress(input.key(), "owner", input.now()).qualityProofPages())
                        .isOne();
                continue;
            }
            store.recordPagedQualityProof(input.key(), input.intent(), second.authority(), 1, lastSlices, input.now());
            assertThat(store.advancePagedQualityScan(input.key(), input.intent(), second.authority(), input.now()))
                    .isTrue();
            if (!mode.equals("PASS")) {
                assertThatThrownBy(() -> store.markPagedSnapshotPublished(input.key(), input.publication(),
                        input.intent(), second.authority(), input.now()))
                        .hasStackTraceContaining("validator blocked original aggregate");
                continue;
            }
            store.markPagedSnapshotPublished(input.key(), input.publication(), input.intent(),
                    second.authority(), input.now());
            var receipt = store.externalMediaQuality(input.key()).orElseThrow();
            var definition = CanonicalJsonMapper.readValueUnchecked(
                    input.logical().definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
            var media = DatasetMediaPageDeclaration.readHeader(definition.get("external_media"));
            var policy = DatasetPagedMediaQualityDeclaration.readHeader(definition.get("external_media_quality"), media);
            assertThat(receipt.policySha256()).isEqualTo(DatasetPagedMediaQualityDeclaration.policySha256(policy));
            try (var c = db.getConnection(); var q = c.createStatement(); var rows = q.executeQuery("""
                    SELECT media_validator_members,media_validator_required,media_validator_categories
                    FROM training_dataset_lifecycle WHERE dataset_name='validatorpass'
                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isEqualTo(9);
                assertThat(rows.getLong(2)).isEqualTo(90);
                assertThat(rows.getInt(3)).isEqualTo(2);
                assertThatThrownBy(() -> q.executeUpdate("""
                        UPDATE training_dataset_lifecycle SET media_validator_members=10
                        WHERE dataset_name='validatorpass'
                        """)).hasMessageContaining("derives only from verified page receipts");
            }
        }
    }

    @Test
    void pagedEventTimeCoverageRequiresDistinctOriginalBucketsAcrossPages() throws Exception {
        verifyPagedEventTimeCoverage(SharedPostgresContainer.migratedDataSource("media_quality_time"));
    }

    static void verifyPagedEventTimeCoverage(DataSource db) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        for (String mode : List.of("TIME_PASS", "TIME_COLLAPSE")) {
            String name = mode.toLowerCase(Locale.ROOT).replace("_", "");
            var input = prepareQualityProof(store, name, 9, false, false, false, "NONE", mode);
            var first = proveQualityMediaPage(store, input, 0);
            var firstSlices = qualityFixtureSlices(first.page().retained());
            assertThat(store.recordPagedQualityProof(input.key(), input.intent(), first.authority(),
                    0, firstSlices, input.now())).isOne();
            assertThat(store.recordPagedQualityProof(input.key(), input.intent(), first.authority(),
                    0, firstSlices, input.now())).isOne();
            var second = proveQualityMediaPage(store, input, 1);
            assertThat(store.recordPagedQualityProof(input.key(), input.intent(), second.authority(), 1,
                    qualityFixtureSlices(second.page().retained()), input.now())).isEqualTo(2);
            assertThat(store.advancePagedQualityScan(input.key(), input.intent(), second.authority(), input.now()))
                    .isTrue();
            if (mode.equals("TIME_COLLAPSE")) {
                assertThatThrownBy(() -> store.markPagedSnapshotPublished(input.key(), input.publication(),
                        input.intent(), second.authority(), input.now()))
                        .hasStackTraceContaining("aggregate UTC time coverage");
                continue;
            }
            store.markPagedSnapshotPublished(input.key(), input.publication(), input.intent(),
                    second.authority(), input.now());
            var receipt = store.externalMediaQuality(input.key()).orElseThrow();
            var definition = CanonicalJsonMapper.readValueUnchecked(
                    input.logical().definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
            var media = DatasetMediaPageDeclaration.readHeader(definition.get("external_media"));
            var policy = DatasetPagedMediaQualityDeclaration.readHeader(definition.get("external_media_quality"), media);
            assertThat(receipt.policySha256()).isEqualTo(DatasetPagedMediaQualityDeclaration.policySha256(policy));
        }
        try (var c = db.getConnection(); var q = c.createStatement(); var rows = q.executeQuery("""
                SELECT dataset_name,count(*) FROM training_dataset_paged_validator_coverage
                WHERE kind='time' AND dataset_name IN ('timepass','timecollapse')
                GROUP BY dataset_name ORDER BY dataset_name
                """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("timecollapse");
            assertThat(rows.getInt(2)).isOne();
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("timepass");
            assertThat(rows.getInt(2)).isEqualTo(2);
            assertThat(rows.next()).isFalse();
            assertThatThrownBy(() -> q.executeUpdate("""
                    UPDATE training_dataset_paged_validator_coverage SET value='99'
                    WHERE kind='time' AND dataset_name='timecollapse'
                    """)).hasMessageContaining("only from exact original page receipts");
        }
    }

    @Test
    void priorPagedQualityRootRemainsExactAcrossCohortUpgrade() throws Exception {
        verifyPriorPagedQualityCohortUpgrade(SharedPostgresContainer.isolatedDataSource("media_quality_cohort_upgrade"));
    }

    static void verifyPriorPagedQualityCohortUpgrade(DataSource db) throws Exception {
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("419").load().migrate();
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var input = prepareQualityProof(store, "priorquality", 9, false, false);
        for (int ordinal = 0; ordinal < 2; ordinal++) {
            var observed = proveQualityMediaPage(store, input, ordinal);
            store.recordPagedQualityProof(input.key(), input.intent(), observed.authority(), ordinal,
                    qualityFixtureSlices(observed.page().retained()), input.now());
        }
        var checked = store.beginPagedMediaAuthority(input.key(), input.intent(), "d".repeat(64), input.now());
        assertThat(store.advancePagedQualityScan(input.key(), input.intent(), checked, input.now())).isTrue();
        store.markPagedSnapshotPublished(input.key(), input.publication(), input.intent(), checked, input.now());
        var receipt = store.externalMediaQuality(input.key()).orElseThrow();
        var rootPage = store.externalMediaPage(input.key(), 0).orElseThrow();
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("422").load().migrate();
        assertThat(store.externalMediaQuality(input.key())).contains(receipt);
        assertThat(store.externalMediaPage(input.key(), 0)).contains(rootPage);
        try (var c = db.getConnection(); var q = c.createStatement()) {
            q.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('cohort_upgrade_reauthorization')");
        }
        var renewed = store.beginPublishedQualityAuthority(input.key(), receipt.proofRootSha256(), "owner",
                "d".repeat(64), input.now());
        assertThat(renewed.checkedPages()).isZero();
        for (int ordinal = 0; ordinal < 2; ordinal++) {
            renewed = store.recordPublishedQualityAuthority(input.key(), receipt.proofRootSha256(), "owner",
                    renewed, ordinal, input.now());
        }
        assertThat(renewed.checkedPages()).isEqualTo(2);
        assertThat(store.externalMediaQuality(input.key())).contains(receipt);
    }

    @Test
    void originalPagedOverlappingCohortsRequireEveryReviewedMemberAndExactSplit() throws Exception {
        verifyOriginalPagedOverlappingCohorts(SharedPostgresContainer.migratedDataSource("media_quality_cohorts"));
    }

    static void verifyOriginalPagedOverlappingCohorts(DataSource db) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        for (String mode : List.of("PASS", "LEAK", "CHANGED", "SINGLE")) {
            String name = "cohort" + mode.toLowerCase(Locale.ROOT);
            var input = prepareQualityProof(store, name, 9, false, false, false, mode);
            var first = proveQualityMediaPage(store, input, 0);
            store.recordPagedQualityProof(input.key(), input.intent(), first.authority(), 0,
                    qualityFixtureSlices(first.page().retained()), input.now());
            var second = proveQualityMediaPage(store, input, 1);
            var values = qualityFixtureSlices(second.page().retained());
            if (mode.equals("LEAK") || mode.equals("CHANGED")) {
                assertThatThrownBy(() -> store.recordPagedQualityProof(input.key(), input.intent(),
                        second.authority(), 1, values, input.now()))
                        .hasStackTraceContaining("CROSS_SPLIT_OR_CHANGED_COHORT");
                assertThat(store.mediaDeclarationProgress(input.key(), "owner", input.now()).qualityProofPages())
                        .isOne();
                continue;
            }
            store.recordPagedQualityProof(input.key(), input.intent(), second.authority(), 1, values, input.now());
            assertThat(store.advancePagedQualityScan(input.key(), input.intent(), second.authority(), input.now()))
                    .isTrue();
            if (mode.equals("SINGLE")) {
                assertThatThrownBy(() -> store.markPagedSnapshotPublished(input.key(), input.publication(),
                        input.intent(), second.authority(), input.now()))
                        .hasStackTraceContaining("INCOMPLETE_REVIEWED_COHORT");
                continue;
            }
            store.markPagedSnapshotPublished(input.key(), input.publication(), input.intent(),
                    second.authority(), input.now());
            assertThat(store.externalMediaQuality(input.key())).isPresent();
            try (var c = db.getConnection(); var q = c.createStatement(); var rows = q.executeQuery("""
                    SELECT count(*),sum(member_count) FROM training_dataset_paged_quality_cohorts
                    WHERE dataset_name='cohortpass'
                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isEqualTo(2);
                assertThat(rows.getInt(2)).isEqualTo(4);
                assertThatThrownBy(() -> q.executeUpdate("""
                        UPDATE training_dataset_paged_quality_cohorts SET member_count=3
                        WHERE dataset_name='cohortpass'
                        """)).hasMessageContaining("derived only from its exact quality page receipt");
            }
        }
    }

    private static DatasetMediaPageDeclaration.AuthorityCheck recheckQualityAuthorityAfterMutation(
            DataSource db, JdbcTrainingDatasetLifecycleStore store, QualityInput good, QualityObservation observed,
            Map<String, String> actualSlices) throws Exception {
        try (var c = db.getConnection(); var q = c.createStatement()) {
            q.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('changed_before_quality_receipt')");
            assertThatThrownBy(() -> q.executeUpdate("""
                    INSERT INTO training_dataset_paged_quality_members
                        (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,member_id,
                         group_id,split,object_sha256,slice_start,slice_end,slice_sha256)
                    VALUES ('tenant-a','lake','ml','qualitygood',1,0,'sample-000000','cohort-sample-000000',
                        'TRAIN',repeat('a',64),0,1,repeat('b',64))
                    """)).hasMessageContaining("authorized original exact page");
        }
        assertThatThrownBy(() -> store.recordPagedQualityProof(good.key(), good.intent(), observed.authority(), 0,
                actualSlices, good.now())).hasMessageContaining("authorization changed");
        assertThat(store.mediaDeclarationProgress(good.key(), "owner", good.now()).qualityProofPages()).isZero();
        var current = store.beginPagedMediaAuthority(good.key(), good.intent(), "d".repeat(64), good.now());
        assertThat(current.provedPages()).isOne();
        assertThat(current.checkedPages()).isZero();
        assertThat(store.pagedMediaAuthorityPage(good.key(), good.intent(), current, good.now()).ordinal()).isZero();
        current = store.recordPagedMediaAuthority(good.key(), good.intent(), current, 0, good.now());
        assertThat(store.nextPagedQualityProof(good.key(), good.intent(), current, good.now())).contains(observed.page());
        return current;
    }

    private static void verifyPagedQualityLeak(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            String name, boolean copiedSlice, boolean splitGroup, String expected) throws Exception {
        var input = prepareQualityProof(store, name, 9, copiedSlice, splitGroup);
        var first = proveQualityMediaPage(store, input, 0);
        var firstSlices = qualityFixtureSlices(first.page().retained());
        assertThat(store.recordPagedQualityProof(input.key(), input.intent(), first.authority(), 0,
                firstSlices, input.now())).isOne();
        var last = proveQualityMediaPage(store, input, 1);
        var lastSlices = qualityFixtureSlices(last.page().retained());
        if (copiedSlice) {
            assertThat(last.page().retained().members().get(0).objectSha256())
                    .isNotEqualTo(first.page().retained().members().get(0).objectSha256());
            assertThat(lastSlices).containsValue(firstSlices.get("sample-000000"));
        }
        assertThatThrownBy(() -> store.recordPagedQualityProof(input.key(), input.intent(), last.authority(), 1,
                lastSlices, input.now())).hasStackTraceContaining(expected);
        assertThat(store.mediaDeclarationProgress(input.key(), "owner", input.now()).qualityProofPages()).isOne();
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT count(*) FROM training_dataset_paged_quality_members WHERE dataset_name=? AND ordinal=1
                """)) {
            q.setString(1, name);
            try (var rows = q.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
            }
        }
        assertThat(store.externalMedia(input.key())).isEmpty();
    }

    private record QualityInput(Key key, TrainingDatasetVersion logical, Intent intent, SnapshotPublication publication,
            Instant horizon, Instant now) {}

    private record QualityObservation(DatasetPagedMediaQualityDeclaration.ProofPage page,
            DatasetMediaPageDeclaration.AuthorityCheck authority) {}

    private static QualityInput prepareQualityProof(JdbcTrainingDatasetLifecycleStore store, String name, int count,
            boolean copiedSlice, boolean splitGroup) {
        return prepareQualityProof(store, name, count, copiedSlice, splitGroup, false);
    }

    private static QualityInput prepareQualityProof(JdbcTrainingDatasetLifecycleStore store, String name, int count,
            boolean copiedSlice, boolean splitGroup, boolean overlap) {
        return prepareQualityProof(store, name, count, copiedSlice, splitGroup, overlap, "NONE");
    }

    private static QualityInput prepareQualityProof(JdbcTrainingDatasetLifecycleStore store, String name, int count,
            boolean copiedSlice, boolean splitGroup, boolean overlap, String cohortMode) {
        return prepareQualityProof(store, name, count, copiedSlice, splitGroup, overlap, cohortMode, "NONE");
    }

    private static QualityInput prepareQualityProof(JdbcTrainingDatasetLifecycleStore store, String name, int count,
            boolean copiedSlice, boolean splitGroup, boolean overlap, String cohortMode, String validatorMode) {
        return prepareQualityProof(store, name, count, copiedSlice, splitGroup, overlap, cohortMode, validatorMode,
                "NONE");
    }

    private static QualityInput prepareQualityProof(JdbcTrainingDatasetLifecycleStore store, String name, int count,
            boolean copiedSlice, boolean splitGroup, boolean overlap, String cohortMode, String validatorMode,
            String similarityMode) {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), 1);
        var media = pages(count, false, true, copiedSlice, overlap);
        var quality = qualityPages(media, splitGroup, overlap, cohortMode, validatorMode, similarityMode);
        var logical = enroll(store, key, media.header(), quality.header());
        var now = logical.createdAt();
        for (var page : media.pages()) {
            store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner",
                    new DatasetMediaPageDeclaration.Page(page.ordinal(), page.declaration(), page.siblings(),
                            quality.pages().get(page.ordinal())), now);
        }
        var definition = store.find(key).orElseThrow().definition();
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("label", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", name), Set.of(), Privilege.ALTER,
                    AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        store.reservePublication(key, intent, now);
        var hold = store.sourceHolds(key).get(0).hold();
        store.confirmSourceHold(key, intent, hold, ignored -> {}, now);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(scope), hold.readIdentity());
        return new QualityInput(key, logical, intent, new SnapshotPublication(manifest, hold.readIdentity(), now),
                definition.retentionUntil(), now);
    }

    private static QualityObservation proveQualityMediaPage(JdbcTrainingDatasetLifecycleStore store,
            QualityInput input, int ordinal) {
        var authority = store.beginPagedMediaAuthority(input.key(), input.intent(), "d".repeat(64), input.now());
        var page = store.nextPagedMediaProof(input.key(), input.intent(), input.now()).orElseThrow();
        assertThat(page.ordinal()).isEqualTo(ordinal);
        var proof = new DatasetExternalMediaManifest(input.logical().definitionSha256(), input.horizon(),
                page.declaration().members().stream().map(member -> member.prove(
                        member.object(), member.objectSha256(), input.horizon())).toList());
        store.recordPagedMediaProof(input.key(), input.intent(), ordinal, proof, input.now());
        authority = store.recordPagedMediaAuthority(input.key(), input.intent(), authority, ordinal, input.now());
        var quality = store.nextPagedQualityProof(input.key(), input.intent(), authority, input.now()).orElseThrow();
        assertThat(quality.declaration().ordinal()).isEqualTo(ordinal);
        return new QualityObservation(quality, authority);
    }

    private static Map<String, String> qualityFixtureSlices(DatasetExternalMediaManifest root) {
        var result = new java.util.HashMap<String, String>();
        for (var member : root.members()) {
            boolean other = "stage/other.bin".equals(member.object().objectKey());
            byte[] bytes = fixtureBytes(other, Math.toIntExact(member.object().sizeBytes()));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(member.objectSha256());
            var selected = java.util.Arrays.copyOfRange(bytes, Math.toIntExact(member.offset()),
                    Math.toIntExact(member.offset() + member.length()));
            result.put(member.memberId(), Sha256Digests.sha256Hex(selected));
        }
        return Map.copyOf(result);
    }

    @Test
    void inlineDerivedOutputRequiresAllOriginalPagedInputAuthorityAndApproval() throws Exception {
        verifyPagedDerivedInput(SharedPostgresContainer.migratedDataSource("derived_paged_input"));
    }

    static void verifyPagedDerivedInput(DataSource db) throws Exception {
        verifyPagedDerivedInput(db, false);
    }

    @Test
    void derivedSnapshotReadBindingUpgradesOriginalLeaseWithoutInventingQualification() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("derived_read_upgrade");
        org.flywaydb.core.Flyway.configure().dataSource(db).locations("classpath:db/migration").target("428")
                .load().migrate();
        verifyDerivedReadBindingUpgrade(db);
    }

    static void verifyDerivedReadBindingUpgrade(DataSource db) throws Exception {
        verifyPagedDerivedInput(db, true);
    }

    private static void verifyPagedDerivedInput(DataSource db, boolean upgrade) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var sourceKey = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "derived-source"), 1);
        var pages = pages(17, false);
        var logical = enroll(store, sourceKey, pages.header());
        var now = logical.createdAt();
        for (var page : pages.pages()) {
            store.appendMediaDeclarationPage(sourceKey, logical.definitionSha256(), "owner", page, now);
        }
        var source = store.find(sourceKey).orElseThrow().definition();
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("label", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", "derived-source"), Set.of(), Privilege.ALTER,
                    AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        store.reservePublication(sourceKey, intent, now);
        var hold = store.sourceHolds(sourceKey).get(0).hold();
        store.confirmSourceHold(sourceKey, intent, hold, ignored -> {}, now);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(source, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(scope), hold.readIdentity());
        var publication = new SnapshotPublication(manifest, hold.readIdentity(), now);
        var originalWitness = store.beginPagedMediaAuthority(sourceKey, intent, "c".repeat(64), now);
        for (var page : pages.pages()) {
            var proof = new DatasetExternalMediaManifest(logical.definitionSha256(), source.retentionUntil(),
                    page.declaration().members().stream().map(member -> member.prove(member.object(),
                            member.objectSha256(), source.retentionUntil())).toList());
            store.recordPagedMediaProof(sourceKey, intent, page.ordinal(), proof, now);
            originalWitness = store.recordPagedMediaAuthority(sourceKey, intent, originalWitness, page.ordinal(), now);
        }
        store.markPagedSnapshotPublished(sourceKey, publication, intent, originalWitness, now);
        var last = store.externalMediaPage(sourceKey, 2).orElseThrow();
        var selected = last.members().get(0);
        String mediaRoot = last.rootSha256();
        var reviewTarget = new DatasetExternalMediaAnnotation.Target(manifest, mediaRoot, selected.memberId(),
                selected.offset(), selected.length(), "b".repeat(64));
        UUID stream = UUID.randomUUID();
        var submit = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), stream, null,
                DatasetExternalMediaAnnotation.Action.SUBMIT, reviewTarget, "e".repeat(64));
        store.appendExternalMediaAnnotation(sourceKey, submit, "annotator", now);
        var approve = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), stream, submit.eventId(),
                DatasetExternalMediaAnnotation.Action.APPROVE, reviewTarget, submit.annotationSha256());
        store.appendExternalMediaAnnotation(sourceKey, approve, "reviewer", now);
        var output = new DatasetExternalMediaManifest.DeclaredMember("labels", UUID.randomUUID(), now,
                "media", UUID.randomUUID(), 1, "labels.bin",
                new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/labels.bin", "new-v1", 4),
                "a".repeat(64), 0, 4);
        var declaration = new DatasetExternalMediaManifest.Declaration(List.of(output));
        var recipe = CanonicalJsonMapper.createObjectNode().put("programVersion", "derived-paged-v1")
                .put("programSha256", "1".repeat(64)).put("parametersSha256", "2".repeat(64))
                .putNull("modelSha256").put("outputSchemaSha256", source.outputSchemaSha256()).putNull("supersedes");
        recipe.putObject("original").put("catalog", "lake").put("schema", "ml").put("dataset", "derived-source")
                .put("version", 1).put("manifestSha256", manifest).put("mediaRootSha256", mediaRoot);
        recipe.putObject("outputMembers").put(output.memberId(), output.objectSha256());
        recipe.putArray("annotationApprovals").addObject().put("annotationId", stream.toString())
                .put("eventId", approve.eventId().toString()).put("annotationSha256", approve.annotationSha256());
        var target = JdbcDatasetReadBatchLookupTest.enroll(store, "tenant-a", "derived-target", 1,
                Optional.of(declaration), Optional.empty(), Optional.of(recipe));
        var targetKey = target.cohort().definition().key();
        var targetIntent = target.cohort().intent();
        var horizon = target.cohort().definition().retentionUntil();
        var proof = new DatasetExternalMediaManifest(target.logical().definitionSha256(), horizon,
                List.of(output.prove(output.object(), output.objectSha256(), horizon)));
        assertThatThrownBy(() -> store.beginInlineMediaPublication(targetKey, target.publication(), targetIntent)
                .publish(proof, Optional.empty(), Optional.empty(), now))
                .hasMessageContaining("current paged source authorities");
        var initial = store.beginDerivedMediaAuthority(targetKey, targetIntent, "a".repeat(64), now);
        assertThat(initial.inputPages()).isEqualTo(3);
        assertThat(initial.predecessorPages()).isZero();
        assertThatThrownBy(() -> store.recordDerivedMediaAuthority(targetKey, targetIntent, initial,
                new DatasetDerivedMediaAuthority.Cursor(DatasetDerivedMediaAuthority.Role.INPUT, 2), now))
                .hasMessageContaining("current paged source authorities");
        var checked = store.recordDerivedMediaAuthority(targetKey, targetIntent, initial, initial.next(), now);
        assertThat(checked.inputChecked()).isOne();
        assertThat(store.recordDerivedMediaAuthority(targetKey, targetIntent, initial, initial.next(), now))
                .isEqualTo(checked);
        assertThatThrownBy(() -> store.beginInlineMediaPublication(targetKey, target.publication(), targetIntent)
                .publish(proof, Optional.empty(), Optional.of(checked), now))
                .hasMessageContaining("current paged source authorities");
        assertThat(store.externalMedia(targetKey)).isEmpty();
        try (var c = db.getConnection(); var statement = c.createStatement()) {
            assertThatThrownBy(() -> statement.executeUpdate("""
                    UPDATE training_dataset_lifecycle SET derived_media_input_checked_pages=3
                    WHERE dataset_name='derived-target'
                    """)).hasMessageContaining("next original input page");
            statement.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('derived_scope_changed')");
        }
        assertThatThrownBy(() -> store.recordDerivedMediaAuthority(
                targetKey, targetIntent, checked, checked.next(), now))
                .hasMessageContaining("current paged source authorities");
        var restart = JdbcDatasetReadBatchLookupTest.store(db);
        var again = restart.beginDerivedMediaAuthority(targetKey, targetIntent, "a".repeat(64), now);
        assertThat(again.generation()).isEqualTo(checked.generation() + 1);
        assertThat(again.inputChecked()).isZero();
        var subject = new org.pangrova.security.api.identity.UserIdentity(
                "owner", Set.of("review"), Map.of("tenant", "tenant-a"), now);
        String subjectSha256 = DatasetDerivedMediaAuthority.subjectSha256(subject);
        var changedSubject = restart.beginDerivedMediaAuthority(targetKey, targetIntent, subjectSha256, now);
        assertThat(changedSubject.generation()).isEqualTo(again.generation() + 1);
        var current = changedSubject;
        for (int i = 0; i < 3; i++) {
            current = JdbcDatasetReadBatchLookupTest.store(db).recordDerivedMediaAuthority(
                    targetKey, targetIntent, current, current.next(), now);
        }
        var ready = current;
        assertThat(ready.complete()).isTrue();
        assertThatThrownBy(() -> store.beginInlineMediaPublication(targetKey, target.publication(), targetIntent)
                .publish(proof, Optional.empty(), Optional.empty(), now))
                .hasMessageContaining("current paged source authorities");
        assertThat(store.beginInlineMediaPublication(targetKey, target.publication(), targetIntent)
                .publish(proof, Optional.empty(), Optional.of(ready), now).state())
                .isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(store.externalMedia(targetKey)).contains(proof);
        assertThat(store.externalMediaApprovalChainAvailable(targetKey, target.publication().manifestSha256(), now))
                .isTrue();
        store.requirePublishedDerivedMediaAuthority(targetKey, subjectSha256, now);
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
        if (upgrade) {
            verifyReadBindingUpgrade(db, store, anchors, targetKey, target.publication().manifestSha256(),
                    targetIntent, sourceKey, publication.manifestSha256(), intent, ready, now);
        }
        var bound = prepareBoundDerivedRead(store, anchors, targetKey, target.publication().manifestSha256(),
                targetIntent, subject, ready, "bound-derived-first", now);
        assertThat(store.requireCurrentSnapshotRead(bound.request(), now).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(bound.request(), bound.request().expiresAt()))
                .hasMessageContaining("live published owner");
        assertThatThrownBy(() -> store.requirePublishedDerivedMediaAuthority(targetKey, "a".repeat(64), now))
                .hasMessageContaining("current paged source authorities");
        try (var c = db.getConnection(); var statement = c.createStatement()) {
            statement.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('changed_after_derived_publish')");
        }
        assertThatThrownBy(() -> store.requirePublishedDerivedMediaAuthority(targetKey, subjectSha256, now))
                .hasMessageContaining("current paged source authorities");
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(bound.request(), now))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(store.requestCloseIfAuthorizationRevoked(bound.request(), now).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(store.reconcileSnapshotRead(bound.request(), now)).isFalse();
        assertThat(anchors.releaseLocallyDrainedQuery(bound.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(bound.request(), now)).isTrue();
        var reauthorized = store.beginDerivedMediaAuthority(targetKey, targetIntent, subjectSha256, now);
        assertThat(reauthorized.inputChecked()).isZero();
        for (int i = 0; i < 3; i++) {
            reauthorized = store.recordDerivedMediaAuthority(targetKey, targetIntent, reauthorized,
                    reauthorized.next(), now);
        }
        var refreshed = reauthorized;
        store.requirePublishedDerivedMediaAuthority(targetKey, subjectSha256, now);
        assertThat(store.externalMedia(targetKey)).contains(proof);
        try (var c = db.getConnection(); var statement = c.createStatement(); var receipt = statement.executeQuery("""
                SELECT derived_authorization_revision,derived_authorization_subject_sha256,
                       derived_authorization_generation FROM training_dataset_external_media_roots
                WHERE dataset_name='derived-target'
                """)) {
            assertThat(receipt.next()).isTrue();
            assertThat(receipt.getLong(1)).isEqualTo(ready.revision());
            assertThat(receipt.getString(2)).isEqualTo(ready.subjectSha256());
            assertThat(receipt.getLong(3)).isEqualTo(ready.generation());
        }
        var newBound = prepareBoundDerivedRead(store, anchors, targetKey, target.publication().manifestSha256(),
                targetIntent, subject, refreshed, "bound-derived-second", now);
        var withdraw = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), stream, approve.eventId(),
                DatasetExternalMediaAnnotation.Action.WITHDRAW, reviewTarget, approve.annotationSha256());
        store.appendExternalMediaAnnotation(sourceKey, withdraw, "reviewer", now);
        assertThat(store.requestCloseIfAuthorizationRevoked(newBound.request(), now).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(newBound.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(newBound.request(), now)).isTrue();
        assertThat(store.externalMediaApprovalChainAvailable(targetKey, target.publication().manifestSha256(), now))
                .isFalse();
        assertThatThrownBy(() -> store.beginInlineMediaPublication(targetKey, target.publication(), targetIntent)
                .publish(proof, Optional.empty(), Optional.of(refreshed), now))
                .hasMessageContaining("cannot satisfy its retained media lineage");
    }

    private record BoundRead(org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest request,
            org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {}

    private static BoundRead prepareBoundDerivedRead(JdbcTrainingDatasetLifecycleStore store,
            org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore anchors,
            Key key, String manifest, Intent intent, org.pangrova.security.api.identity.UserIdentity subject,
            DatasetDerivedMediaAuthority authority, String readId, Instant now) {
        var anchor = anchors.tryAcquire(readId, "coordinator", "instance", java.time.Duration.ofMinutes(5)).orElseThrow();
        var raw = org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest.snapshot(
                key, manifest, subject.principal(), readId, store.find(key).orElseThrow().definition().columns(),
                anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), now.plusSeconds(30));
        assertThatThrownBy(() -> store.prepareRead(raw, intent, now))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        var request = raw.withDerivedReadBinding(authority);
        assertThatThrownBy(() -> store.prepareRead(request, intent, now))
                .hasMessageContaining("exact authenticated ancestry qualification");
        var otherClaims = new org.pangrova.security.api.identity.UserIdentity(
                subject.principal(), Set.of("other"), subject.attributes(), now);
        assertThatThrownBy(() -> store.prepareDerivedSnapshotRead(request, intent, otherClaims, authority, now))
                .hasMessageContaining("current paged source authorities");
        assertThat(store.findReadByExecution(readId)).isEmpty();
        assertThat(store.prepareDerivedSnapshotRead(request, intent, subject, authority, now).request())
                .isEqualTo(request);
        assertThat(store.findReadByExecution(readId).orElseThrow().request()).isEqualTo(request);
        assertThat(store.activateRead(request, now)).isTrue();
        return new BoundRead(request, anchor);
    }

    private static void verifyReadBindingUpgrade(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore anchors,
            Key derived, String derivedManifest, Intent derivedIntent, Key ordinary, String ordinaryManifest,
            Intent ordinaryIntent, DatasetDerivedMediaAuthority authority, Instant now) throws SQLException {
        var oldDerived = insertLegacyRead(db, store, anchors, derived, derivedManifest, derivedIntent, "legacy-derived", now);
        var oldOrdinary = insertLegacyRead(db, store, anchors, ordinary, ordinaryManifest, ordinaryIntent,
                "legacy-ordinary", now);
        var binding = org.flywaydb.core.Flyway.configure().dataSource(db)
                .locations("classpath:db/migration").target("429").load();
        var migration = binding.migrate();
        assertThat(migration.migrationsExecuted).isOne();
        assertThat(migration.migrations.get(0).version).isEqualTo("429");
        binding.validate();
        assertThat(binding.migrate().migrationsExecuted).isZero();
        var upgraded = org.flywaydb.core.Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
        upgraded.migrate();
        upgraded.validate();
        assertThat(upgraded.migrate().migrationsExecuted).isZero();
        assertThat(store.findReadByExecution(oldDerived.request().readId()).orElseThrow().request())
                .isEqualTo(oldDerived.request());
        assertThat(store.findReadByExecution(oldOrdinary.request().readId()).orElseThrow().request())
                .isEqualTo(oldOrdinary.request());
        assertThat(store.requireCurrentSnapshotRead(oldOrdinary.request(), now).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(oldDerived.request(), now))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                UPDATE training_dataset_read_leases SET derived_subject_sha256=?,derived_authorization_revision=?,
                    derived_authorization_generation=? WHERE read_id=?
                """)) {
            q.setString(1, authority.subjectSha256());
            q.setLong(2, authority.revision());
            q.setLong(3, authority.generation());
            q.setString(4, oldDerived.request().readId());
            assertThatThrownBy(q::executeUpdate).hasMessageContaining("authority is immutable");
        }
        assertThat(store.requestCloseIfAuthorizationRevoked(oldDerived.request(), now).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(oldDerived.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(oldDerived.request(), now)).isTrue();
        assertThat(anchors.releaseLocallyDrainedQuery(oldOrdinary.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(oldOrdinary.request(), now)).isTrue();
    }

    private static BoundRead insertLegacyRead(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore anchors, Key key,
            String manifest, Intent intent, String readId, Instant now) throws SQLException {
        var anchor = anchors.tryAcquire(readId, "coordinator", "instance", java.time.Duration.ofMinutes(5)).orElseThrow();
        var request = org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest.snapshot(
                key, manifest, intent.principal(), readId, store.find(key).orElseThrow().definition().columns(),
                anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), now.plusSeconds(30));
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                INSERT INTO training_dataset_read_leases(tenant_id,read_id,catalog_name,schema_name,dataset_name,version,
                    read_strategy,manifest_sha256,principal,projection_json,state,owner_id,owner_incarnation,owner_fence,
                    expires_at,created_at,updated_at)
                VALUES (?,?,?,?,?,?,'SNAPSHOT',?,?,CAST(? AS jsonb),'ACTIVE',?,?,?,?,?,?)
                """)) {
            q.setString(1, key.id().tenantId());
            q.setString(2, readId);
            q.setString(3, key.id().catalogName());
            q.setString(4, key.id().schemaName());
            q.setString(5, key.id().datasetName());
            q.setLong(6, key.version());
            q.setString(7, manifest);
            q.setString(8, intent.principal());
            q.setString(9, CanonicalJsonMapper.writeValueAsStringUnchecked(request.columns()));
            q.setString(10, anchor.ownerId());
            q.setString(11, anchor.ownerIncarnation());
            q.setLong(12, anchor.fencingToken());
            q.setTimestamp(13, java.sql.Timestamp.from(request.expiresAt()));
            q.setTimestamp(14, java.sql.Timestamp.from(now));
            q.setTimestamp(15, java.sql.Timestamp.from(now));
            assertThat(q.executeUpdate()).isOne();
        }
        return new BoundRead(request, anchor);
    }

    @Test
    void pagedDerivedOutputAndExactPagedPredecessorSealOriginalQualityAndApprovalTogether() throws Exception {
        verifyPagedDerivedOutput(SharedPostgresContainer.migratedDataSource("derived_paged_output"));
    }

    static void verifyPagedDerivedOutput(DataSource db) throws Exception {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var baseKey = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "paged-base"), 1);
        var basePages = pages(17, false);
        var base = preparePagedDerivedFixture(store, baseKey, basePages, null, false);
        var baseWitness = provePagedDerivedFixture(store, base, basePages, false);
        store.markPagedSnapshotPublished(baseKey, base.publication(), base.intent(), baseWitness, base.now());
        var original = store.externalMediaPage(baseKey, 2).orElseThrow();
        String baseRoot = original.rootSha256();
        var selected = original.members().get(0);
        var annotationTarget = new DatasetExternalMediaAnnotation.Target(base.publication().manifestSha256(), baseRoot,
                selected.memberId(), selected.offset(), selected.length(), "b".repeat(64));
        UUID stream = UUID.randomUUID();
        var submit = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), stream, null,
                DatasetExternalMediaAnnotation.Action.SUBMIT, annotationTarget, "e".repeat(64));
        store.appendExternalMediaAnnotation(baseKey, submit, "annotator", base.now());
        var approve = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), stream, submit.eventId(),
                DatasetExternalMediaAnnotation.Action.APPROVE, annotationTarget, submit.annotationSha256());
        store.appendExternalMediaAnnotation(baseKey, approve, "reviewer", base.now());
        var firstKey = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "paged-derived"), 1);
        var outputPages = pages(17, false, false, false, false, true);
        var recipe = pagedDerivedRecipe(store, base, baseRoot, outputPages.header());
        recipe.putArray("annotationApprovals").addObject().put("annotationId", stream.toString())
                .put("eventId", approve.eventId().toString()).put("annotationSha256", approve.annotationSha256());
        var invalidKey = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "paged-derived-sliced"), 1);
        var invalidOutput = pages(9, false);
        var invalidRecipe = pagedDerivedRecipe(store, base, baseRoot, invalidOutput.header());
        var invalid = enroll(store, invalidKey, invalidOutput.header(), null, invalidRecipe);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(invalidKey, invalid.definitionSha256(), "owner",
                invalidOutput.pages().get(0), invalid.createdAt())).hasMessageContaining("complete nonempty");
        var first = preparePagedDerivedFixture(store, firstKey, outputPages, recipe, true);
        var outputWitness = provePagedDerivedFixture(store, first, outputPages, true);
        var sourceWitness = store.beginDerivedMediaAuthority(firstKey, first.intent(), "d".repeat(64), first.now());
        assertThat(sourceWitness.inputPages()).isEqualTo(3);
        assertThat(store.mediaDeclarationProgress(firstKey, "owner", first.now()).derivedAuthority().inputPages())
                .isEqualTo(3);
        var initial = sourceWitness;
        assertThatThrownBy(() -> store.markPagedDerivedSnapshotPublished(firstKey, first.publication(), first.intent(),
                outputWitness, initial, first.now())).hasMessageContaining("current paged source authorities");
        assertThat(store.externalMediaPage(firstKey, 0)).isEmpty();
        sourceWitness = completeDerivedWitness(store, first, sourceWitness);
        store.markPagedDerivedSnapshotPublished(firstKey, first.publication(), first.intent(), outputWitness,
                sourceWitness, first.now());
        var firstRoot = store.externalMediaPage(firstKey, 2).orElseThrow().rootSha256();
        assertThat(store.externalMediaQuality(firstKey)).isPresent();
        try (var connection = db.getConnection()) {
            JdbcDatasetMediaApprovalChain.requireSupportedDelivery(connection, baseKey);
            assertThatThrownBy(() -> JdbcDatasetMediaApprovalChain.requireSupportedDelivery(connection, firstKey))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class)
                    .hasMessageContaining("current original Stage ancestry qualification");
        }
        var secondKey = new Key(firstKey.id(), 2);
        var secondRecipe = pagedDerivedRecipe(store, first, firstRoot, outputPages.header());
        secondRecipe.set("supersedes", secondRecipe.required("original").deepCopy());
        var second = preparePagedDerivedFixture(store, secondKey, outputPages, secondRecipe, false);
        var secondOutputWitness = provePagedDerivedFixture(store, second, outputPages, false);
        var secondSourceWitness = store.beginDerivedMediaAuthority(secondKey, second.intent(), "d".repeat(64), second.now());
        assertThat(secondSourceWitness.inputPages()).isEqualTo(3);
        assertThat(secondSourceWitness.predecessorPages()).isEqualTo(3);
        var beforeInput = secondSourceWitness;
        assertThatThrownBy(() -> store.recordDerivedMediaAuthority(secondKey, second.intent(), beforeInput,
                new DatasetDerivedMediaAuthority.Cursor(DatasetDerivedMediaAuthority.Role.PREDECESSOR, 0), second.now()))
                .hasMessageContaining("current paged source authorities");
        secondSourceWitness = completeDerivedWitness(store, second, secondSourceWitness);
        assertThat(secondSourceWitness.predecessorChecked()).isEqualTo(3);
        store.markPagedDerivedSnapshotPublished(secondKey, second.publication(), second.intent(), secondOutputWitness,
                secondSourceWitness, second.now());
        try (var connection = db.getConnection()) {
            assertThat(JdbcDatasetExternalMediaRoots.derivation(connection, secondKey).orElseThrow().predecessor())
                    .isEqualTo(1L);
        }
        assertThat(store.externalMediaApprovalChainAvailable(secondKey, second.publication().manifestSha256(),
                second.now())).isTrue();
        verifyPrivateRecursiveDataChain(db, store, first, second, secondSourceWitness);
        var withdraw = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), stream, approve.eventId(),
                DatasetExternalMediaAnnotation.Action.WITHDRAW, annotationTarget, approve.annotationSha256());
        store.appendExternalMediaAnnotation(baseKey, withdraw, "reviewer", base.now());
        assertThat(store.externalMediaApprovalChainAvailable(firstKey, first.publication().manifestSha256(), first.now()))
                .isFalse();
        assertThat(store.externalMediaApprovalChainAvailable(secondKey, second.publication().manifestSha256(), second.now()))
                .isFalse();
    }

    private static void verifyPrivateRecursiveDataChain(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            QualityInput first, QualityInput second, DatasetDerivedMediaAuthority secondSourceWitness) throws SQLException {
        var expectedSecond = DatasetDerivedMediaAuthority.DerivedMediaReadIdentity.of(secondSourceWitness);
        requirePrivateRecursiveWitness(db, second.key(), expectedSecond, second.now());
        // The target generation alone cannot lend an earlier derived input its Stage authority.
        var differentAncestor = store.beginDerivedMediaAuthority(first.key(), first.intent(), "f".repeat(64), first.now());
        assertThat(differentAncestor.complete()).isFalse();
        assertThatThrownBy(() -> requirePrivateRecursiveWitness(db, second.key(), expectedSecond, second.now()))
                .hasMessageContaining("current paged source authorities");
        var restored = completeDerivedWitness(store, first, store.beginDerivedMediaAuthority(
                first.key(), first.intent(), "d".repeat(64), first.now()));
        assertThat(restored.complete()).isTrue();
        requirePrivateRecursiveWitness(db, second.key(), expectedSecond, second.now());
        // Private qualification is never a substitute for public recursive delivery.
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var live = JdbcTrainingDatasetLifecycleStore.requireShared(connection, second.key());
            JdbcDatasetMediaApprovalChain.lockRows(connection, second.key());
            assertThatThrownBy(() -> JdbcDatasetDerivedMediaAuthority.requireReadBinding(
                    connection, second.key(), live, expectedSecond, second.now()))
                    .hasMessageContaining("current paged source authorities");
            connection.rollback();
        }
    }

    private static void requirePrivateRecursiveWitness(DataSource db, Key target,
            DatasetDerivedMediaAuthority.DerivedMediaReadIdentity expected, Instant now) throws SQLException {
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            JdbcDatasetPagedMediaAuthorization.lock(connection);
            var version = JdbcTrainingDatasetLifecycleStore.requireShared(connection, target);
            JdbcDatasetMediaApprovalChain.lockRows(connection, target);
            assertThat(JdbcDatasetDerivedMediaAuthority.requireCurrentDataChain(connection, target, version,
                    expected, now)).isNotNull();
            connection.rollback();
        }
    }

    /** Exercises the existing internal metadata witness only; public derived delivery stays denied. */
    static void verifyOriginalMultiSourceWitness(DataSource db, Key sourceKey, TrainingDatasetVersion logical,
            SnapshotPublication publication, Instant now, boolean recursive, boolean supersedes) throws SQLException {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var source = store.find(sourceKey).orElseThrow();
        var original = new QualityInput(sourceKey, logical, source.intent().orElseThrow(), publication,
                source.definition().retentionUntil(), now);
        var inputPage = store.externalMediaPage(sourceKey, 0).orElseThrow();
        String root = inputPage.rootSha256();
        var member = inputPage.members().get(0);
        var approvalTarget = new DatasetExternalMediaAnnotation.Target(publication.manifestSha256(), root,
                member.memberId(), member.offset(), member.length(), "b".repeat(64));
        UUID annotation = UUID.randomUUID();
        var submitted = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), annotation, null,
                DatasetExternalMediaAnnotation.Action.SUBMIT, approvalTarget, "e".repeat(64));
        var approved = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), annotation, submitted.eventId(),
                DatasetExternalMediaAnnotation.Action.APPROVE, approvalTarget, submitted.annotationSha256());
        store.appendExternalMediaAnnotation(sourceKey, submitted, "annotator", now);
        store.appendExternalMediaAnnotation(sourceKey, approved, "reviewer", now);
        var targetKey = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "multi_ancestor_target"), 1);
        var output = pages(9, false, false, false, false, true);
        var recipe = pagedDerivedRecipe(store, original, root, output.header());
        recipe.put("outputSchemaSha256",
                JdbcTrainingDatasetLifecycleStoreTest.definition(targetKey).outputSchemaSha256());
        recipe.putArray("annotationApprovals").addObject().put("annotationId", annotation.toString())
                .put("eventId", approved.eventId().toString()).put("annotationSha256", approved.annotationSha256());
        var subject = new org.pangrova.security.api.identity.UserIdentity(
                "owner", Set.of("training-review"), Map.of("tenant", "tenant-a"), now);
        String subjectSha256 = DatasetDerivedMediaAuthority.subjectSha256(subject);
        var target = preparePagedDerivedFixture(store, targetKey, output, recipe, false);
        var initial = store.beginDerivedMediaAuthority(targetKey, target.intent(), subjectSha256, now);
        assertThat(initial.inputPages()).isEqualTo(2);
        assertThat(initial.predecessorPages()).isZero();
        assertThatThrownBy(() -> store.recordDerivedMediaAuthority(targetKey, target.intent(), initial,
                new DatasetDerivedMediaAuthority.Cursor(DatasetDerivedMediaAuthority.Role.INPUT, 1), now))
                .hasMessageContaining("current paged source authorities");
        var first = store.recordDerivedMediaAuthority(targetKey, target.intent(), initial, initial.next(), now);
        assertThat(first.inputChecked()).isOne();
        assertThat(store.recordDerivedMediaAuthority(targetKey, target.intent(), initial, initial.next(), now))
                .isEqualTo(first);
        try (var c = db.getConnection(); var statement = c.createStatement()) {
            statement.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('multi_ancestor_scope_changed')");
        }
        assertThatThrownBy(() -> store.recordDerivedMediaAuthority(
                targetKey, target.intent(), first, first.next(), now))
                .hasMessageContaining("current paged source authorities");
        var reopened = JdbcDatasetReadBatchLookupTest.store(db);
        var fresh = reopened.beginDerivedMediaAuthority(targetKey, target.intent(), subjectSha256, now);
        assertThat(fresh.generation()).isEqualTo(first.generation() + 1);
        assertThat(fresh.inputChecked()).isZero();
        var complete = completeDerivedWitness(reopened, target, fresh);
        assertThat(complete.complete()).isTrue();
        assertThat(reopened.externalMediaPage(targetKey, 0)).isEmpty();
        assertThat(reopened.find(targetKey).orElseThrow().state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        // The existing internal output owner has its own independent root and
        // output hold; the complete input vector cannot replace its proof.
        var outputProof = provePagedDerivedFixture(reopened, target, output, false);
        assertThatThrownBy(() -> reopened.markPagedDerivedSnapshotPublished(
                targetKey, target.publication(), target.intent(), outputProof, null, now))
                .hasMessageContaining("multi-source association cohort");
        assertThatThrownBy(() -> reopened.markPagedDerivedSnapshotPublished(
                targetKey, target.publication(), target.intent(), outputProof, initial, now))
                .hasMessageContaining("current paged source authorities");
        assertThat(reopened.externalMediaPage(targetKey, 0)).isEmpty();
        var published = reopened.markPagedDerivedSnapshotPublished(targetKey, target.publication(), target.intent(),
                outputProof, complete, now);
        assertThat(published.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        var finalStore = JdbcDatasetReadBatchLookupTest.store(db);
        assertThat(finalStore.sourceHolds(targetKey)).hasSize(1);
        assertThat(finalStore.sourceHolds(sourceKey)).hasSize(logical.sourceSnapshots().size());
        String outputRoot = finalStore.externalMediaPage(targetKey, 0).orElseThrow().rootSha256();
        assertThat(outputRoot).isNotEqualTo(root);
        for (var originalPage : output.pages()) {
            assertThat(finalStore.externalMediaDeclarationPage(targetKey, originalPage.ordinal())).contains(originalPage);
            var actual = finalStore.externalMediaPage(targetKey, originalPage.ordinal()).orElseThrow();
            assertThat(actual.rootSha256()).isEqualTo(outputRoot);
            assertThat(actual.definitionSha256()).isEqualTo(target.logical().definitionSha256());
            originalPage.declaration().require(new DatasetExternalMediaManifest(
                    target.logical().definitionSha256(), actual.retainThrough(), actual.members()));
        }
        assertThat(finalStore.externalMediaApprovalChainAvailable(
                targetKey, target.publication().manifestSha256(), now)).isTrue();
        finalStore.requirePublishedDerivedMediaAuthority(targetKey, complete.subjectSha256(), now);
        if (supersedes) {
            verifyOrdinarySupersedesRead(db, finalStore, original, root, target, output, outputRoot,
                    subject, approved, now);
        } else if (recursive) {
            verifyOrdinaryRecursiveRead(db, finalStore, target, output, outputRoot, subject, sourceKey, approved, now);
        } else {
            verifyReadAncestryQualification(db, finalStore, target, complete, subject, sourceKey, approved, now);
        }
        try (var c = db.getConnection()) {
            assertThatThrownBy(() -> JdbcDatasetMediaApprovalChain.requireSupportedDelivery(c, targetKey))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class)
                    .hasMessageContaining("current original Stage ancestry qualification");
        }
    }

    private static void verifyOrdinarySupersedesRead(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            QualityInput original, String originalRoot, QualityInput predecessor, CommittedPages output,
            String priorRoot, org.pangrova.security.api.identity.UserIdentity subject,
            DatasetExternalMediaAnnotation.Command approved, Instant now) throws SQLException {
        var targetKey = new Key(predecessor.key().id(), 2);
        var recipe = pagedDerivedRecipe(store, original, originalRoot, output.header());
        recipe.put("outputSchemaSha256",
                JdbcTrainingDatasetLifecycleStoreTest.definition(targetKey).outputSchemaSha256());
        recipe.set("supersedes", pagedDerivedRecipe(store, predecessor, priorRoot, output.header()).required("original"));
        recipe.putArray("annotationApprovals").addObject().put("annotationId", approved.annotationId().toString())
                .put("eventId", approved.eventId().toString()).put("annotationSha256", approved.annotationSha256());
        var actor = DatasetDerivedMediaAuthority.subjectSha256(subject);
        var target = preparePagedDerivedFixture(store, targetKey, output, recipe, false);
        var authority = store.beginDerivedMediaAuthority(targetKey, target.intent(), actor, now);
        assertThat(authority.inputPages()).isEqualTo(2);
        assertThat(authority.predecessorPages()).isEqualTo(2);
        var initial = authority;
        assertThatThrownBy(() -> store.recordDerivedMediaAuthority(targetKey, target.intent(), initial,
                new DatasetDerivedMediaAuthority.Cursor(DatasetDerivedMediaAuthority.Role.PREDECESSOR, 0), now))
                .hasMessageContaining("current paged source authorities");
        while (authority.inputChecked() < authority.inputPages()) {
            authority = store.recordDerivedMediaAuthority(targetKey, target.intent(), authority, authority.next(), now);
        }
        var incomplete = authority;
        var outputProof = provePagedDerivedFixture(store, target, output, false);
        assertThatThrownBy(() -> store.markPagedDerivedSnapshotPublished(targetKey, target.publication(),
                target.intent(), outputProof, incomplete, now)).hasMessageContaining("current paged source authorities");
        assertThat(store.externalMediaPage(targetKey, 0)).isEmpty();
        var complete = completeDerivedWitness(store, target, authority);
        assertThat(complete.predecessorChecked()).isEqualTo(2);
        assertThat(store.markPagedDerivedSnapshotPublished(targetKey, target.publication(), target.intent(),
                outputProof, complete, now).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
        var bound = prepareBoundDerivedRead(store, anchors, targetKey, target.publication().manifestSha256(),
                target.intent(), subject, complete, "supersedes-reader", now);
        assertThat(store.requireCurrentSnapshotRead(bound.request(), now).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        var thirdKey = new Key(predecessor.key().id(), 3);
        var third = publishAuditRevision(store, original, originalRoot, target, thirdKey, output, actor, approved, now);
        var thirdBound = prepareBoundDerivedRead(store, anchors, thirdKey, third.output().publication().manifestSha256(),
                third.output().intent(), subject, third.proof(), "supersedes-third-reader", now);
        assertThat(store.requireCurrentSnapshotRead(thirdBound.request(), now).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        var wrongKey = new Key(predecessor.key().id(), 4);
        var wrong = recipe.deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode) wrong.required("supersedes"))
                .put("mediaRootSha256", "0".repeat(64));
        var negative = preparePagedDerivedFixture(store, wrongKey, output, wrong, false);
        assertThatThrownBy(() -> store.beginDerivedMediaAuthority(wrongKey, negative.intent(), actor, now))
                .hasMessageContaining("current paged source authorities");
        assertThat(store.externalMediaPage(wrongKey, 0)).isEmpty();


        // Audit predecessor is not data ancestry: its own independent proof owner may differ without
        // invalidating this already-current, independently checked audit predecessor's retained output root.
        completeDerivedWitness(store, predecessor, store.beginDerivedMediaAuthority(
                predecessor.key(), predecessor.intent(), "f".repeat(64), now));
        assertThat(store.requireCurrentSnapshotRead(bound.request(), now).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        var withdrawn = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), approved.annotationId(),
                approved.eventId(), DatasetExternalMediaAnnotation.Action.WITHDRAW,
                approved.target(), approved.annotationSha256());
        store.appendExternalMediaAnnotation(original.key(), withdrawn, "reviewer", now);
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(bound.request(), now))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(store.requestCloseIfAuthorizationRevoked(bound.request(), now).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(bound.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(bound.request(), now)).isTrue();
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(thirdBound.request(), now))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(store.requestCloseIfAuthorizationRevoked(thirdBound.request(), now).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(thirdBound.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(thirdBound.request(), now)).isTrue();
    }

    private record AuditRevision(QualityInput output, DatasetDerivedMediaAuthority proof) {}

    private static AuditRevision publishAuditRevision(JdbcTrainingDatasetLifecycleStore store, QualityInput original,
            String originalRoot, QualityInput predecessor, Key key, CommittedPages output, String actor,
            DatasetExternalMediaAnnotation.Command approved, Instant now) {
        var recipe = pagedDerivedRecipe(store, original, originalRoot, output.header());
        recipe.put("outputSchemaSha256", JdbcTrainingDatasetLifecycleStoreTest.definition(key).outputSchemaSha256());
        if (predecessor != null) {
            String priorRoot = store.externalMediaPage(predecessor.key(), 0).orElseThrow().rootSha256();
            recipe.set("supersedes",
                    pagedDerivedRecipe(store, predecessor, priorRoot, output.header()).required("original"));
        }
        recipe.putArray("annotationApprovals").addObject().put("annotationId", approved.annotationId().toString())
                .put("eventId", approved.eventId().toString()).put("annotationSha256", approved.annotationSha256());
        var target = preparePagedDerivedFixture(store, key, output, recipe, false);
        var proof = completeDerivedWitness(store, target, store.beginDerivedMediaAuthority(key, target.intent(), actor, now));
        assertThat(proof.inputChecked()).isEqualTo(2);
        assertThat(proof.predecessorChecked()).isEqualTo(predecessor == null ? 0 : 2);
        assertThat(proof.managedInputPage()).isEqualTo(-1);
        var outputProof = provePagedDerivedFixture(store, target, output, false);
        assertThat(store.markPagedDerivedSnapshotPublished(key, target.publication(), target.intent(),
                outputProof, proof, now).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        return new AuditRevision(target, proof);
    }

    @Test
    void directOrdinarySingletonSupportsIndependentAuditVersions() throws SQLException {
        verifySingletonAuditChain(SharedPostgresContainer.migratedDataSource("singleton_audit_chain"));
    }

    static void verifySingletonAuditChain(DataSource db) throws SQLException {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var raw = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "audit_singleton_raw"), 1);
        var originalPages = pages(9, false);
        var original = preparePagedDerivedFixture(store, raw, originalPages, null, false);
        var rawProof = provePagedDerivedFixture(store, original, originalPages, false);
        assertThat(store.markPagedSnapshotPublished(raw, original.publication(), original.intent(), rawProof,
                original.now()).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        var rawPage = store.externalMediaPage(raw, 0).orElseThrow();
        String root = rawPage.rootSha256();
        var member = rawPage.members().get(0);
        var review = new DatasetExternalMediaAnnotation.Target(original.publication().manifestSha256(), root,
                member.memberId(), member.offset(), member.length(), "b".repeat(64));
        var annotation = UUID.randomUUID();
        var submitted = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), annotation, null,
                DatasetExternalMediaAnnotation.Action.SUBMIT, review, "e".repeat(64));
        var approved = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), annotation, submitted.eventId(),
                DatasetExternalMediaAnnotation.Action.APPROVE, review, submitted.annotationSha256());
        store.appendExternalMediaAnnotation(raw, submitted, "annotator", original.now());
        store.appendExternalMediaAnnotation(raw, approved, "reviewer", original.now());
        var subject = new org.pangrova.security.api.identity.UserIdentity(
                "owner", Set.of("audit-review"), Map.of("tenant", "tenant-a"), original.now());
        String actor = DatasetDerivedMediaAuthority.subjectSha256(subject);
        var id = new TrainingDatasetId("tenant-a", "lake", "ml", "audit_singleton_target");
        var output = pages(9, false, false, false, false, true);
        QualityInput previous = null;
        AuditRevision revision = null;
        for (int version = 1; version <= 3; version++) {
            revision = publishAuditRevision(store, original, root, previous, new Key(id, version),
                    output, actor, approved, original.now());
            previous = revision.output();
        }
        var third = java.util.Objects.requireNonNull(revision);
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
        var bound = prepareBoundDerivedRead(store, anchors, third.output().key(),
                third.output().publication().manifestSha256(), third.output().intent(), subject, third.proof(),
                "singleton-audit-v3-reader", original.now());
        assertThat(store.requireCurrentSnapshotRead(bound.request(), original.now()).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        store.appendExternalMediaAnnotation(raw, new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(),
                annotation, approved.eventId(), DatasetExternalMediaAnnotation.Action.WITHDRAW, review,
                approved.annotationSha256()), "reviewer", original.now());
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(bound.request(), original.now()))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(store.requestCloseIfAuthorizationRevoked(bound.request(), original.now()).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(bound.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(bound.request(), original.now())).isTrue();
    }

    private static void verifyOrdinaryRecursiveRead(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            QualityInput input, CommittedPages output, String outputRoot,
            org.pangrova.security.api.identity.UserIdentity subject, Key sourceKey,
            DatasetExternalMediaAnnotation.Command approved, Instant now) throws SQLException {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "recursive_ordinary_output"), 1);
        var recipe = pagedDerivedRecipe(store, input, outputRoot, output.header());
        var target = preparePagedDerivedFixture(store, key, output, recipe, false);
        String subjectSha = DatasetDerivedMediaAuthority.subjectSha256(subject);
        var witness = completeDerivedWitness(store, target,
                store.beginDerivedMediaAuthority(key, target.intent(), subjectSha, now));
        var outputProof = provePagedDerivedFixture(store, target, output, false);
        // The descendant's current direct input proof is not a substitute for the original ancestor's own proof.
        var foreign = completeDerivedWitness(store, input, store.beginDerivedMediaAuthority(
                input.key(), input.intent(), "f".repeat(64), now));
        assertThat(foreign.complete()).isTrue();
        assertThatThrownBy(() -> store.markPagedDerivedSnapshotPublished(key, target.publication(), target.intent(),
                outputProof, witness, now)).hasMessageContaining("current paged source authorities");
        assertThat(store.externalMediaPage(key, 0)).isEmpty();
        completeDerivedWitness(store, input, store.beginDerivedMediaAuthority(input.key(), input.intent(), subjectSha, now));
        assertThat(store.markPagedDerivedSnapshotPublished(key, target.publication(), target.intent(),
                outputProof, witness, now).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
        var bound = prepareBoundDerivedRead(store, anchors, key, target.publication().manifestSha256(),
                target.intent(), subject, witness, "recursive-derived-reader", now);
        assertThat(store.requireCurrentSnapshotRead(bound.request(), now).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        completeDerivedWitness(store, input, store.beginDerivedMediaAuthority(
                input.key(), input.intent(), "f".repeat(64), now));
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(bound.request(), now))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(store.requestCloseIfAuthorizationRevoked(bound.request(), now).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(bound.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(bound.request(), now)).isTrue();
        completeDerivedWitness(store, input, store.beginDerivedMediaAuthority(input.key(), input.intent(), subjectSha, now));
        var restored = prepareBoundDerivedRead(store, anchors, key, target.publication().manifestSha256(),
                target.intent(), subject, witness, "recursive-derived-reader-restored", now);
        var withdrawn = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), approved.annotationId(),
                approved.eventId(), DatasetExternalMediaAnnotation.Action.WITHDRAW,
                approved.target(), approved.annotationSha256());
        store.appendExternalMediaAnnotation(sourceKey, withdrawn, "reviewer", now);
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(restored.request(), now))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(store.requestCloseIfAuthorizationRevoked(restored.request(), now).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(restored.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(restored.request(), now)).isTrue();
    }

    private static void verifyReadAncestryQualification(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            QualityInput target, DatasetDerivedMediaAuthority proof,
            org.pangrova.security.api.identity.UserIdentity subject, Key sourceKey,
            DatasetExternalMediaAnnotation.Command approved, Instant now) throws SQLException {
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
        var anchor = anchors.tryAcquire("derived-reader", "coordinator", "instance",
                java.time.Duration.ofMinutes(5)).orElseThrow();
        var version = store.find(target.key()).orElseThrow();
        var request = org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest.snapshot(
                target.key(), target.publication().manifestSha256(), subject.principal(), anchor.executionId(),
                version.definition().columns(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                now.plusSeconds(30));
        store.requireDerivedSnapshotAncestryQualification(request, target.intent(), subject, proof, now);
        assertThat(store.findReadByExecution(request.readId())).isEmpty();
        assertThatThrownBy(() -> store.prepareRead(request, target.intent(), now))
                .hasMessageContaining("current original Stage ancestry qualification");
        var otherClaims = new org.pangrova.security.api.identity.UserIdentity(
                subject.principal(), Set.of("different"), subject.attributes(), now);
        assertThatThrownBy(() -> store.requireDerivedSnapshotAncestryQualification(
                request, target.intent(), otherClaims, proof, now))
                .hasMessageContaining("current paged source authorities");
        var renewed = new org.pangrova.security.api.identity.UserIdentity(
                subject.principal(), subject.groups(), subject.attributes(), now.plusSeconds(1));
        store.requireDerivedSnapshotAncestryQualification(request, target.intent(), renewed, proof, now.plusSeconds(1));
        assertThatThrownBy(() -> store.requireDerivedSnapshotAncestryQualification(
                request, target.intent(), subject, proof, request.expiresAt()))
                .hasMessageContaining("live owner");
        var staleOwner = org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest.snapshot(
                target.key(), request.manifestSha256(), request.principal(), request.readId(), request.columns(),
                request.ownerId(), request.ownerIncarnation(), request.ownerFence() + 1, request.expiresAt());
        assertThatThrownBy(() -> store.requireDerivedSnapshotAncestryQualification(
                staleOwner, target.intent(), subject, proof, now))
                .isInstanceOf(org.pangrova.query.api.exception.ExecutionOwnerLostException.class);
        store.requireCurrentPublishedDerivedMediaAuthority(target.key(), subject, proof, now);
        var bound = request.withDerivedReadBinding(proof);
        assertThat(store.prepareDerivedSnapshotRead(bound, target.intent(), subject, proof, now).request())
                .isEqualTo(bound);
        assertThat(store.activateRead(bound, now)).isTrue();
        assertThat(store.requireCurrentSnapshotRead(bound, now).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        try (var c = db.getConnection(); var statement = c.createStatement()) {
            statement.executeUpdate("INSERT INTO pangrova_roles(role_name) VALUES('derived_read_scope_changed')");
        }
        assertThatThrownBy(() -> store.requireCurrentPublishedDerivedMediaAuthority(target.key(), subject, proof, now))
                .hasMessageContaining("current paged source authorities");
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(bound, now))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(store.requestCloseIfAuthorizationRevoked(bound, now).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(store.reconcileSnapshotRead(bound, now)).isFalse();
        assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        assertThat(store.reconcileSnapshotRead(bound, now)).isTrue();

        var fresh = completeDerivedWitness(store, target, store.beginDerivedMediaAuthority(
                target.key(), target.intent(), DatasetDerivedMediaAuthority.subjectSha256(subject), now));
        assertThat(fresh.generation()).isGreaterThan(proof.generation());
        var freshBound = prepareBoundDerivedRead(store, anchors, target.key(), request.manifestSha256(),
                target.intent(), subject, fresh, "derived-reader-fresh", now);
        store.requireCurrentPublishedDerivedMediaAuthority(target.key(), subject, fresh, now);
        var withdrawn = new DatasetExternalMediaAnnotation.Command(UUID.randomUUID(), approved.annotationId(),
                approved.eventId(), DatasetExternalMediaAnnotation.Action.WITHDRAW,
                approved.target(), approved.annotationSha256());
        store.appendExternalMediaAnnotation(sourceKey, withdrawn, "reviewer", now);
        assertThatThrownBy(() -> store.requireCurrentPublishedDerivedMediaAuthority(
                target.key(), subject, fresh, now)).hasMessageContaining("current paged source authorities");
        assertThat(store.requestCloseIfAuthorizationRevoked(freshBound.request(), now).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(freshBound.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(freshBound.request(), now)).isTrue();
    }

    private static DatasetDerivedMediaAuthority completeDerivedWitness(JdbcTrainingDatasetLifecycleStore store,
            QualityInput input, DatasetDerivedMediaAuthority witness) {
        while (!witness.complete()) {
            witness = store.recordDerivedMediaAuthority(input.key(), input.intent(), witness, witness.next(), input.now());
        }
        return witness;
    }

    private static com.fasterxml.jackson.databind.node.ObjectNode pagedDerivedRecipe(JdbcTrainingDatasetLifecycleStore store,
            QualityInput input, String root, DatasetMediaPageDeclaration.Header output) {
        var schema = store.find(input.key()).orElseThrow().definition().outputSchemaSha256();
        var recipe = CanonicalJsonMapper.createObjectNode().put("programVersion", "paged-label-redaction")
                .put("programSha256", "1".repeat(64)).put("parametersSha256", "2".repeat(64))
                .putNull("modelSha256").put("outputSchemaSha256", schema).putNull("supersedes");
        var id = input.key().id();
        recipe.putObject("original").put("catalog", id.catalogName()).put("schema", id.schemaName())
                .put("dataset", id.datasetName()).put("version", input.key().version())
                .put("manifestSha256", input.publication().manifestSha256()).put("mediaRootSha256", root);
        recipe.set("outputDeclaration", CanonicalJsonMapper.readValueUnchecked(
                CanonicalJsonMapper.writeValueAsStringUnchecked(output), com.fasterxml.jackson.databind.JsonNode.class));
        return recipe;
    }

    @Test
    void ordinaryManagedPagedOutputRequiresActualOriginalManagedEvidence() throws Exception {
        verifyManagedPagedOutputMissingCustody(SharedPostgresContainer.migratedDataSource("managed_paged_output"));
    }

    static void verifyManagedPagedOutputMissingCustody(DataSource db) throws SQLException {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        var raw = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "managed_raw"), 1);
        var basePages = pages(9, false);
        var input = preparePagedDerivedFixture(store, raw, basePages, null, false, true);
        var base = provePagedDerivedFixture(store, input, basePages, false);
        assertThat(store.markPagedSnapshotPublished(raw, input.publication(), input.intent(), base, input.now()).state())
                .isEqualTo(TrainingDatasetState.PUBLISHED);
        String root = store.externalMediaPage(raw, 0).orElseThrow().rootSha256();
        var output = pages(9, false, false, false, false, true);
        var targetKey = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "managed_target"), 1);
        var target = preparePagedDerivedFixture(store, targetKey, output,
                pagedDerivedRecipe(store, input, root, output.header()), false);
        var witness = completeDerivedWitness(store, target, store.beginDerivedMediaAuthority(
                targetKey, target.intent(), "d".repeat(64), target.now()));
        assertThat(witness.complete()).isTrue();
        assertThat(witness.managedInputPage()).isEqualTo(-1);
        var outputProof = provePagedDerivedFixture(store, target, output, false);
        // Without any managed declarations this is an ordinary Stage-derived output, not a managed grant.
        assertThat(store.markPagedDerivedSnapshotPublished(targetKey, target.publication(),
                target.intent(), outputProof, witness, target.now()).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(store.externalMediaPage(targetKey, 0)).isPresent();

        // A plausible managed publication ID with the same retained URI/bytes has no original Stage winner.
        var ordinary = basePages.pages().get(0).declaration().members().get(0);
        var claimed = new DatasetExternalMediaManifest.Declaration(List.of(ordinary),
                Map.of(ordinary.memberId(), UUID.randomUUID()));
        var page = new DatasetMediaPageDeclaration.Page(0, claimed, List.of());
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 1,
                DatasetMediaPageDeclaration.leafSha256(0, 1, page.canonicalWire()));
        var incorrect = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "managed_missing_winner"), 1);
        var missing = preparePagedDerivedFixture(store, incorrect, new CommittedPages(header, List.of(page)),
                null, false, true);
        assertThatThrownBy(() -> store.requirePagedMediaPublicationCustody(
                incorrect, missing.intent(), 0, missing.now()))
                .hasMessageContaining("not retained by the original accepted FILE snapshot");
        var impossibleProof = new DatasetExternalMediaManifest(missing.logical().definitionSha256(),
                missing.horizon(), List.of(ordinary.prove(ordinary.object(), ordinary.objectSha256(), missing.horizon())));
        assertThatThrownBy(() -> store.recordPagedMediaProof(incorrect, missing.intent(), 0, impossibleProof, missing.now()))
                .hasMessageContaining("not retained by the original accepted FILE snapshot");
        assertThat(store.externalMediaPage(incorrect, 0)).isEmpty();
    }

    @Test
    void allOriginalSingletonFormatsBindOrdinaryPagedDerivedReadsWithoutManagedProof() throws SQLException {
        verifyOrdinarySingletonFormats(SharedPostgresContainer.migratedDataSource("ordinary_singleton_formats"));
    }

    static void verifyOrdinarySingletonFormats(DataSource db) throws SQLException {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        for (String format : List.of("ICEBERG", "PAIMON", "LANCE")) {
            verifyOrdinarySingletonFormat(db, store, format, false);
        }
    }

    @Test
    void recursiveOrdinarySingletonFormatsKeepEachIndependentCurrentAuthority() throws SQLException {
        verifyRecursiveSingletonFormats(SharedPostgresContainer.migratedDataSource("recursive_singleton_formats"));
    }

    static void verifyRecursiveSingletonFormats(DataSource db) throws SQLException {
        var store = JdbcDatasetReadBatchLookupTest.store(db);
        for (String format : List.of("ICEBERG", "PAIMON", "LANCE")) {
            verifyOrdinarySingletonFormat(db, store, format, true);
        }
    }

    private static void verifyOrdinarySingletonFormat(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            String format, boolean recursive) throws SQLException {
        String suffix = format.toLowerCase(java.util.Locale.ROOT);
        var raw = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "ordinary_raw_" + suffix), 1);
        var basePages = pages(9, false);
        var input = preparePagedDerivedFixture(store, raw, basePages, null, false, format);
        var base = provePagedDerivedFixture(store, input, basePages, false);
        assertThat(store.markPagedSnapshotPublished(raw, input.publication(), input.intent(), base, input.now()).state())
                .isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(store.sourceHolds(raw)).singleElement().satisfies(owner -> {
            assertThat(owner.hold().source().format()).isEqualTo(format);
            assertThat(owner.state()).isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetPinState.PINNED);
        });
        String root = store.externalMediaPage(raw, 0).orElseThrow().rootSha256();
        var output = pages(9, false, false, false, false, true);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "ordinary_target_" + suffix), 1);
        var target = preparePagedDerivedFixture(store, key, output, pagedDerivedRecipe(store, input, root, output.header()),
                false);
        var actor = new org.pangrova.security.api.identity.UserIdentity(
                "owner", Set.of("local-review"), Map.of("tenant", "tenant-a"), input.now());
        var witness = store.beginDerivedMediaAuthority(key, target.intent(),
                DatasetDerivedMediaAuthority.subjectSha256(actor), target.now());
        var outputProof = provePagedDerivedFixture(store, target, output, false);
        assertThatThrownBy(() -> store.markPagedDerivedSnapshotPublished(key, target.publication(),
                target.intent(), outputProof, witness, target.now()))
                .hasMessageContaining("current paged source authorities");
        var complete = completeDerivedWitness(store, target, witness);
        assertThat(complete.inputChecked()).isEqualTo(2);
        assertThat(complete.managedInputPage()).isEqualTo(-1);
        assertThat(store.markPagedDerivedSnapshotPublished(key, target.publication(), target.intent(), outputProof,
                complete, target.now()).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
        if (recursive) {
            verifyNestedSingletonRead(db, store, target, output, actor, suffix);
            return;
        }
        var bound = prepareBoundDerivedRead(store, anchors, key, target.publication().manifestSha256(),
                target.intent(), actor, complete, "ordinary-singleton-" + suffix, target.now());
        assertThat(store.requireCurrentSnapshotRead(bound.request(), target.now()).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        try (var c = db.getConnection(); var statement = c.prepareStatement(
                "INSERT INTO pangrova_roles(role_name) VALUES(?)")) {
            statement.setString(1, "singleton_authority_changed_" + suffix);
            statement.executeUpdate();
        }
        assertThat(store.requestCloseIfAuthorizationRevoked(bound.request(), target.now()).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(bound.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(bound.request(), target.now())).isTrue();
    }

    private static void verifyNestedSingletonRead(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            QualityInput ancestor, CommittedPages output, org.pangrova.security.api.identity.UserIdentity actor,
            String suffix) throws SQLException {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "ordinary_recursive_" + suffix), 1);
        String root = store.externalMediaPage(ancestor.key(), 0).orElseThrow().rootSha256();
        var target = preparePagedDerivedFixture(store, key, output,
                pagedDerivedRecipe(store, ancestor, root, output.header()), false);
        String subject = DatasetDerivedMediaAuthority.subjectSha256(actor);
        var proof = completeDerivedWitness(store, target,
                store.beginDerivedMediaAuthority(key, target.intent(), subject, target.now()));
        var outputProof = provePagedDerivedFixture(store, target, output, false);
        // Complete target proof cannot stand in for the authenticated ancestor at this same source lineage.
        completeDerivedWitness(store, ancestor, store.beginDerivedMediaAuthority(
                ancestor.key(), ancestor.intent(), "f".repeat(64), target.now()));
        assertThatThrownBy(() -> store.markPagedDerivedSnapshotPublished(key, target.publication(),
                target.intent(), outputProof, proof, target.now()))
                .hasMessageContaining("current paged source authorities");
        assertThat(store.externalMediaPage(key, 0)).isEmpty();
        completeDerivedWitness(store, ancestor, store.beginDerivedMediaAuthority(
                ancestor.key(), ancestor.intent(), subject, target.now()));
        assertThat(store.markPagedDerivedSnapshotPublished(key, target.publication(), target.intent(),
                outputProof, proof, target.now()).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
        var bound = prepareBoundDerivedRead(store, anchors, key, target.publication().manifestSha256(),
                target.intent(), actor, proof, "recursive-singleton-" + suffix, target.now());
        assertThat(store.requireCurrentSnapshotRead(bound.request(), target.now()).state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
        completeDerivedWitness(store, ancestor, store.beginDerivedMediaAuthority(
                ancestor.key(), ancestor.intent(), "f".repeat(64), target.now()));
        assertThatThrownBy(() -> store.requireCurrentSnapshotRead(bound.request(), target.now()))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(store.requestCloseIfAuthorizationRevoked(bound.request(), target.now()).orElseThrow().state())
                .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.CLOSING);
        assertThat(anchors.releaseLocallyDrainedQuery(bound.anchor())).isTrue();
        assertThat(store.reconcileSnapshotRead(bound.request(), target.now())).isTrue();
    }

    private static QualityInput preparePagedDerivedFixture(JdbcTrainingDatasetLifecycleStore store, Key key,
            CommittedPages media, com.fasterxml.jackson.databind.JsonNode recipe, boolean qualityRequired) {
        return preparePagedDerivedFixture(store, key, media, recipe, qualityRequired, false);
    }

    private static QualityInput preparePagedDerivedFixture(JdbcTrainingDatasetLifecycleStore store, Key key,
            CommittedPages media, com.fasterxml.jackson.databind.JsonNode recipe, boolean qualityRequired,
            boolean lance) {
        return preparePagedDerivedFixture(store, key, media, recipe, qualityRequired, lance ? "LANCE" : "ICEBERG");
    }

    private static QualityInput preparePagedDerivedFixture(JdbcTrainingDatasetLifecycleStore store, Key key,
            CommittedPages media, com.fasterxml.jackson.databind.JsonNode recipe, boolean qualityRequired,
            String format) {
        var quality = qualityRequired ? qualityPages(media) : null;
        var logical = enroll(store, key, media.header(), quality == null ? null : quality.header(), recipe, format);
        var now = logical.createdAt();
        for (var page : media.pages()) {
            var admitted = quality == null ? page : new DatasetMediaPageDeclaration.Page(page.ordinal(),
                    page.declaration(), page.siblings(), quality.pages().get(page.ordinal()));
            store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", admitted, now);
        }
        var definition = store.find(key).orElseThrow().definition();
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("label", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", key.id().datasetName()), Set.of(), Privilege.ALTER,
                    AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        store.reservePublication(key, intent, now);
        var hold = store.sourceHolds(key).get(0).hold();
        store.confirmSourceHold(key, intent, hold, ignored -> {}, now);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(scope), hold.readIdentity());
        return new QualityInput(key, logical, intent, new SnapshotPublication(manifest, hold.readIdentity(), now),
                definition.retentionUntil(), now);
    }

    private static DatasetMediaPageDeclaration.AuthorityCheck provePagedDerivedFixture(
            JdbcTrainingDatasetLifecycleStore store, QualityInput input, CommittedPages media, boolean quality) {
        var authority = store.beginPagedMediaAuthority(input.key(), input.intent(), "d".repeat(64), input.now());
        for (int ordinal = 0; ordinal < media.header().pageCount(); ordinal++) {
            var page = store.nextPagedMediaProof(input.key(), input.intent(), input.now()).orElseThrow();
            var proof = new DatasetExternalMediaManifest(input.logical().definitionSha256(), input.horizon(),
                    page.declaration().members().stream().map(member -> member.prove(member.object(),
                            member.objectSha256(), input.horizon())).toList());
            store.recordPagedMediaProof(input.key(), input.intent(), ordinal, proof, input.now());
            authority = store.recordPagedMediaAuthority(input.key(), input.intent(), authority, ordinal, input.now());
            if (quality) {
                var verified = proof.members().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                        DatasetExternalMediaManifest.Member::memberId, DatasetExternalMediaManifest.Member::objectSha256));
                store.recordPagedQualityProof(input.key(), input.intent(), authority, ordinal, verified, input.now());
            }
        }
        if (quality) assertThat(store.advancePagedQualityScan(input.key(), input.intent(), authority, input.now())).isTrue();
        return authority;
    }

    private static TrainingDatasetVersion enroll(JdbcTrainingDatasetLifecycleStore store, Key key,
            DatasetMediaPageDeclaration.Header header) {
        return enroll(store, key, header, null);
    }

    private static TrainingDatasetVersion enroll(JdbcTrainingDatasetLifecycleStore store, Key key,
            DatasetMediaPageDeclaration.Header header, DatasetPagedMediaQualityDeclaration.Header quality) {
        return enroll(store, key, header, quality, null);
    }

    private static TrainingDatasetVersion enroll(JdbcTrainingDatasetLifecycleStore store, Key key,
            DatasetMediaPageDeclaration.Header header, DatasetPagedMediaQualityDeclaration.Header quality,
            com.fasterxml.jackson.databind.JsonNode recipe) {
        return enroll(store, key, header, quality, recipe, "ICEBERG");
    }

    private static TrainingDatasetVersion enroll(JdbcTrainingDatasetLifecycleStore store, Key key,
            DatasetMediaPageDeclaration.Header header, DatasetPagedMediaQualityDeclaration.Header quality,
            com.fasterxml.jackson.databind.JsonNode recipe, String format) {
        var source = JdbcTrainingDatasetLifecycleStoreTest.definition(key);
        var original = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) CanonicalJsonMapper.readValueUnchecked(
                original.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        document.put("read_strategy", "SNAPSHOT");
        document.set("external_media", CanonicalJsonMapper.readValueUnchecked(
                CanonicalJsonMapper.writeValueAsStringUnchecked(header), com.fasterxml.jackson.databind.JsonNode.class));
        if (quality != null) {
            document.set("external_media_quality", CanonicalJsonMapper.readValueUnchecked(
                    CanonicalJsonMapper.writeValueAsStringUnchecked(quality), com.fasterxml.jackson.databind.JsonNode.class));
        }
        if (recipe != null) document.set("external_media_derivation", recipe);
        String json = CanonicalJsonMapper.writeValueAsStringUnchecked(document);
        var logical = new TrainingDatasetVersion(original.id(), original.version(), original.ownerPrincipal(),
                original.sourceSnapshots(), original.featureVersions(), original.labelColumn(),
                original.normalizedPlan(), original.normalizedPlanSha256(), original.splitKind(), original.splitSeed(),
                original.splitSpecJson(), original.schemaJson(), original.lineageJson(), json,
                Sha256Digests.sha256Hex(json), original.createdAt());
        var originalSource = source.source();
        var retained = new TrainingDatasetLifecycleStore.Source(originalSource.id(), originalSource.snapshot(),
                format, originalSource.uuid(), originalSource.location(), originalSource.schemaFingerprint());
        var definition = new Definition(key, retained, source.columns(), source.outputSchemaBase64(),
                source.outputSchemaSha256(), source.retentionUntil(),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(key.id().datasetName()
                        + (key.version() == 1 ? "" : "-v" + key.version()))).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, source.sourceCatalogSha256());
        var hold = new DatasetSourceHold(definition.source(), definition.sourceCatalogSha256(),
                "batch-selection", definition.pinOwner());
        store.createWithSources(logical, definition, List.of(hold), false, original.createdAt());
        return logical;
    }

    private record CommittedPages(DatasetMediaPageDeclaration.Header header,
            List<DatasetMediaPageDeclaration.Page> pages) {}

    private static CommittedPages pages(int count, boolean duplicate) {
        return pages(count, duplicate, false, false);
    }

    private static byte[] fixtureBytes(boolean other) {
        return fixtureBytes(other, 100);
    }

    private static byte[] fixtureBytes(boolean other, int size) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) i;
        if (other) bytes[1] = 101;
        return bytes;
    }

    private static CommittedPages pages(int count, boolean duplicate, boolean distinctSlices, boolean copiedSlice) {
        return pages(count, duplicate, distinctSlices, copiedSlice, false);
    }

    private static CommittedPages pages(int count, boolean duplicate, boolean distinctSlices, boolean copiedSlice,
            boolean overlap) {
        return pages(count, duplicate, distinctSlices, copiedSlice, overlap, false);
    }

    private static CommittedPages pages(int count, boolean duplicate, boolean distinctSlices, boolean copiedSlice,
            boolean overlap, boolean complete) {
        var declarations = new ArrayList<DatasetExternalMediaManifest.Declaration>();
        var members = new ArrayList<DatasetExternalMediaManifest.DeclaredMember>();
        var stage = UUID.fromString("58970be2-1392-412c-86a1-3d6d3d961a24");
        var profile = UUID.fromString("9b4efa82-b028-4acc-872a-2f7a4ad35e8c");
        int size = Math.max(count, 100);
        var object = new ExactObjectRevision(StorageType.S3, "c".repeat(64), "stage/media.bin", "old", size);
        var revision = Instant.parse("2026-01-01T00:00:00Z");
        for (int i = 0; i < count; i++) {
            var member = String.format(Locale.ROOT, "sample-%06d", duplicate && i == 8 ? 7 : i);
            boolean other = copiedSlice && i == 8;
            var selected = other ? new ExactObjectRevision(StorageType.S3, "c".repeat(64),
                    "stage/other.bin", "different", size) : object;
            String digest = distinctSlices ? Sha256Digests.sha256Hex(fixtureBytes(other, size)) : "a".repeat(64);
            if (complete) {
                selected = new ExactObjectRevision(StorageType.S3, "c".repeat(64), "stage/" + member, "exact", size);
                digest = Sha256Digests.sha256Hex(member);
            }
            members.add(new DatasetExternalMediaManifest.DeclaredMember(member, stage, revision, "media", profile,
                    1, complete ? member : other ? "other.bin" : "media.bin", selected, digest,
                    complete ? 0 : overlap && i == 8 ? 7 : distinctSlices && !other ? i : 0,
                    complete ? size : overlap && i == 8 ? 2 : 1));
            if (members.size() == 8 || i == count - 1) {
                declarations.add(new DatasetExternalMediaManifest.Declaration(members));
                members.clear();
            }
        }
        int depth = Integer.SIZE - Integer.numberOfLeadingZeros(declarations.size() - 1);
        int width = 1 << depth;
        var nodes = new ArrayList<List<String>>();
        var leaves = new ArrayList<String>();
        for (int i = 0; i < width; i++) {
            if (i < declarations.size()) {
                var skeleton = new DatasetMediaPageDeclaration.Page(i, declarations.get(i), List.of());
                leaves.add(DatasetMediaPageDeclaration.leafSha256(i, skeleton.declaration().members().size(),
                        skeleton.canonicalWire()));
            } else {
                leaves.add(DatasetMediaPageDeclaration.emptySha256(0));
            }
        }
        nodes.add(leaves);
        for (int level = 0; level < depth; level++) {
            var child = nodes.get(level);
            var parent = new ArrayList<String>();
            for (int i = 0; i < child.size(); i += 2) {
                parent.add(DatasetMediaPageDeclaration.combine(child.get(i), child.get(i + 1)));
            }
            nodes.add(parent);
        }
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, count,
                nodes.get(depth).get(0));
        var result = new ArrayList<DatasetMediaPageDeclaration.Page>();
        for (int i = 0; i < declarations.size(); i++) {
            var siblings = new ArrayList<String>();
            for (int level = 0; level < depth; level++) siblings.add(nodes.get(level).get((i >> level) ^ 1));
            var page = new DatasetMediaPageDeclaration.Page(i, declarations.get(i), siblings);
            page.require(header);
            result.add(page);
        }
        return new CommittedPages(header, result);
    }
}
