package org.pangrova.persistence.ai.postgresql.feature;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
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
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("416").load().migrate();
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
                    history.logical().definitionSha256(), history.horizon(), history.now());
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
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("416").load().migrate();
        assertThat(store.externalMediaPage(historical, 0)).contains(original);
        assertThat(store.mediaDeclarationProgress(historical, "owner", history.now()).authorityGeneration()).isZero();
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.sealPaged(c, key, committed.header(),
                    prepared.logical().definitionSha256(), prepared.horizon(), prepared.now()))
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
                    UPDATE training_dataset_lifecycle SET state='PUBLISHING' WHERE dataset_name='qualitypages'
                    """)).hasMessageContaining("complete independent verified publication");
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
        var assignments = media.pages().stream().map(page -> page.declaration().members().stream()
                .map(member -> new DatasetPagedMediaQualityDeclaration.Assignment(member.memberId(),
                        "cohort-" + member.memberId(), "TRAIN")).toList()).toList();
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
                media.header().memberCount(), nodes.get(depth).get(0)), pages);
    }

    private static TrainingDatasetVersion enroll(JdbcTrainingDatasetLifecycleStore store, Key key,
            DatasetMediaPageDeclaration.Header header) {
        return enroll(store, key, header, null);
    }

    private static TrainingDatasetVersion enroll(JdbcTrainingDatasetLifecycleStore store, Key key,
            DatasetMediaPageDeclaration.Header header, DatasetPagedMediaQualityDeclaration.Header quality) {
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
        String json = CanonicalJsonMapper.writeValueAsStringUnchecked(document);
        var logical = new TrainingDatasetVersion(original.id(), original.version(), original.ownerPrincipal(),
                original.sourceSnapshots(), original.featureVersions(), original.labelColumn(),
                original.normalizedPlan(), original.normalizedPlanSha256(), original.splitKind(), original.splitSeed(),
                original.splitSpecJson(), original.schemaJson(), original.lineageJson(), json,
                Sha256Digests.sha256Hex(json), original.createdAt());
        var definition = new Definition(key, source.source(), source.columns(), source.outputSchemaBase64(),
                source.outputSchemaSha256(), source.retentionUntil(),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(key.id().datasetName())).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, source.sourceCatalogSha256());
        var hold = new DatasetSourceHold(definition.source(), definition.sourceCatalogSha256(),
                "batch-selection", definition.pinOwner());
        store.createWithSources(logical, definition, List.of(hold), false, original.createdAt());
        return logical;
    }

    private record CommittedPages(DatasetMediaPageDeclaration.Header header,
            List<DatasetMediaPageDeclaration.Page> pages) {}

    private static CommittedPages pages(int count, boolean duplicate) {
        var declarations = new ArrayList<DatasetExternalMediaManifest.Declaration>();
        var members = new ArrayList<DatasetExternalMediaManifest.DeclaredMember>();
        var stage = UUID.fromString("58970be2-1392-412c-86a1-3d6d3d961a24");
        var profile = UUID.fromString("9b4efa82-b028-4acc-872a-2f7a4ad35e8c");
        var object = new ExactObjectRevision(StorageType.S3, "c".repeat(64), "stage/media.bin", "old", 100);
        var revision = Instant.parse("2026-01-01T00:00:00Z");
        for (int i = 0; i < count; i++) {
            var member = String.format(Locale.ROOT, "sample-%06d", duplicate && i == 8 ? 7 : i);
            members.add(new DatasetExternalMediaManifest.DeclaredMember(member, stage, revision, "media", profile,
                    1, "media.bin", object, "a".repeat(64), 0, 1));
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
