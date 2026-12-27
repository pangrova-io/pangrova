package org.pangrova.persistence.ai.postgresql.feature;

import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SetRel;
import io.substrait.proto.Type;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetPhysicalPageCodec;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetPhysicalSourceVector;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceReleaseClaim;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcDatasetSourceHoldsTest extends ContainerTestBase {
    private static final Instant NOW = Instant.parse("2026-09-19T00:00:00Z");
    private static final String SHA = "a".repeat(64);

    @Test
    void atomicallyReservesCompletePolicyAndRetiresOnlyAfterEverySourceIsProven() throws Exception {
        verify(MigratedPostgres.create());
    }

    @Test
    void physicalUnionReopensOriginalOccurrencesUsingTheExistingStagedManifest() throws Exception {
        verifyPhysicalUnion(MigratedPostgres.create());
    }

    @Test
    void sourceVectorModeKeepsOrdinaryPrivateAndPublicReadStrategiesDistinct() throws SQLException {
        verifySourceVectorModes(MigratedPostgres.create());
    }

    /** Ordinary durable enrollment preserves each explicitly selected immutable definition mode. */
    static void verifySourceVectorModes(DataSource db) {
        var first = new Source("cat.raw.a", "4", "ICEBERG", "uuid-a", "s3://bucket/a", "schema-a");
        var second = new Source("cat.raw.b", "7", "LANCE", "uuid-b", "s3://bucket/b", "schema-b");
        for (boolean publicVector : List.of(false, true)) {
            var name = publicVector ? "public_materialized_mode" : "private_materialized_mode";
            var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), publicVector ? 314 : 313);
            var original = definition(key, first);
            var durable = new Definition(key, first, original.columns(), original.outputSchemaBase64(),
                    original.outputSchemaSha256(), original.retentionUntil(), original.pinOwner(),
                    TrainingDatasetReadStrategy.MATERIALIZED, SHA, false, publicVector);
            var logical = catalog(key, first, second);
            String json = logical.definitionJson().replace("\"SNAPSHOT\"", "\"MATERIALIZED\"");
            logical = new TrainingDatasetVersion(key.id(), key.version(), logical.ownerPrincipal(),
                    logical.sourceSnapshots(), logical.featureVersions(), logical.labelColumn(), logical.normalizedPlan(),
                    logical.normalizedPlanSha256(), logical.splitKind(), logical.splitSeed(), logical.splitSpecJson(),
                    logical.schemaJson(), logical.lineageJson(), json, Sha256Digests.sha256Hex(json), NOW);
            var primary = new DatasetSourceHold(first, SHA, "manifest-a", durable.pinOwner());
            var owner = store(db);
            owner.createWithSources(logical, durable, List.of(primary, secondary(durable, second)), false, NOW);
            var reopened = store(db).find(key).orElseThrow().definition();
            assertThat(reopened).isEqualTo(durable);
            assertThat(reopened.retainedMaterializedVector(2)).isTrue();
            assertThat(reopened.privateMaterializedVector(2)).isEqualTo(!publicVector);
            assertThat(reopened.publicMaterializedVector(2)).isEqualTo(publicVector);
            assertThat(reopened.publicSnapshotVector()).isFalse();
            assertThat(owner.sourceHolds(key)).hasSize(2);
        }
    }

    @Test
    void ordinaryMultiSourceMediaPublishesOnlyAfterBothOriginalHoldsAndExactRoot() throws SQLException {
        verifyOrdinaryMultiSourceMedia(MigratedPostgres.create());
    }

    static void verifyOrdinaryMultiSourceMedia(DataSource db) {
        var first = new Source("cat.raw.a", "4", "ICEBERG", "uuid-a", "s3://bucket/a", "schema-a");
        var second = new Source("cat.raw.b", "7", "LANCE", "uuid-b", "s3://bucket/b", "schema-b");
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "multi_media"), 1);
        var definition = mediaDefinition(key, first);
        var a = new DatasetSourceHold(first, SHA, "manifest-a", definition.pinOwner());
        var b = secondary(definition, second);
        var old = catalog(key, first, second);
        var declared = java.util.stream.IntStream.range(0, 2).mapToObj(i -> {
            var object = new ExactObjectRevision(StorageType.S3, SHA, "stage/media-" + i, "v1", 10);
            return new org.pangrova.ai.control.feature.DatasetExternalMediaManifest.DeclaredMember(
                    "sample-" + i, java.util.UUID.randomUUID(), NOW, "media", java.util.UUID.randomUUID(),
                    1, "media-" + i, object, SHA, 0, 10);
        }).toList();
        var declaration = new org.pangrova.ai.control.feature.DatasetExternalMediaManifest.Declaration(declared);
        var document = (com.fasterxml.jackson.databind.node.ObjectNode) org.pangrova.common.json.CanonicalJsonMapper
                .readValueUnchecked(old.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        document.set("source_consistency", org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence.reference(
                document.path("source_snapshots"), SHA));
        document.set("external_media", org.pangrova.common.json.CanonicalJsonMapper.readValueUnchecked(
                org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(declaration),
                com.fasterxml.jackson.databind.JsonNode.class));
        var association = document.putObject("external_media_sources").put("sample-0", first.id())
                .put("sample-1", second.id());
        var owner = store(db);
        assertThatThrownBy(() -> owner.createWithSources(mediaLogical(old, document), definition,
                List.of(a, b), false, NOW)).hasMessageContaining("ordinary inline SNAPSHOT");
        assertThat(owner.find(key)).isEmpty();
        document.put("read_strategy", "SNAPSHOT");
        document.put("source_query", "SELECT id AS label FROM cat.raw.a UNION ALL SELECT id FROM cat.raw.b");
        document.putArray("lineage").add(first.id()).add(second.id());
        association.put("sample-1", "absent.raw.source");
        assertThatThrownBy(() -> owner.createWithSources(mediaLogical(old, document), definition,
                List.of(a, b), false, NOW)).hasMessageContaining("exact declared source vector");
        assertThat(owner.find(key)).isEmpty();
        association.put("sample-1", second.id());
        var logical = mediaLogical(old, document);
        var target = new TablePermission(new QualifiedTableName("lake", "ml", "multi_media"), Set.of(),
                Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty());
        var authorization = new DeferredAuthorizationScope(List.of(select("a"), select("b"), target), Optional.empty());
        var intent = new Intent("owner", authorization);
        owner.createWithSources(logical, definition, List.of(b, a), false, NOW);
        owner.reservePublication(key, intent, NOW);
        owner.confirmSourceHold(key, intent, a, ignored -> {}, NOW);
        String manifest = TrainingDatasetLifecycleStore.publishedVectorManifest(definition, logical, intent,
                DeferredAuthorizationScopeCodec.sha256(authorization), List.of(a, b));
        var publication = new SnapshotPublication(manifest, a.readIdentity(), NOW);
        var proof = new org.pangrova.ai.control.feature.DatasetExternalMediaManifest(logical.definitionSha256(),
                definition.retentionUntil(), declared.stream().map(member -> member.prove(member.object(),
                        SHA, definition.retentionUntil())).toList());
        assertThatThrownBy(() -> owner.beginInlineMediaPublication(key, publication, intent)
                .publish(proof, Optional.empty(), Optional.empty(), NOW))
                .hasMessageContaining("exact retained logical source");
        assertThat(owner.externalMedia(key)).isEmpty();
        owner.confirmSourceHold(key, intent, b, ignored -> {}, NOW);
        assertThatThrownBy(() -> owner.markSnapshotPublished(key, publication, intent, NOW))
                .hasMessageContaining("declared external-media proof root");
        var publicationResult = owner.beginInlineMediaPublication(key, publication, intent)
                .publish(proof, Optional.empty(), Optional.empty(), NOW);
        assertThat(publicationResult.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        var reopened = store(db);
        assertThat(reopened.externalMedia(key)).contains(proof);
        assertThat(reopened.sourceHolds(key)).extracting(member -> member.hold().source().id())
                .containsExactly(first.id(), second.id());
        assertThat(reopened.externalMediaPage(key, 0).orElseThrow().definitionSha256())
                .isEqualTo(logical.definitionSha256());
        var wrongTenant = new Key(new TrainingDatasetId("tenant-b", "lake", "ml", "multi_media"), 1);
        assertThat(reopened.externalMedia(wrongTenant)).isEmpty();
    }

    @Test
    void pagedMultiSourceMediaUsesOriginalMembershipBeforeProofAndPublication() throws SQLException {
        verifyPagedMultiSourceMedia(MigratedPostgres.create());
    }

    static void verifyPagedMultiSourceMedia(DataSource db) throws SQLException {
        var first = new Source("cat.raw.a", "4", "ICEBERG", "uuid-a", "s3://bucket/a", "schema-a");
        var second = new Source("cat.raw.b", "7", "LANCE", "uuid-b", "s3://bucket/b", "schema-b");
        var memberList = java.util.stream.IntStream.range(0, 9).mapToObj(i -> {
            var object = new ExactObjectRevision(StorageType.S3, SHA, "stage/media-" + i, "v1", 10);
            return new DatasetExternalMediaManifest.DeclaredMember("sample-" + i, java.util.UUID.randomUUID(),
                    NOW, "media", java.util.UUID.randomUUID(), 1, "media-" + i, object, SHA, 0, 10);
        }).toList();
        var good = pagedMedia(memberList, first.id(), second.id());
        var wrong = pagedMedia(memberList, "foreign.raw.source", second.id());
        var duplicate = new java.util.ArrayList<>(memberList);
        duplicate.set(8, memberList.get(7));
        var duplicated = pagedMedia(duplicate, first.id(), second.id());
        var store = store(db);
        var rejected = enrollPagedMedia(store, "wrong_paged_source", first, second, wrong.header());
        var wrongPage = wrong.pages().get(0);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(rejected.definition().key(),
                rejected.logical().definitionSha256(), "owner", wrongPage, NOW))
                .hasMessageContaining("exact original source vector");
        assertThatThrownBy(() -> rawPagedMembership(db, rejected.definition().key(), wrongPage))
                .hasMessageContaining("original exact source vector");
        assertThat(store.mediaDeclarationProgress(rejected.definition().key(), "owner", NOW).declaredPages()).isZero();

        var repeated = enrollPagedMedia(store, "duplicate_paged_source", first, second, duplicated.header());
        store.appendMediaDeclarationPage(repeated.definition().key(), repeated.logical().definitionSha256(), "owner",
                duplicated.pages().get(0), NOW);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(
                repeated.definition().key(), repeated.logical().definitionSha256(), "owner",
                duplicated.pages().get(1), NOW)).hasStackTraceContaining("globally ordered");

        var enrolled = enrollPagedMedia(store, "good_paged_source", first, second, good.header());
        var key = enrolled.definition().key();
        var logical = enrolled.logical();
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(
                key, logical.definitionSha256(), "owner", good.pages().get(1), NOW))
                .hasStackTraceContaining("globally ordered");
        var switched = pagedMedia(memberList, second.id(), second.id()).pages().get(0);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(
                key, logical.definitionSha256(), "owner", switched, NOW)).hasMessageContaining("immutable root");
        for (var page : good.pages()) {
            store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", page, NOW);
            store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", page, NOW);
        }
        store.reservePublication(key, enrolled.intent(), NOW);
        store.confirmSourceHold(key, enrolled.intent(), enrolled.holds().get(0), ignored -> {}, NOW);
        assertThatThrownBy(() -> store.nextPagedMediaProof(key, enrolled.intent(), NOW))
                .hasMessageContaining("retained");
        store.confirmSourceHold(key, enrolled.intent(), enrolled.holds().get(1), ignored -> {}, NOW);
        String manifest = TrainingDatasetLifecycleStore.publishedVectorManifest(enrolled.definition(), logical,
                enrolled.intent(), DeferredAuthorizationScopeCodec.sha256(enrolled.intent().authorizationScope()),
                enrolled.holds());
        var publication = new SnapshotPublication(manifest, enrolled.holds().get(0).readIdentity(), NOW);
        var witness = store.beginPagedMediaAuthority(key, enrolled.intent(), SHA, NOW);
        var incomplete = witness;
        assertThatThrownBy(() -> store.markPagedSnapshotPublished(key, publication, enrolled.intent(), incomplete, NOW))
                .hasMessageContaining("incomplete");
        for (var expected : good.pages()) {
            var restarted = store(db);
            var page = restarted.nextPagedMediaProof(key, enrolled.intent(), NOW).orElseThrow();
            assertThat(page).isEqualTo(expected);
            var proof = new DatasetExternalMediaManifest(logical.definitionSha256(),
                    enrolled.definition().retentionUntil(), page.declaration().members().stream()
                            .map(m -> m.prove(m.object(), m.objectSha256(), enrolled.definition().retentionUntil()))
                            .toList());
            restarted.recordPagedMediaProof(key, enrolled.intent(), page.ordinal(), proof, NOW);
            witness = restarted.recordPagedMediaAuthority(key, enrolled.intent(), witness, page.ordinal(), NOW);
            assertThat(restarted.externalMediaPage(key, page.ordinal())).isEmpty();
        }
        var finalWitness = witness;
        assertThat(store.markPagedSnapshotPublished(key, publication, enrolled.intent(), finalWitness, NOW).state())
                .isEqualTo(TrainingDatasetState.PUBLISHED);
        var reopened = store(db);
        for (var page : good.pages()) {
            assertThat(reopened.externalMediaDeclarationPage(key, page.ordinal())).contains(page);
            assertThat(reopened.externalMediaPage(key, page.ordinal())).isPresent();
        }
        assertThat(reopened.externalMediaDeclarationOrdinal(key, "sample-8")).contains(1);
        assertThat(reopened.sourceHolds(key)).extracting(member -> member.hold().source().id())
                .containsExactly(first.id(), second.id());
        var wrongTenant = new Key(new TrainingDatasetId("tenant-b", "lake", "ml", "good_paged_source"), 1);
        assertThat(reopened.externalMediaPage(wrongTenant, 0)).isEmpty();
    }

    @Test
    void originalMultiSourceDerivedWitnessBindsLabelOnlyHoldsAndEveryCommittedLeaf() throws SQLException {
        verifyMultiSourceDerivedWitness(MigratedPostgres.create());
    }

    @Test
    void threeSourceDerivedWitnessSealsAndReopensItsOwnOutput() throws SQLException {
        verifyThreeSourceDerivedWitness(MigratedPostgres.create());
    }

    @Test
    void ordinaryRecursivePagedOutputRetainsEveryOriginalStageOwner() throws SQLException {
        verifyRecursiveThreeSourceDerivedWitness(MigratedPostgres.create());
    }

    @Test
    void ordinaryPagedSupersedesHasSeparateCurrentAuditPredecessor() throws SQLException {
        verifySupersedesThreeSourceDerivedWitness(MigratedPostgres.create());
    }

    static void verifySupersedesThreeSourceDerivedWitness(DataSource db) throws SQLException {
        verifyMultiSourceDerivedWitness(db, true, false, true);
    }

    static void verifyRecursiveThreeSourceDerivedWitness(DataSource db) throws SQLException {
        verifyMultiSourceDerivedWitness(db, true, true);
    }

    static void verifyThreeSourceDerivedWitness(DataSource db) throws SQLException {
        verifyMultiSourceDerivedWitness(db, true);
    }

    static void verifyMultiSourceDerivedWitness(DataSource db) throws SQLException {
        verifyMultiSourceDerivedWitness(db, false);
    }

    private static void verifyMultiSourceDerivedWitness(DataSource db, boolean threeSources) throws SQLException {
        verifyMultiSourceDerivedWitness(db, threeSources, false);
    }

    private static void verifyMultiSourceDerivedWitness(DataSource db, boolean threeSources, boolean recursive)
            throws SQLException {
        verifyMultiSourceDerivedWitness(db, threeSources, recursive, false);
    }

    private static void verifyMultiSourceDerivedWitness(DataSource db, boolean threeSources, boolean recursive,
            boolean supersedes) throws SQLException {
        var first = new Source("cat.raw.a", "4", "ICEBERG", "uuid-a", "s3://bucket/a", "schema-a");
        var second = new Source("cat.raw.b", "7", "LANCE", "uuid-b", "s3://bucket/b", "schema-b");
        var members = java.util.stream.IntStream.range(0, 9).mapToObj(i -> {
            var object = new ExactObjectRevision(StorageType.S3, SHA, "stage/witness-" + i, "v1", 10);
            return new DatasetExternalMediaManifest.DeclaredMember("sample-" + i, java.util.UUID.randomUUID(),
                    NOW, "media", java.util.UUID.randomUUID(), 1, "witness-" + i, object, SHA, 0, 10);
        }).toList();
        // The third source (or second in the original fixture) contributes labels
        // but no Stage members. Its original hold and SELECT remain enrolled.
        var third = new Source("cat.raw.c", "9", "ICEBERG", "uuid-c", "s3://bucket/c", "schema-c");
        var sources = threeSources ? List.of(first, second, third) : List.of(first, second);
        var pages = pagedMedia(members, first.id(), threeSources ? second.id() : first.id());
        var store = store(db);
        var enrolled = enrollPagedMedia(store, "multi_ancestor_input", sources, pages.header());
        var key = enrolled.definition().key();
        for (var page : pages.pages()) {
            store.appendMediaDeclarationPage(key, enrolled.logical().definitionSha256(), "owner", page, NOW);
        }
        store.reservePublication(key, enrolled.intent(), NOW);
        store.confirmSourceHold(key, enrolled.intent(), enrolled.holds().get(0), ignored -> {}, NOW);
        assertThatThrownBy(() -> store.nextPagedMediaProof(key, enrolled.intent(), NOW))
                .hasMessageContaining("retained");
        store.confirmSourceHold(key, enrolled.intent(), enrolled.holds().get(1), ignored -> {}, NOW);
        if (threeSources) {
            assertThatThrownBy(() -> store.nextPagedMediaProof(key, enrolled.intent(), NOW))
                    .hasMessageContaining("retained");
            store.confirmSourceHold(key, enrolled.intent(), enrolled.holds().get(2), ignored -> {}, NOW);
        }
        String manifest = TrainingDatasetLifecycleStore.publishedVectorManifest(
                enrolled.definition(), enrolled.logical(), enrolled.intent(),
                DeferredAuthorizationScopeCodec.sha256(enrolled.intent().authorizationScope()), enrolled.holds());
        var publication = new SnapshotPublication(manifest, enrolled.holds().get(0).readIdentity(), NOW);
        var witness = store.beginPagedMediaAuthority(key, enrolled.intent(), SHA, NOW);
        for (var expected : pages.pages()) {
            var page = store.nextPagedMediaProof(key, enrolled.intent(), NOW).orElseThrow();
            assertThat(page).isEqualTo(expected);
            var proof = new DatasetExternalMediaManifest(enrolled.logical().definitionSha256(),
                    enrolled.definition().retentionUntil(), page.declaration().members().stream()
                            .map(m -> m.prove(m.object(), m.objectSha256(), enrolled.definition().retentionUntil()))
                            .toList());
            store.recordPagedMediaProof(key, enrolled.intent(), page.ordinal(), proof, NOW);
            witness = store.recordPagedMediaAuthority(key, enrolled.intent(), witness, page.ordinal(), NOW);
        }
        store.markPagedSnapshotPublished(key, publication, enrolled.intent(), witness, NOW);
        assertThat(store.sourceHolds(key)).extracting(status -> status.hold().source().id())
                .containsExactlyElementsOf(sources.stream().map(Source::id).toList());
        JdbcDatasetPagedMediaDeclarationTest.verifyOriginalMultiSourceWitness(
                db, key, enrolled.logical(), publication, NOW, recursive, supersedes);
    }

    private record PagedMedia(DatasetMediaPageDeclaration.Header header,
            List<DatasetMediaPageDeclaration.Page> pages) {}

    private record EnrolledPagedMedia(Definition definition, TrainingDatasetVersion logical,
            Intent intent, List<DatasetSourceHold> holds) {}

    private static PagedMedia pagedMedia(List<DatasetExternalMediaManifest.DeclaredMember> members,
            String first, String second) {
        var left = mappedPage(0, members.subList(0, 8), first);
        var right = mappedPage(1, members.subList(8, 9), second);
        String a = DatasetMediaPageDeclaration.leafSha256(0, 8, left.canonicalWire());
        String b = DatasetMediaPageDeclaration.leafSha256(1, 1, right.canonicalWire());
        return new PagedMedia(new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 9,
                DatasetMediaPageDeclaration.combine(a, b)),
                List.of(new DatasetMediaPageDeclaration.Page(0, left.declaration(), List.of(b)),
                        new DatasetMediaPageDeclaration.Page(1, right.declaration(), List.of(a))));
    }

    private static DatasetMediaPageDeclaration.Page mappedPage(int ordinal,
            List<DatasetExternalMediaManifest.DeclaredMember> members, String source) {
        var mapping = members.stream().collect(java.util.stream.Collectors.toMap(
                DatasetExternalMediaManifest.DeclaredMember::memberId, ignored -> source));
        return new DatasetMediaPageDeclaration.Page(ordinal,
                new DatasetExternalMediaManifest.Declaration(members, Map.of(), mapping), List.of());
    }

    private static EnrolledPagedMedia enrollPagedMedia(JdbcTrainingDatasetLifecycleStore store, String name,
            Source first, Source second, DatasetMediaPageDeclaration.Header header) {
        return enrollPagedMedia(store, name, List.of(first, second), header);
    }

    private static EnrolledPagedMedia enrollPagedMedia(JdbcTrainingDatasetLifecycleStore store, String name,
            List<Source> sources, DatasetMediaPageDeclaration.Header header) {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), 1);
        var first = sources.get(0);
        var definition = mediaDefinition(key, first);
        var holds = new java.util.ArrayList<DatasetSourceHold>();
        holds.add(new DatasetSourceHold(first, SHA, "manifest-a", definition.pinOwner()));
        sources.subList(1, sources.size()).forEach(source -> holds.add(secondary(definition, source)));
        var old = catalog(key, first, sources.get(1));
        var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
        var document = (com.fasterxml.jackson.databind.node.ObjectNode)
                org.pangrova.common.json.CanonicalJsonMapper.readValueUnchecked(
                        old.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
        document.put("read_strategy", "SNAPSHOT");
        document.put("source_query", sources.stream().map(source -> "SELECT id AS label FROM " + source.id())
                .collect(java.util.stream.Collectors.joining(" UNION ALL ")));
        var snapshots = document.putObject("source_snapshots");
        var lineage = document.putArray("lineage");
        sources.forEach(source -> {
            snapshots.put(source.id(), source.snapshot());
            lineage.add(source.id());
        });
        var sourceSnapshots = sources.stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                Source::id, Source::snapshot));
        old = new TrainingDatasetVersion(old.id(), old.version(), old.ownerPrincipal(), sourceSnapshots,
                old.featureVersions(), old.labelColumn(), old.normalizedPlan(), old.normalizedPlanSha256(),
                old.splitKind(), old.splitSeed(), old.splitSpecJson(), old.schemaJson(), lineage.toString(),
                old.definitionJson(), old.definitionSha256(), NOW);
        document.set("external_media", mapper.valueToTree(header));
        document.set("source_consistency", org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence.reference(
                document.path("source_snapshots"), SHA));
        var logical = mediaLogical(old, document);
        var target = new TablePermission(new QualifiedTableName("lake", "ml", name), Set.of(),
                Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty());
        var permissions = new java.util.ArrayList<TablePermission>();
        sources.forEach(source -> permissions.add(select(source.id().substring("cat.raw.".length()))));
        permissions.add(target);
        var scope = new DeferredAuthorizationScope(permissions, Optional.empty());
        var intent = new Intent("owner", scope);
        store.createWithSources(logical, definition, holds, false, NOW);
        return new EnrolledPagedMedia(definition, logical, intent, List.copyOf(holds));
    }

    /** Independently exercises the same original trigger, bypassing Java's application guard. */
    private static void rawPagedMembership(DataSource db, Key key, DatasetMediaPageDeclaration.Page page)
            throws SQLException {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                INSERT INTO training_dataset_external_media_pages
                  (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,declaration,declaration_sha256,
                   declaration_wire,declaration_leaf_sha256,declared_siblings)
                SELECT ?,?,?,?,?,?,payload,encode(sha256(convert_to(payload::text,'UTF8')),'hex'),?,?,?
                FROM (VALUES (CAST(? AS jsonb))) p(payload)
                """)) {
            int i = JdbcTrainingDatasetLifecycleStore.bindKey(q, key, 1);
            q.setInt(i++, page.ordinal());
            q.setString(i++, page.canonicalWire());
            q.setString(i++, DatasetMediaPageDeclaration.leafSha256(
                    page.ordinal(), page.declaration().members().size(), page.canonicalWire()));
            q.setArray(i++, c.createArrayOf("text", page.siblings().toArray(String[]::new)));
            q.setString(i, page.canonicalWire());
            q.executeUpdate();
        }
    }

    private static NamedStruct mediaSchema(String name) {
        return NamedStruct.newBuilder().addNames(name).setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addTypes(Type.newBuilder()
                        .setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)))).build();
    }

    private static Definition mediaDefinition(Key key, Source first) {
        var base = definition(key, first);
        var id = key.id();
        String ownerDigest = Sha256Digests.sha256Hex(
                org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(
                        List.of(id.tenantId(), id.catalogName(), id.schemaName(), id.datasetName(), key.version())));
        byte[] schema = mediaSchema("label").toByteArray();
        return new Definition(key, first, List.of("label"),
                java.util.Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema),
                base.retentionUntil(), SnapshotPinOwner.forTrainingDataset(ownerDigest).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, SHA, false, true);
    }

    private static TrainingDatasetVersion mediaLogical(TrainingDatasetVersion old,
            com.fasterxml.jackson.databind.JsonNode document) {
        String json = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(document);
        var set = SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL);
        for (var source : old.sourceSnapshots().keySet().stream().sorted().toList()) {
            set.addInputs(Rel.newBuilder().setRead(ReadRel.newBuilder().setNamedTable(
                    ReadRel.NamedTable.newBuilder().addAllNames(List.of(source.split("\\."))))
                    .setBaseSchema(mediaSchema("id"))));
        }
        byte[] plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(Rel.newBuilder().setSet(set)).addNames("label"))).build().toByteArray();
        return new TrainingDatasetVersion(old.id(), old.version(), old.ownerPrincipal(), old.sourceSnapshots(),
                old.featureVersions(), old.labelColumn(), plan, Sha256Digests.sha256Hex(plan),
                old.splitKind(), old.splitSeed(), old.splitSpecJson(), old.schemaJson(), old.lineageJson(),
                json, Sha256Digests.sha256Hex(json), NOW);
    }

    /** Two ordinary immutable table selections sharing one physical object retain UNION ALL multiplicity. */
    static void verifyPhysicalUnion(DataSource db) {
        String root = "s3://bucket/table";
        String scopeSha = Sha256Digests.sha256Hex("original-shared-source-route");
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("cat").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("iceberg").setConfigurationFingerprint(
                        org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[32])).build();
        String catalogSha = Sha256Digests.sha256Hex(catalog.toByteArray());
        var first = new Source("cat.raw.a", "4", "ICEBERG", "uuid-a", root, "schema-a");
        var second = new Source("cat.raw.b", "7", "ICEBERG", "uuid-b", root, "schema-b");
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "physical_union"), 312);
        var base = definition(key, first);
        var rowSchema = NamedStruct.newBuilder().addNames("label").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addTypes(Type.newBuilder()
                        .setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)))).build();
        byte[] schema = rowSchema.toByteArray();
        var definition = new Definition(key, first, List.of("label"),
                java.util.Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema),
                base.retentionUntil(), base.pinOwner(), TrainingDatasetReadStrategy.SNAPSHOT, catalogSha, false, true);
        var a = new DatasetSourceHold(first, catalogSha, "manifest-a", definition.pinOwner());
        var b = new DatasetSourceHold(second, catalogSha, "manifest-b", SnapshotPinOwner.forTrainingDataset(
                DatasetSourceHold.ownerDigest(definition.pinOwner(), second.id())).id());
        var set = SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL);
        // Compiled occurrence order is intentionally different from canonical retention owner order.
        for (var source : List.of(second, first)) {
            set.addInputs(Rel.newBuilder().setRead(ReadRel.newBuilder().setNamedTable(
                    ReadRel.NamedTable.newBuilder().addAllNames(List.of(source.id().split("\\."))))
                    .setBaseSchema(rowSchema)));
        }
        byte[] plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(Rel.newBuilder().setSet(set)).addNames("label"))).build().toByteArray();
        var old = catalog(key, first, second);
        var logical = new TrainingDatasetVersion(key.id(), key.version(), old.ownerPrincipal(),
                old.sourceSnapshots(), old.featureVersions(), old.labelColumn(), plan, Sha256Digests.sha256Hex(plan),
                old.splitKind(), old.splitSeed(), old.splitSpecJson(), old.schemaJson(), old.lineageJson(),
                old.definitionJson(), old.definitionSha256(), NOW);
        var target = new TablePermission(new QualifiedTableName("lake", "ml", "physical_union"), Set.of(),
                Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty());
        var authorization = new DeferredAuthorizationScope(List.of(select("a"), select("b"), target), Optional.empty());
        var intent = new Intent("owner", authorization);
        var owner = store(db);
        owner.createWithSources(logical, definition, List.of(b, a), false, NOW);
        owner.reservePublication(key, intent, NOW);
        for (var hold : List.of(a, b)) owner.confirmSourceHold(key, intent, hold, ignored -> {}, NOW);
        String authSha = DeferredAuthorizationScopeCodec.sha256(authorization);
        String manifest = TrainingDatasetLifecycleStore.publishedVectorManifest(
                definition, logical, intent, authSha, List.of(a, b));
        var version = owner.markSnapshotPublished(key,
                new SnapshotPublication(manifest, a.readIdentity(), NOW), intent, NOW);
        var vector = DatasetPhysicalSourceVector.from(version, logical, owner.sourceHolds(key),
                Map.of(first.id(), scopeSha, second.id(), scopeSha), authSha);
        assertThat(vector.occurrences()).extracting(value -> value.hold().source().id())
                .containsExactly(second.id(), first.id());
        var verifier = new DatasetPhysicalManifest.MemberVerifier(version, vector);
        String uri = root + "/same.parquet";
        var revision = new ExactObjectRevision(StorageType.S3, scopeSha, "table/same.parquet", "v1", 200);
        var members = new java.util.ArrayList<DatasetPhysicalManifest.Member>();
        for (var source : List.of(first, second)) {
            DataSplit descriptor = DataSplitProtoCodec.buildFileSplit(
                    new DataSplitProtoCodec.FileSplitInput("iceberg", source.id(), source.snapshot(), uri, uri,
                            0, 200, Map.of(), FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                    .setIceberg(org.pangrova.protocol.v2.IcebergSplitDetail.newBuilder()
                                            .setReadMode(org.pangrova.protocol.v2.IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                            .setSnapshotId(Long.parseLong(source.snapshot())).setDataFileSizeBytes(200))
                                    .build())).toBuilder().setCatalog(catalog).build();
            members.add(verifier.enroll(ExactSourceReadContract.attachIceberg(descriptor, revision, root)));
        }
        assertThat(members).extracting(DatasetPhysicalManifest.Member::memberId).doesNotHaveDuplicates();
        var committed = owner.physicalManifests().forSourceVector(vector);
        var header = committed.sealMembers(key, intent, vector.sha256(),
                visitor -> members.forEach(visitor), java.time.Clock.fixed(NOW, java.time.ZoneOffset.UTC));
        assertThat(header.memberCount()).isEqualTo(2);
        var reopened = store(db).physicalManifests().forSourceVector(vector);
        assertThat(reopened.find(key, intent, NOW)).contains(header);
        var page = reopened.page(key, intent, header.planSha256(), "", NOW).orElseThrow();
        assertThat(page.finalPage()).isTrue();
        var verification = new DatasetPhysicalManifest.Verification(header, version, vector);
        verification.accept(page.page());
        assertThat(verification.finish()).isOne();
        assertThat(page.page().members()).containsExactlyInAnyOrderElementsOf(members);
        var verified = page.page().members().stream().map(verifier::verify).toList();
        assertThat(verified).extracting(DatasetPhysicalManifest.MemberVerifier.VerifiedMember::occurrenceId)
                .containsExactlyInAnyOrder(0, 1);
        assertThat(verified).extracting(member -> member.locator().identity()).containsOnly(
                new org.pangrova.ai.control.feature.DatasetPhysicalLocator.WholeObject(revision).identity());
        for (var member : members) {
            assertThat(reopened.pageContaining(key, intent, header.planSha256(), member.memberId(), NOW))
                    .contains(page);
        }
    }

    static void verify(DataSource db) throws Exception {
        var first = new Source("cat.raw.a", "4", "LANCE", "uuid-a", "file:/a", "schema-a");
        var second = new Source("cat.raw.b", "7", "ICEBERG", "uuid-b", "file:/b", "schema-b");
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "multi"), 8);
        var definition = definition(key, first);
        var a = new DatasetSourceHold(first, SHA, "manifest-a", definition.pinOwner());
        var b = secondary(definition, second);
        var catalog = catalog(key, first, second);
        var store = store(db);
        store.createWithSources(catalog, definition, List.of(b, a), false, NOW);
        assertThat(store.sourceHolds(key)).extracting(row -> row.hold().source().id())
                .containsExactly(first.id(), second.id());
        var changed = new DatasetSourceHold(second, SHA, "other-manifest", b.owner());
        assertThatThrownBy(() -> store.createWithSources(catalog, definition, List.of(a, changed), true, NOW))
                .isInstanceOf(IllegalStateException.class);
        rejectScalar(db, key, "reserve");
        var target = new TablePermission(new QualifiedTableName("lake", "ml", "multi"), Set.of(), Privilege.ALTER,
                AuthorizedReadMode.NONE, PolicySnapshot.empty());
        var incomplete = new Intent("owner", new DeferredAuthorizationScope(
                List.of(select("a"), target), Optional.empty()));
        var intent = new Intent("owner", new DeferredAuthorizationScope(List.of(select("b"), select("a"), target),
                Optional.empty()));
        assertThatThrownBy(() -> store.reservePublication(key, incomplete, NOW))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.DEFINED);
        store.reservePublication(key, intent, NOW);
        assertThat(store.sourceHolds(key)).allMatch(row -> row.state() == TrainingDatasetPinState.INTENDED);
        var calls = new AtomicInteger();
        assertThat(store.confirmSourceHold(key, intent, a, ignored -> calls.incrementAndGet(), NOW).pinState())
                .isEqualTo(TrainingDatasetPinState.INTENDED);
        store.confirmSourceHold(key, intent, a, ignored -> calls.incrementAndGet(), NOW);
        assertThat(calls).hasValue(1);
        rejectScalar(db, key, "confirm");
        assertThatThrownBy(() -> store.confirmSourceHold(key, intent, changed, ignored -> calls.incrementAndGet(), NOW))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.confirmSourceHold(key, intent, b, ignored -> {
            throw new IllegalStateException("external commit acknowledgement lost");
        }, NOW)).isInstanceOf(IllegalStateException.class);
        var recovered = store(db);
        assertThat(recovered.sourceHolds(key)).extracting(row -> row.state())
                .containsExactly(TrainingDatasetPinState.PINNED, TrainingDatasetPinState.INTENDED);
        recovered.retire(key, NOW);
        assertThat(recovered.claimSourceReleases(key, NOW)).isEmpty();
        var expired = NOW.plusSeconds(61);
        var claimed = raceReleaseClaims(db, key, expired);
        assertThat(claimed).extracting(SourceReleaseClaim::hold).containsExactly(a, b);
        assertThat(claimed).extracting(SourceReleaseClaim::action)
                .containsExactly(TrainingDatasetReleaseAction.UNPIN_CONFIRMED, TrainingDatasetReleaseAction.REVOKE_UNCERTAIN);
        // No connector ACK: a restarted coordinator observes the same durable actions and identities.
        assertThat(recovered.claimSourceReleases(key, expired)).isEqualTo(claimed);
        assertThat(recovered.acknowledgeSourceRelease(claimed.get(0), expired).state()).isEqualTo(TrainingDatasetState.RETIRING);
        assertThat(recovered.claimSourceReleases(key, expired)).containsExactly(claimed.get(1));
        assertThat(recovered.acknowledgeSourceRelease(claimed.get(1), expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(recovered.claimSourceReleases(key, expired)).isEmpty();
        assertThat(recovered.acknowledgeSourceRelease(claimed.get(1), expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(recovered.sourceHolds(key)).allMatch(row -> row.state() == TrainingDatasetPinState.RELEASED);
        verifyCompleteAndUnattempted(db, key, first, second, intent);
        verifyEnrolledScalar(db);
    }

    private static void verifyEnrolledScalar(DataSource db) throws SQLException {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "single"), 17);
        var source = new Source("lake.raw.source", "42", "LANCE", "uuid", "file:/actual", "schema");
        var definition = definition(key, source);
        var hold = new DatasetSourceHold(source, SHA, "exact-v1", definition.pinOwner());
        var logical = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("id", Optional.empty()))), new TablePermission(new QualifiedTableName("lake", "ml", "single"),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        var store = store(db);
        store.createWithSources(logical, definition, List.of(hold), false, NOW);
        store.reservePublication(key, intent, NOW);
        var calls = new AtomicInteger();
        store.confirmSourceHold(key, intent, hold, ignored -> calls.incrementAndGet(), NOW);
        assertThat(calls).hasValue(1);
        try (var c = db.getConnection(); var update = c.prepareStatement(
                "UPDATE training_dataset_lifecycle SET snapshot_source_identity='wrong-manifest'"
                        + JdbcTrainingDatasetLifecycleStore.WHERE_KEY)) {
            JdbcTrainingDatasetLifecycleStore.bindKey(update, key, 1);
            assertThatThrownBy(update::executeUpdate).isInstanceOfSatisfying(SQLException.class, failure -> {
                assertThat(failure.getSQLState()).isEqualTo("P0001");
                assertThat(failure.getMessage()).contains("differs from enrolled source identity");
            });
        }
        String fingerprint = TrainingDatasetLifecycleStore.snapshotManifestSha256(
                definition, logical, intent.principal(),
                DeferredAuthorizationScopeCodec.sha256(scope),
                hold.readIdentity());
        var publication = new SnapshotPublication(fingerprint, hold.readIdentity(), NOW);
        assertThat(store.markSnapshotPublished(key, publication, intent, NOW).state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(store.sourceHolds(key)).singleElement().satisfies(member ->
                assertThat(member.state()).isEqualTo(TrainingDatasetPinState.PINNED));
    }

    @Test
    void physicalManifestSealRestartAndReclaimUseExactDatasetOwner() throws Exception {
        verifyPhysicalManifest(MigratedPostgres.create());
    }

    static void verifyPhysicalManifest(DataSource db) throws Exception {
        verifyPhysicalManifest(db, () -> {});
    }

    static void verifyPhysicalManifest(DataSource db, Runnable upgrade) throws Exception {
        verifyPhysicalManifest(db, upgrade, () -> {});
    }

    static void verifyPhysicalManifest(DataSource db, Runnable upgrade, Runnable afterSeal) throws Exception {
        verifyPhysicalManifest(db, upgrade, afterSeal, false);
    }

    @Test
    void physicalManifestPaimonReceiptUsesTheSameDurableLifecycle() throws Exception {
        verifyPaimonPhysicalManifest(MigratedPostgres.create());
    }

    static void verifyPaimonPhysicalManifest(DataSource db) throws Exception {
        verifyPhysicalManifest(db, () -> {}, () -> {}, true);
    }

    @Test
    void originalIcebergPhysicalPagesExportExactImmutableObjects() throws Exception {
        verifyImmutablePhysicalPageExport(MigratedPostgres.create(), false);
    }

    @Test
    void originalPaimonPhysicalPagesExportExactImmutableObjects() throws Exception {
        verifyImmutablePhysicalPageExport(MigratedPostgres.create(), true);
    }

    /** Original sealed-and-retired lifecycle fixture; offline migration observes its actual stored pages. */
    static void verifyImmutablePhysicalPageExport(DataSource db, boolean paimon) throws Exception {
        verifyPhysicalManifest(db, () -> {}, () -> verifySealedPageExport(db), paimon);
    }

    private static void verifySealedPageExport(DataSource db) {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT p.plan_sha256,p.ordinal,p.previous_member_id,p.last_member_id,p.member_count,
                    p.page_sha256,p.members_json,h.member_count AS root_member_count
                FROM dataset_physical_split_pages p
                JOIN dataset_physical_split_manifests h
                    USING (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)
                WHERE h.publication_state='SEALED'
                ORDER BY p.ordinal
                """); var rows = query.executeQuery()) {
            int pages = 0;
            int members = 0;
            String previous = "";
            while (rows.next()) {
                var page = new DatasetPhysicalManifest.Page(rows.getString("plan_sha256"), rows.getInt("ordinal"),
                        rows.getString("previous_member_id"),
                        DatasetPhysicalPageCodec.readMembers(rows.getString("members_json")),
                        rows.getString("page_sha256"));
                assertThat(page.ordinal()).isEqualTo(pages);
                assertThat(page.previousMemberId()).isEqualTo(previous);
                assertThat(page.lastMemberId()).isEqualTo(rows.getString("last_member_id"));
                assertThat(page.members()).hasSize(rows.getInt("member_count"));
                assertThat(rows.getInt("root_member_count")).isEqualTo(2);
                byte[] bytes = DatasetPhysicalPageCodec.writeImmutablePage(page);
                String content = Sha256Digests.sha256Hex(bytes);
                assertThat(DatasetPhysicalPageCodec.readImmutablePage(bytes, bytes.length, content,
                        page.pageSha256())).isEqualTo(page);
                assertThat(content).isNotEqualTo(page.pageSha256());
                assertThatThrownBy(() -> DatasetPhysicalPageCodec.readImmutablePage(bytes, bytes.length,
                        content, "f".repeat(64))).isInstanceOf(IllegalArgumentException.class);
                previous = page.lastMemberId();
                pages++;
                members += page.members().size();
            }
            assertThat(pages).isEqualTo(2);
            assertThat(members).isEqualTo(2);
        } catch (SQLException | java.io.IOException failure) {
            throw new AssertionError("Original sealed physical page failed exact immutable migration", failure);
        }
    }

    private static void verifyPhysicalManifest(DataSource db, Runnable upgrade, Runnable afterSeal,
            boolean paimon) throws Exception {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "physical_manifest"), 88);
        String root = "s3://bucket/table";
        String format = paimon ? "paimon" : "iceberg";
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName("lake").setCatalogIncarnationId("instance").setCatalogRevision(1)
                .setConnectorProvider(format).setConfigurationFingerprint(
                        org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[32])).build();
        String catalogSha = Sha256Digests.sha256Hex(catalog.toByteArray());
        var source = new Source("lake.raw.source", "42", format.toUpperCase(java.util.Locale.ROOT),
                "uuid", root, "schema");
        var base = definition(key, source);
        var definition = new Definition(key, source, base.columns(), base.outputSchemaBase64(),
                base.outputSchemaSha256(), base.retentionUntil(), base.pinOwner(), base.strategy(), catalogSha);
        var hold = new DatasetSourceHold(source, catalogSha, "exact-owner-selection", definition.pinOwner());
        var logical = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("id", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", "physical_manifest"),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        var store = store(db);
        store.createWithSources(logical, definition, List.of(hold), false, NOW);
        store.reservePublication(key, intent, NOW);
        store.confirmSourceHold(key, intent, hold, ignored -> {}, NOW);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(scope), hold.readIdentity());
        store.markSnapshotPublished(key, new SnapshotPublication(manifest, hold.readIdentity(), NOW), intent, NOW);
        upgrade.run(); // Preserve the original V252 owner when installing the additive V253 store.
        var members = new java.util.ArrayList<org.pangrova.ai.control.feature.DatasetPhysicalManifest.Member>();
        String scopeSha = "c".repeat(64);
        for (String name : List.of("a.parquet", "b.parquet")) {
            String uri = root + "/" + name;
            var detail = paimon ? paimonPhysicalDetail(uri) : org.pangrova.protocol.v2.FileSplitDetail.newBuilder()
                    .setFileFormat(org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET)
                    .setIceberg(org.pangrova.protocol.v2.IcebergSplitDetail.newBuilder()
                            .setReadMode(org.pangrova.protocol.v2.IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                            .setSnapshotId(42).setDataFileSizeBytes(200)).build();
            var raw = org.pangrova.protocol.source.DataSplitProtoCodec.buildFileSplit(
                    new org.pangrova.protocol.source.DataSplitProtoCodec.FileSplitInput(
                            format, source.id(), source.snapshot(), uri, uri, 0, 200, Map.of(), detail))
                    .toBuilder().setCatalog(catalog).build();
            var revision = new org.pangrova.common.file.ExactObjectRevision(
                    org.pangrova.common.enums.StorageType.S3, scopeSha, "table/" + name, "v1", 200);
            var descriptor = paimon
                    ? org.pangrova.protocol.source.ExactSourceReadContract.attachPaimon(raw, revision, root)
                    : org.pangrova.protocol.source.ExactSourceReadContract.attachIceberg(raw, revision, root);
            byte[] bytes = descriptor.toByteArray();
            var member = Sha256Digests.sha256();
            frame(member, "dataset-physical-member-v2", manifest, "S3", scopeSha,
                    revision.objectKey(), revision.versionId(), "200");
            member.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            member.update(bytes);
            members.add(new org.pangrova.ai.control.feature.DatasetPhysicalManifest.Member(
                    java.util.HexFormat.of().formatHex(member.digest()),
                    org.pangrova.generation.api.page.GenerationSplit.of(uri, bytes)));
        }
        members.sort(java.util.Comparator.comparing(org.pangrova.ai.control.feature.DatasetPhysicalManifest.Member::memberId));
        var plan = Sha256Digests.sha256();
        frame(plan, "dataset-physical-plan-v2", "physical-locator-asc-v1", manifest,
                definition.outputSchemaSha256(), logical.normalizedPlanSha256(), source.id(), source.snapshot(),
                hold.readIdentity(), catalogSha, scopeSha, "2");
        members.forEach(member -> Sha256Digests.updateUtf8Frame(plan, member.memberId()));
        String planSha = java.util.HexFormat.of().formatHex(plan.digest());
        var header = new org.pangrova.ai.control.feature.DatasetPhysicalManifest.Header(planSha, manifest, scopeSha, 2);
        var first = org.pangrova.ai.control.feature.DatasetPhysicalManifest.Page.of(
                planSha, 0, "", List.of(members.get(0)));
        var second = org.pangrova.ai.control.feature.DatasetPhysicalManifest.Page.of(
                planSha, 1, first.lastMemberId(), List.of(members.get(1)));
        assertThat(store.physicalManifests().seal(key, intent, header,
                visitor -> List.of(first, second).forEach(visitor), NOW)).isEqualTo(header);
        afterSeal.run();
        var reopened = store(db);
        assertThat(reopened.physicalManifests().find(key, intent, NOW)).contains(header);
        assertThat(reopened.physicalManifests().page(key, intent, planSha, "", NOW))
                .contains(new org.pangrova.ai.control.feature.DatasetPhysicalManifest.LocatedPage(first, false));
        assertThat(reopened.physicalManifests().page(key, intent, planSha, first.lastMemberId(), NOW))
                .contains(new org.pangrova.ai.control.feature.DatasetPhysicalManifest.LocatedPage(second, true));
        assertThat(reopened.physicalManifests().page(key, intent, planSha, second.lastMemberId(), NOW)).isEmpty();
        assertThat(reopened.physicalManifests().pageContaining(key, intent, planSha, first.lastMemberId(), NOW))
                .contains(new org.pangrova.ai.control.feature.DatasetPhysicalManifest.LocatedPage(first, false));
        assertThat(reopened.physicalManifests().pageContaining(key, intent, planSha, second.lastMemberId(), NOW))
                .contains(new org.pangrova.ai.control.feature.DatasetPhysicalManifest.LocatedPage(second, true));
        assertThat(reopened.physicalManifests().seal(key, intent, header,
                visitor -> List.of(first, second).forEach(visitor), NOW)).isEqualTo(header);
        // Use the actual durable execution anchor and transaction fence, as ordinary readers do.
        // This local test does not dispatch Native tasks; the exact owner retires its empty execution.
        String readId = "physical-manifest-reader";
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
        var anchor = anchors.tryAcquire(readId, "reader-coordinator", "reader-instance",
                java.time.Duration.ofMinutes(5)).orElseThrow();
        var reader = store(db, new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence());
        var request = TrainingDatasetLifecycleStore.ReadRequest.snapshot(key, manifest, "owner", readId,
                definition.columns(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                NOW.plusSeconds(30));
        reader.prepareRead(request, intent, NOW);
        assertThat(reader.activateRead(request, NOW)).isTrue();
        reopened.retire(key, NOW);
        assertThat(reopened.reclaimRetiredPhysicalManifests(1)).isZero();
        Instant expired = NOW.plusSeconds(61);
        assertThat(reopened.claimSourceReleases(key, expired)).isEmpty();
        reader.requestClose(key.id().tenantId(), readId, "owner", expired);
        assertThat(reopened.claimSourceReleases(key, expired)).isEmpty();
        assertThat(reopened.reclaimRetiredPhysicalManifests(1)).isZero();
        assertThat(privateInventory(db).pages()).isEqualTo(2);
        assertThat(reader.reconcileSnapshotRead(request, expired)).isFalse();
        assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        assertThat(reader.reconcileSnapshotRead(request, expired)).isTrue();
        var claim = reopened.claimSourceReleases(key, expired).get(0);
        assertThat(reopened.reclaimRetiredPhysicalManifests(1)).isZero();
        try (var c = db.getConnection(); var statement = c.createStatement();
                var result = statement.executeQuery("SELECT count(*) FROM dataset_physical_split_pages")) {
            assertThat(result.next()).isTrue();
            assertThat(result.getLong(1)).isEqualTo(2);
        }
        assertThat(reopened.acknowledgeSourceRelease(claim, expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(privateInventory(db).pages()).isEqualTo(2);
        try (var connection = db.getConnection()) {
            assertThat(JdbcDatasetPhysicalManifests.page(connection, key, planSha, "")).isEmpty();
        }
        assertThat(reopened.reclaimRetiredPhysicalManifests(1)).isOne();
        assertThat(privateInventory(db).pages()).isOne();
        assertThat(reopened.reclaimRetiredPhysicalManifests(1)).isOne();
        assertThat(privateInventory(db).pages()).isZero();
        assertThat(reopened.reclaimRetiredPhysicalManifests(1)).isZero();

    }

    private static org.pangrova.protocol.v2.FileSplitDetail paimonPhysicalDetail(String uri) {
        var parquet = org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET;
        var scan = org.pangrova.protocol.v2.PhysicalFileScanDetail.newBuilder().setPhysicalRows(2)
                .setRowEnd(2).setFileSchemaId(1)
                .setSchemaEvolution(org.pangrova.protocol.v2.SchemaEvolution.getDefaultInstance());
        var file = org.pangrova.protocol.v2.PhysicalFileReference.newBuilder().setOpaqueLocation(uri)
                .setFileSize(200).setFileFormat(parquet).setScan(scan);
        var paimon = org.pangrova.protocol.v2.PaimonSplitDetail.newBuilder().setSnapshotId(42)
                .setReadMode(org.pangrova.protocol.v2.PaimonReadMode.PAIMON_READ_MODE_APPEND)
                .setMergeEngine(org.pangrova.protocol.v2.PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                .setChangelogProducer(org.pangrova.protocol.v2.PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                .setMergePolicy(org.pangrova.protocol.v2.PaimonMergePolicy.getDefaultInstance())
                .addLsmLevels(org.pangrova.protocol.v2.LsmLevelDetail.newBuilder()
                        .setTotalRecordCount(2).addFiles(file));
        return org.pangrova.protocol.v2.FileSplitDetail.newBuilder().setFileFormat(parquet)
                .setPhysicalFileScan(scan).setPaimon(paimon).build();
    }

    @Test
    void streamedFirstSealKeepsCanonicalPagesAcrossUnsortedEnumeration() throws Exception {
        verifyStreamedPhysicalManifest(MigratedPostgres.create(), 513, 128, true);
    }

    @Test
    void resumesCommittedPagesWithoutRewritingTheFrozenInventory() throws Exception {
        verifyStreamedPhysicalManifest(MigratedPostgres.create(), 513, 128, false, true);
    }

    @Test
    void streamedFirstSealUsesRetainedBytesRatherThanOnlyMemberCount() throws Exception {
        verifyStreamedPhysicalManifest(MigratedPostgres.create(), 129, 9000);
    }

    @Test
    @org.junit.jupiter.api.Tag("performance")
    void streamedDurableRootCrossesTheInMemoryPlanBoundary() throws Exception {
        // The same actual PostgreSQL path can be run at the 500K target with an explicit scale setting.
        int members = Integer.getInteger("pangrova.dataset.scale.members", 100_001);
        if (members < 100_001 || members > 500_000) {
            throw new IllegalArgumentException("Dataset scale test members must be within the durable root range");
        }
        verifyStreamedPhysicalManifest(MigratedPostgres.create(), members, 8);
    }

    /** Independent canonical descriptor generator; no list of descriptors is retained by the producer. */
    static void verifyStreamedPhysicalManifest(DataSource db, int memberCount, int payloadBytes) throws Exception {
        verifyStreamedPhysicalManifest(db, memberCount, payloadBytes, false);
    }

    static void verifyStreamedPhysicalManifest(DataSource db, int memberCount, int payloadBytes,
            boolean racingReader) throws Exception {
        verifyStreamedPhysicalManifest(db, memberCount, payloadBytes, racingReader, false);
    }

    private static void verifyStreamedPhysicalManifest(DataSource db, int memberCount, int payloadBytes,
            boolean racingReader, boolean resume) throws Exception {
        var config = new com.zaxxer.hikari.HikariConfig();
        config.setDataSource(db);
        config.setMaximumPoolSize(1);
        config.setMinimumIdle(0);
        config.setConnectionTimeout(1000);
        try (var pool = new com.zaxxer.hikari.HikariDataSource(config)) {
            verifyStreamedPhysicalManifestWithPool(pool, memberCount, payloadBytes, racingReader, resume);
        }
    }

    private static void verifyStreamedPhysicalManifestWithPool(com.zaxxer.hikari.HikariDataSource db,
            int memberCount, int payloadBytes, boolean racingReader, boolean resume) throws Exception {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "streamed_manifest"), 89);
        String root = "s3://bucket/table";
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName("lake").setCatalogIncarnationId("instance").setCatalogRevision(1)
                .setConnectorProvider("iceberg").setConfigurationFingerprint(
                        org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[32])).build();
        String catalogSha = Sha256Digests.sha256Hex(catalog.toByteArray());
        var source = new Source("lake.raw.source", "42", "ICEBERG", "uuid", root, "schema");
        var base = definition(key, source);
        var definition = new Definition(key, source, base.columns(), base.outputSchemaBase64(),
                base.outputSchemaSha256(), NOW.plusSeconds(600), base.pinOwner(), base.strategy(), catalogSha);
        var hold = new DatasetSourceHold(source, catalogSha, "exact-owner-selection", definition.pinOwner());
        var logical = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        var authScope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("id", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", "streamed_manifest"),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", authScope);
        var store = store(db);
        store.createWithSources(logical, definition, List.of(hold), false, NOW);
        store.reservePublication(key, intent, NOW);
        store.confirmSourceHold(key, intent, hold, ignored -> {}, NOW);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(authScope), hold.readIdentity());
        store.markSnapshotPublished(key, new SnapshotPublication(manifest, hold.readIdentity(), NOW), intent, NOW);
        String storageScope = "d".repeat(64);
        var clock = java.time.Clock.fixed(NOW, java.time.ZoneOffset.UTC);
        java.util.function.IntFunction<org.pangrova.ai.control.feature.DatasetPhysicalManifest.Member> member =
                index -> streamedMember(index, payloadBytes, catalog, root, source, manifest, storageScope);

        // A failed original source visit cannot commit a partial manifest or an abandoned intake.
        assertThatThrownBy(() -> store.physicalManifests().sealMembers(key, intent, storageScope, visitor -> {
            visitor.accept(member.apply(0));
            throw new IllegalStateException("Simulated original source visit interruption");
        }, clock)).hasMessageContaining("interruption");
        assertThat(store.physicalManifests().find(key, intent, NOW)).isEmpty();

        // At least one segment must commit before the duplicate is encountered. Neither that
        // valid segment nor the failed successor may leave a readable partial physical manifest.
        assertThatThrownBy(() -> store.physicalManifests().sealMembers(key, intent, storageScope, visitor -> {
            for (int index = 0; index < 256; index++) {
                visitor.accept(member.apply(index));
            }
            visitor.accept(member.apply(0));
        }, clock)).isInstanceOf(RuntimeException.class);
        assertThat(store.physicalManifests().find(key, intent, NOW)).isEmpty();
        drainPrivateIntakes(store, NOW);
        assertEmptyPhysicalIntake(db);

        // Simulate a coordinator that stopped after committing an independent intake segment.
        var resumedAt = NOW.plusSeconds(301);
        String abandonedDigest = verifyAbandonedPhysicalIntake(
                db, store, key, definition, intent, storageScope, member, resumedAt, resume);
        var resumedClock = java.time.Clock.fixed(resumedAt, java.time.ZoneOffset.UTC);

        // Independent expectation retains only digests, not the canonical descriptor payloads.
        var expectedCosts = new java.util.TreeMap<String, Long>();
        long inputBytes = 0;
        for (int index = 0; index < memberCount; index++) {
            var generated = member.apply(index);
            long descriptorBytes = generated.split().canonicalSplitBase64().length() * 2L;
            expectedCosts.put(generated.memberId(), descriptorBytes
                    + ("table/member-" + index + ".parquet").length() + "v1".length());
            inputBytes += descriptorBytes;
        }
        var expected = List.copyOf(expectedCosts.keySet());
        var pageEnds = new java.util.ArrayList<String>();
        long currentBytes = 0;
        int currentMembers = 0;
        String last = "";
        for (var entry : expectedCosts.entrySet()) {
            if (currentMembers == 256 || entry.getValue() > 1024 * 1024 - currentBytes) {
                pageEnds.add(last);
                currentMembers = 0;
                currentBytes = 0;
            }
            currentMembers++;
            currentBytes += entry.getValue();
            last = entry.getKey();
        }
        if (currentMembers > 0) pageEnds.add(last);
        expectedCosts.clear();
        var plan = Sha256Digests.sha256();
        frame(plan, "dataset-physical-plan-v2", "physical-locator-asc-v1", manifest,
                definition.outputSchemaSha256(), logical.normalizedPlanSha256(), source.id(), source.snapshot(),
                hold.readIdentity(), catalogSha, storageScope, Integer.toString(memberCount));
        expected.forEach(id -> Sha256Digests.updateUtf8Frame(plan, id));
        var memory = java.lang.management.ManagementFactory.getMemoryMXBean();
        long before = memory.getHeapMemoryUsage().getUsed();
        var sampled = new java.util.concurrent.atomic.AtomicLong(before);
        var emitted = new AtomicInteger();
        var header = resume ? store(db).physicalManifests().resumePrepared(key, intent, storageScope, resumedClock)
                .orElseThrow() : store.physicalManifests().sealMembers(key, intent, storageScope, visitor -> {
                    // A connector performs its own ordinary catalogue lookup during split enumeration.
                    // With one available connection, the old inside-transaction callback could not do so.
                    assertThat(db.getHikariPoolMXBean().getActiveConnections()).isZero();
                    try (var nested = db.getConnection();
                        var lookup = nested.createStatement();
                        var rows = lookup.executeQuery("SELECT 1")) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getInt(1)).isOne();
                    } catch (java.sql.SQLException failure) {
                        throw new IllegalStateException("Cannot borrow the connector metadata connection", failure);
                    }
                    if (racingReader) {
                        // The first caller has begun enumeration, but a second admitted reader seals
                        // before the first obtains a build. Its private GC does not block reuse.
                        var concurrent = store.physicalManifests().sealMembers(key, intent, storageScope, nested -> {
                            for (int index = 0; index < memberCount; index++) nested.accept(member.apply(index));
                        }, resumedClock);
                        assertThat(concurrent.memberCount()).isEqualTo(memberCount);
                        try {
                            assertThat(privateInventory(db).reclaiming()).isTrue();
                        } catch (SQLException failure) {
                            throw new IllegalStateException("Cannot inspect concurrent intake cleanup", failure);
                        }
                    }
                    for (int index = memberCount - 1; index >= 0; index--) {
                        visitor.accept(member.apply(index));
                        emitted.incrementAndGet();
                        if ((index & 63) == 0) {
                            sampled.accumulateAndGet(memory.getHeapMemoryUsage().getUsed(), Math::max);
                        }
                    }
                }, resumedClock);
        assertThat(emitted.get()).isEqualTo(resume ? 0 : memberCount);
        assertThat(header.memberCount()).isEqualTo(memberCount);
        assertThat(header.planSha256()).isEqualTo(java.util.HexFormat.of().formatHex(plan.digest()));
        if (memberCount == 513) {
            assertThat(header.planSha256()).isEqualTo(abandonedDigest);
        }
        // A second request uses the original immutable seal, not another connector enumeration.
        var reopened = store(db).physicalManifests();
        assertThat(reopened.sealMembers(key, intent, storageScope,
                visitor -> { throw new AssertionError("Sealed manifest was re-enumerated"); }, resumedClock)).isEqualTo(header);
        int next = 0;
        int pages = 0;
        String previous = "";
        while (next < memberCount) {
            var located = reopened.page(key, intent, header.planSha256(), previous, resumedAt).orElseThrow();
            var page = located.page();
            assertThat(page.ordinal()).isEqualTo(pages);
            assertThat(page.lastMemberId()).isEqualTo(pageEnds.get(pages++));
            for (var item : page.members()) {
                assertThat(item.memberId()).isEqualTo(expected.get(next++));
            }
            assertThat(located.finalPage()).isEqualTo(next == memberCount);
            previous = page.lastMemberId();
        }
        assertThat(reopened.page(key, intent, header.planSha256(), previous, resumedAt)).isEmpty();
        assertThat(pages).isEqualTo(pageEnds.size());
        // Post-publication cleanup may still be advancing. It owns only private intake rows.
        if (racingReader) {
            drainPrivateIntakes(store, resumedAt);
            assertEmptyPhysicalIntake(db);
            assertThat(reopened.page(key, intent, header.planSha256(), "", resumedAt)).isPresent();
        }
        assertThat(store.find(key).orElseThrow().pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        long pendingAfterSeal = privateInventory(db).members();
        store.retire(key, resumedAt);
        Instant expired = definition.retentionUntil().plusSeconds(1);
        assertThat(store.acknowledgeSourceRelease(store.claimSourceReleases(key, expired).get(0), expired).state())
                .isEqualTo(TrainingDatasetState.RETIRED);
        // Retirement must not synchronously cascade a potentially huge private intake.
        assertThat(privateInventory(db).members()).isEqualTo(pendingAfterSeal);
        // Reader-drained publication pages survive the release transaction and are independently reclaimed.
        assertThat(privateInventory(db).pages()).isEqualTo(pages);
        assertThat(store.reclaimRetiredPhysicalManifests(1)).isOne();
        assertThat(privateInventory(db).pages()).isEqualTo(pages - 1);
        drainPrivateIntakes(store, expired);
        assertEmptyPhysicalIntake(db);
        drainRetiredManifests(store);
        assertThat(privateInventory(db).pages()).isZero();
        org.slf4j.LoggerFactory.getLogger(JdbcDatasetSourceHoldsTest.class).info(
                "streamed Dataset members={} pages={} descriptorBytes={} sampledHeapBefore={} "
                        + "sampledHeapPeak={} heapLimit={}",
                memberCount, pages, inputBytes, before, sampled.get(), memory.getHeapMemoryUsage().getMax());
    }

    private record PrivateInventory(long members, long bytes, long pages, boolean reclaiming) {}

    private static PrivateInventory privateInventory(DataSource db) throws SQLException {
        try (var connection = db.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT (SELECT count(*) FROM dataset_physical_manifest_intake_members),
                            (SELECT coalesce(sum(retained_bytes),0) FROM dataset_physical_manifest_intake_members),
                            (SELECT count(*) FROM dataset_physical_split_pages),
                            EXISTS (SELECT 1 FROM dataset_physical_manifest_intakes WHERE reclaiming)
                        """)) {
            if (!rows.next()) throw new AssertionError("Missing test intake inventory");
            return new PrivateInventory(rows.getLong(1), rows.getLong(2), rows.getLong(3), rows.getBoolean(4));
        }
    }

    private static void drainRetiredManifests(JdbcTrainingDatasetLifecycleStore store) {
        for (int iteration = 0; iteration < 500_001; iteration++) {
            if (store.reclaimRetiredPhysicalManifests(2) == 0) return;
        }
        throw new AssertionError("Bounded retired-manifest reclamation did not drain");
    }

    private static void drainPrivateIntakes(JdbcTrainingDatasetLifecycleStore store, Instant now) {
        for (int iteration = 0; iteration < 500_001; iteration++) {
            if (store.reclaimExpiredPhysicalManifestIntakes(2, now) == 0) return;
        }
        throw new AssertionError("Bounded physical intake reclamation did not drain");
    }

    private static void assertEmptyPhysicalIntake(DataSource db) throws SQLException {
        try (var connection = db.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT (SELECT count(*) FROM dataset_physical_manifest_intakes)
                             + (SELECT count(*) FROM dataset_physical_manifest_intake_members)
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isZero();
        }
    }

    private static String verifyAbandonedPhysicalIntake(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            Key key, Definition definition, Intent intent, String scope,
            java.util.function.IntFunction<org.pangrova.ai.control.feature.DatasetPhysicalManifest.Member> member,
            Instant resumedAt, boolean resume) throws SQLException {
        var version = store.find(key).orElseThrow();
        var manifestVerifier = new org.pangrova.ai.control.feature.DatasetPhysicalManifest.MemberVerifier(
                version, scope);
        var claim = JdbcTrainingDatasetLifecycleStore.transaction(db, connection ->
                JdbcDatasetPhysicalManifestIntakes.open(connection,
                        JdbcTrainingDatasetLifecycleStore.require(connection, key, true), scope, NOW));
        var writer = new JdbcDatasetPhysicalManifestIntakes.Writer(manifestVerifier,
                segment -> JdbcTrainingDatasetLifecycleStore.transaction(db, connection -> {
                    JdbcDatasetPhysicalManifestIntakes.append(connection, claim, segment, NOW);
                    return null;
                }));
        final int abandonedMembers = 513;
        for (int index = 0; index < abandonedMembers; index++) {
            writer.accept(member.apply(index));
        }
        var progress = writer.finish();
        JdbcTrainingDatasetLifecycleStore.transaction(db, connection -> {
            JdbcDatasetPhysicalManifestIntakes.freeze(connection, claim, progress, NOW);
            return null;
        });
        // A new transaction can inspect committed-but-private rows; public read still requires V253 header.
        try (var connection = db.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT frozen,member_count FROM dataset_physical_manifest_intakes
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getBoolean(1)).isTrue();
            assertThat(rows.getInt(2)).isEqualTo(abandonedMembers);
        }
        assertThat(store.physicalManifests().find(key, intent, NOW)).isEmpty();
        var clock = java.time.Clock.fixed(NOW, java.time.ZoneOffset.UTC);
        var preparation = JdbcTrainingDatasetLifecycleStore.transaction(db, connection ->
                JdbcDatasetPhysicalManifestSeal.prepare(connection,
                        JdbcTrainingDatasetLifecycleStore.require(connection, key, true), claim, progress, clock));
        assertThat(preparation.alreadyPublished()).isFalse();
        assertThatThrownBy(() -> store.physicalManifests().seal(key, intent, preparation.header(),
                visitor -> { throw new AssertionError("Prepared root must not invoke legacy page input"); }, NOW))
                .hasMessageContaining("active page preparation");
        assertThatThrownBy(() -> JdbcTrainingDatasetLifecycleStore.transaction(db, connection -> {
            JdbcDatasetPhysicalManifestSeal.publish(connection, claim, progress, preparation.header(), clock);
            return null;
        })).hasMessageContaining("prepared member count");
        for (int page = 0; page < 2; page++) {
            boolean pageWritten = JdbcTrainingDatasetLifecycleStore.transaction(db, connection ->
                    JdbcDatasetPhysicalManifestSeal.writeNextPage(connection, claim, progress, preparation.header(),
                            clock));
            assertThat(pageWritten).isTrue();
        }
        try (var connection = db.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT p.ordinal,m.publication_state FROM dataset_physical_split_pages p
                        JOIN dataset_physical_split_manifests m USING
                            (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)
                        ORDER BY p.ordinal
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getInt(1)).isZero();
            assertThat(rows.getString(2)).isEqualTo("PREPARING");
        }
        // The page committed independently but is not available to any reader before root CAS.
        assertThat(store.physicalManifests().find(key, intent, NOW)).isEmpty();
        try (var connection = db.getConnection()) {
            assertThat(JdbcDatasetPhysicalManifests.page(connection, key,
                    preparation.header().planSha256(), "")).isEmpty();
            assertThat(JdbcDatasetPhysicalManifests.pageContaining(connection, key,
                    preparation.header().planSha256(), member.apply(0).memberId())).isEmpty();
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
        java.util.concurrent.atomic.AtomicInteger redundantVisits = new java.util.concurrent.atomic.AtomicInteger();
        org.pangrova.ai.control.feature.DatasetPhysicalManifest.Members repeat = visitor -> {
            redundantVisits.incrementAndGet();
            visitor.accept(member.apply(0));
        };
        assertThatThrownBy(() -> store.physicalManifests().sealMembers(key, intent, scope, repeat, clock))
                .hasMessageContaining("already active");
        assertThat(redundantVisits.get()).isZero();
        assertThat(store.reclaimExpiredPhysicalManifestIntakes(1, NOW)).isZero();
        var recoveryClock = java.time.Clock.fixed(resumedAt, java.time.ZoneOffset.UTC);
        assertThatThrownBy(() -> store.physicalManifests().sealMembers(key, intent, scope, repeat, recoveryClock))
                .hasMessageContaining("awaiting cleanup");
        assertThat(redundantVisits.get()).isZero();
        assertThatThrownBy(() -> store.resumePrepared(key, intent, scope, clock))
                .hasMessageContaining("already active");
        assertThatThrownBy(() -> store.resumePrepared(key, intent, "a".repeat(64), recoveryClock))
                .hasMessageContaining("differs from its retained publication");
        var beforeReclaim = privateInventory(db);
        if (resume) {
            // Hold the replacement lease inside a rollback-only transaction to exercise the stale writer
            // with its original clock, then let an independent store perform the real takeover.
            try (var connection = db.getConnection()) {
                connection.setAutoCommit(false);
                try {
                    var replacement = JdbcDatasetPhysicalManifestIntakes.resume(
                            connection, version, scope, resumedAt).orElseThrow();
                    assertThat(replacement.claim().buildId()).isEqualTo(claim.buildId());
                    assertThat(replacement.progress()).isEqualTo(progress);
                    assertThatThrownBy(() -> JdbcDatasetPhysicalManifestSeal.writeNextPage(
                            connection, claim, progress, preparation.header(), clock))
                            .hasMessageContaining("lost its frozen build");
                    JdbcDatasetPhysicalManifestIntakes.discard(connection, claim);
                    JdbcDatasetPhysicalManifestIntakes.requireFrozen(
                            connection, replacement.claim(), progress, resumedAt);
                    assertThat(JdbcDatasetPhysicalManifestIntakes.pageProgress(connection,
                            replacement.claim()).pages()).isEqualTo(2);
                } finally {
                    connection.rollback();
                }
            }
            assertThat(privateInventory(db)).isEqualTo(beforeReclaim);
            return preparation.header().planSha256();
        }
        assertThat(store.reclaimExpiredPhysicalManifestIntakes(1, resumedAt)).isOne();
        var afterReclaim = privateInventory(db);
        assertThat(afterReclaim.members()).isPositive();
        assertThat(beforeReclaim.members() - afterReclaim.members()).isBetween(1L, 256L);
        assertThat(beforeReclaim.bytes() - afterReclaim.bytes()).isBetween(1L, 1024L * 1024);
        assertThat(beforeReclaim.pages() - afterReclaim.pages()).isOne();
        assertThat(afterReclaim.reclaiming()).isTrue();
        assertThatThrownBy(() -> store.resumePrepared(key, intent, scope, recoveryClock))
                .hasMessageContaining("awaiting cleanup");
        assertThatThrownBy(() -> store.physicalManifests().sealMembers(key, intent, scope, repeat, recoveryClock))
                .hasMessageContaining("awaiting cleanup");
        assertThat(redundantVisits.get()).isZero();
        assertThat(store.physicalManifests().find(key, intent, NOW)).isEmpty();
        drainPrivateIntakes(store, resumedAt);
        assertEmptyPhysicalIntake(db);
        try (var connection = db.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT (SELECT count(*) FROM dataset_physical_split_manifests)
                             + (SELECT count(*) FROM dataset_physical_split_pages)
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isZero();
        }

        // Starting a new build after expiry is independent of cleanup by the previous process.
        var replacement = JdbcTrainingDatasetLifecycleStore.transaction(db, connection ->
                JdbcDatasetPhysicalManifestIntakes.open(connection,
                        JdbcTrainingDatasetLifecycleStore.require(connection, key, true), scope, resumedAt));
        JdbcTrainingDatasetLifecycleStore.transaction(db, connection -> {
            JdbcDatasetPhysicalManifestIntakes.discard(connection, claim);
            return null;
        });
        JdbcTrainingDatasetLifecycleStore.transaction(db, connection -> {
            JdbcDatasetPhysicalManifestIntakes.freeze(connection, replacement,
                    JdbcDatasetPhysicalManifestIntakes.Progress.empty(), resumedAt);
            JdbcDatasetPhysicalManifestIntakes.discard(connection, replacement);
            return null;
        });
        assertEmptyPhysicalIntake(db);
        assertThat(store.find(key).orElseThrow().definition()).isEqualTo(definition);
        assertThat(store.find(key).orElseThrow().pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        return preparation.header().planSha256();
    }

    static org.pangrova.ai.control.feature.DatasetPhysicalManifest.Member streamedMember(int index,
            int payloadBytes, org.pangrova.protocol.v2.CatalogExecutionBinding catalog, String root,
            Source source, String manifest, String scopeSha) {
        String name = "member-" + index + ".parquet";
        String uri = root + "/" + name;
        var detail = org.pangrova.protocol.v2.FileSplitDetail.newBuilder()
                .setFileFormat(org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET)
                .setIceberg(org.pangrova.protocol.v2.IcebergSplitDetail.newBuilder()
                        .setReadMode(org.pangrova.protocol.v2.IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                        .setSnapshotId(42).setDataFileSizeBytes(200)).build();
        var raw = org.pangrova.protocol.source.DataSplitProtoCodec.buildFileSplit(
                new org.pangrova.protocol.source.DataSplitProtoCodec.FileSplitInput(
                        "iceberg", source.id(), source.snapshot(), uri, uri, 0, 200,
                        Map.of("payload", "p".repeat(payloadBytes)), detail))
                .toBuilder().setCatalog(catalog).build();
        var revision = new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, scopeSha, "table/" + name, "v1", 200);
        var descriptor = org.pangrova.protocol.source.ExactSourceReadContract.attachIceberg(raw, revision, root);
        var split = org.pangrova.generation.api.page.GenerationSplit.of(uri,
                org.pangrova.ai.control.feature.DatasetPhysicalManifest.canonical(descriptor));
        return new org.pangrova.ai.control.feature.DatasetPhysicalManifest.Member(
                org.pangrova.ai.control.feature.DatasetPhysicalManifest.memberId(manifest, revision, split), split);
    }

    private static void frame(java.security.MessageDigest digest, String... fields) {
        for (String field : fields) Sha256Digests.updateUtf8Frame(digest, field);
    }

    private static Definition definition(Key key, Source first) {
        var old = JdbcTrainingDatasetLifecycleStoreTest.definition(key);
        String digest = Sha256Digests.sha256Hex(
                ("test-dataset:" + key.version()).getBytes(StandardCharsets.UTF_8));
        return new Definition(key, first, old.columns(), old.outputSchemaBase64(), old.outputSchemaSha256(),
                old.retentionUntil(), SnapshotPinOwner.forTrainingDataset(digest).id(), TrainingDatasetReadStrategy.SNAPSHOT, SHA);
    }

    private static DatasetSourceHold secondary(Definition definition, Source source) {
        return new DatasetSourceHold(source, SHA, "manifest-b", SnapshotPinOwner.forTrainingDataset(
                DatasetSourceHold.ownerDigest(definition.pinOwner(), source.id())).id());
    }

    private static TrainingDatasetVersion catalog(Key key, Source first, Source second) {
        var original = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        String json = original.definitionJson().replace("\"lake.raw.source\":\"42\"",
                "\"cat.raw.a\":\"" + first.snapshot() + "\",\"cat.raw.b\":\"" + second.snapshot() + "\"");
        return new TrainingDatasetVersion(key.id(), key.version(), original.ownerPrincipal(),
                Map.of(first.id(), first.snapshot(), second.id(), second.snapshot()), Map.of(), original.labelColumn(),
                original.normalizedPlan(),
                original.normalizedPlanSha256(), original.splitKind(), original.splitSeed(), original.splitSpecJson(),
                original.schemaJson(), "[\"cat.raw.a\",\"cat.raw.b\"]", json,
                Sha256Digests.sha256Hex(json.getBytes(StandardCharsets.UTF_8)), NOW);
    }

    /** Old scalar coordinators cannot promote all members, publish, dispatch, or assume an impact-free cleanup. */
    private static void rejectScalar(DataSource db, Key key, String action) throws SQLException {
        String sql = switch (action) {
            case "reserve" -> "UPDATE training_dataset_lifecycle SET state='PUBLISHING',pin_state='INTENDED'";
            case "confirm" -> "UPDATE training_dataset_lifecycle SET pin_state='PINNED'";
            case "publish" -> "UPDATE training_dataset_lifecycle SET state='PUBLISHED'";
            case "export" -> "UPDATE training_dataset_lifecycle SET job_id='wrong'";
            case "release" -> "UPDATE training_dataset_lifecycle SET state='RETIRED',pin_state='RELEASED'";
            default -> throw new AssertionError("unknown trial");
        };
        try (var c = db.getConnection();
                var update = c.prepareStatement(sql + JdbcTrainingDatasetLifecycleStore.WHERE_KEY)) {
            JdbcTrainingDatasetLifecycleStore.bindKey(update, key, 1);
            assertThatThrownBy(update::executeUpdate).isInstanceOfSatisfying(SQLException.class, failure -> {
                assertThat(failure.getSQLState()).isEqualTo("P0001");
                assertThat(failure.getMessage()).contains("requires complete member proof");
            });
        }
    }

    private static void verifyCompleteAndUnattempted(DataSource db, Key firstKey, Source first, Source second,
            Intent intent) throws Exception {
        var store = store(db);
        for (int trial = 1; trial <= 2; trial++) {
            var key = new Key(firstKey.id(), firstKey.version() + trial);
            var definition = definition(key, first);
            var a = new DatasetSourceHold(first, SHA, "manifest-a", definition.pinOwner());
            var later = new Source(second.id(), Long.toString(7L + trial), second.format(), second.uuid(),
                    second.location(), second.schemaFingerprint());
            var b = secondary(definition, later);
            store.createWithSources(catalog(key, first, later), definition, List.of(b, a), false, NOW);
            if (trial == 1) {
                assertThat(store.retire(key, NOW).state()).isEqualTo(TrainingDatasetState.RETIRED);
                assertThat(store.sourceHolds(key)).allMatch(row -> row.state() == TrainingDatasetPinState.ABSENT);
                assertThat(store.claimSourceReleases(key, NOW)).isEmpty();
                continue;
            }
            store.reservePublication(key, intent, NOW);
            var calls = new AtomicInteger();
            raceDuplicateConfirmation(db, key, intent, b, calls);
            assertThat(store.confirmSourceHold(key, intent, a, ignored -> calls.incrementAndGet(), NOW).pinState())
                    .isEqualTo(TrainingDatasetPinState.PINNED);
            assertThat(calls).hasValue(2);
            rejectScalar(db, key, "publish");
            rejectScalar(db, key, "export");
            rejectScalar(db, key, "release");
            store.retire(key, NOW);
            Instant expired = NOW.plusSeconds(61);
            var claims = store.claimSourceReleases(key, expired);
            assertThat(claims).extracting(SourceReleaseClaim::hold).containsExactly(a, b);
            assertThat(claims).allMatch(claim -> claim.action() == TrainingDatasetReleaseAction.UNPIN_CONFIRMED);
            var pool = Executors.newFixedThreadPool(2);
            try {
                var firstAck = pool.submit(() -> store(db).acknowledgeSourceRelease(claims.get(0), expired));
                var secondAck = pool.submit(() -> store(db).acknowledgeSourceRelease(claims.get(1), expired));
                firstAck.get(10, TimeUnit.SECONDS);
                secondAck.get(10, TimeUnit.SECONDS);
            } finally {
                pool.shutdownNow();
            }
            assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
            assertThat(store.acknowledgeSourceRelease(claims.get(1), expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
        }
    }

    private static List<SourceReleaseClaim> raceReleaseClaims(DataSource db, Key key, Instant now)
            throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> store(db).claimSourceReleases(key, now));
            var second = pool.submit(() -> store(db).claimSourceReleases(key, now));
            var claims = first.get(10, TimeUnit.SECONDS);
            assertThat(second.get(10, TimeUnit.SECONDS)).isEqualTo(claims);
            return claims;
        } finally {
            pool.shutdownNow();
        }
    }

    private static void raceDuplicateConfirmation(DataSource db, Key key, Intent intent,
            DatasetSourceHold hold, AtomicInteger calls) throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        var ownsLock = new CountDownLatch(1);
        var replayStarted = new CountDownLatch(1);
        try {
            var first = pool.submit(() -> store(db).confirmSourceHold(key, intent, hold, ignored -> {
                calls.incrementAndGet();
                ownsLock.countDown();
                try {
                    assertThat(replayStarted.await(10, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }, NOW));
            assertThat(ownsLock.await(10, TimeUnit.SECONDS)).isTrue();
            var replay = pool.submit(() -> {
                replayStarted.countDown();
                return store(db).confirmSourceHold(key, intent, hold, ignored -> calls.incrementAndGet(), NOW);
            });
            first.get(10, TimeUnit.SECONDS);
            replay.get(10, TimeUnit.SECONDS);
            assertThat(calls).hasValue(1);
        } finally {
            pool.shutdownNow();
        }
    }

    private static TablePermission select(String name) {
        return new TablePermission(new QualifiedTableName("cat", "raw", name), Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty())));
    }

    private static JdbcTrainingDatasetLifecycleStore store(DataSource db) {
        return store(db, (c, id, owner, incarnation, fence) -> { throw new AssertionError("No read execution"); });
    }

    private static JdbcTrainingDatasetLifecycleStore store(DataSource db,
            org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence executionFence) {
        var authority = new GenerationTransactionAuthority() {
            @Override public AuthorizedDispatch authorize(java.sql.Connection c, String tenant, String job) {
                throw new AssertionError("No generic job");
            }
            @Override public void requireCurrent(java.sql.Connection c,
                    GenerationDispatchSpec spec) {
                throw new AssertionError("No dispatch");
            }
            @Override public void requireCurrent(java.sql.Connection c, String tenant, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(tenant).isEqualTo("tenant-a");
                assertThat(principal).isEqualTo("owner");
            }
        };
        return new JdbcTrainingDatasetLifecycleStore(db, (c, job, dispatch, pages) -> {
            throw new AssertionError("No export");
        }, authority, executionFence);
    }
}
