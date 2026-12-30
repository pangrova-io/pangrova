package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("e2e")
class MetaDatasetSourceAuthorityTest extends MetaDatasetAuthorityFixture {
    @Test
    void ordinaryMultiSourceMediaPublishesOnlyAfterBothOriginalHoldsAndExactRoot() {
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
                    "sample-" + i, stage.id(), stage.updatedAt(), "media", java.util.UUID.fromString(profile.incarnationId()),
                    profile.revision(), "media-" + i, object, SHA, 0, 10);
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
        var owner = store();
        assertThatThrownBy(() -> owner.createWithSources(mediaLogical(old, document), definition,
                List.of(a, b), false, now)).hasMessageContaining("ordinary inline SNAPSHOT");
        assertThat(owner.find(key)).isEmpty();
        document.put("read_strategy", "SNAPSHOT");
        document.put("source_query", "SELECT id AS label FROM cat.raw.a UNION ALL SELECT id FROM cat.raw.b");
        document.putArray("lineage").add(first.id()).add(second.id());
        association.put("sample-1", "absent.raw.source");
        assertThatThrownBy(() -> owner.createWithSources(mediaLogical(old, document), definition,
                List.of(a, b), false, now)).hasMessageContaining("exact declared source vector");
        assertThat(owner.find(key)).isEmpty();
        association.put("sample-1", second.id());
        var logical = mediaLogical(old, document);
        var target = new TablePermission(new QualifiedTableName("lake", "ml", "multi_media"), Set.of(),
                Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty());
        var authorization = new DeferredAuthorizationScope(List.of(select("a"), select("b"), target), Optional.empty());
        var intent = new Intent("owner", authorization);
        owner.createWithSources(logical, definition, List.of(b, a), false, now);
        owner.reservePublication(key, intent, now);
        owner.confirmSourceHold(key, intent, a,
                held -> assertThat(held).isEqualTo(a), now);
        String manifest = TrainingDatasetLifecycleStore.publishedVectorManifest(definition, logical, intent,
                DeferredAuthorizationScopeCodec.sha256(authorization), List.of(a, b));
        var publication = new SnapshotPublication(manifest, a.readIdentity(), now);
        var proof = new org.pangrova.ai.control.feature.DatasetExternalMediaManifest(logical.definitionSha256(),
                definition.retentionUntil(), declared.stream().map(member -> member.prove(member.object(),
                        SHA, definition.retentionUntil())).toList());
        assertThatThrownBy(() -> owner.beginInlineMediaPublication(key, publication, intent)
                .publish(proof, Optional.empty(), Optional.empty(), now))
                .hasMessageContaining("exact retained logical source");
        assertThat(owner.externalMedia(key)).isEmpty();
        var beforePublication = owner.operation();
        var wireKey = MetaTrainingDatasets.wireKey(key);
        assertThat(beforePublication.client().findPhysical(wireKey, beforePublication.deadline(),
                beforePublication.workflow()).orElseThrow().physicalReadAuthorized()).isFalse();
        owner.confirmSourceHold(key, intent, b,
                held -> assertThat(held).isEqualTo(b), now);
        assertThatThrownBy(() -> owner.markSnapshotPublished(key, publication, intent, now))
                .hasMessageContaining("declared external-media proof root");
        var publicationResult = owner.beginInlineMediaPublication(key, publication, intent)
                .publish(proof, Optional.empty(), Optional.empty(), now);
        assertThat(publicationResult.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        var reopened = store();
        var physical = reopened.operation();
        assertThat(physical.client().findPhysical(wireKey, physical.deadline(), physical.workflow()).orElseThrow()
                .physicalReadAuthorized()).isTrue();
        assertThat(physical.client().find(wireKey, physical.deadline(), physical.workflow()).orElseThrow()
                .physicalReadAuthorized()).isFalse();
        assertThat(reopened.externalMedia(key)).contains(proof);
        assertThat(reopened.sourceHolds(key)).extracting(member -> member.hold().source().id())
                .containsExactly(first.id(), second.id());
        assertThat(reopened.externalMediaPage(key, 0).orElseThrow().definitionSha256())
                .isEqualTo(logical.definitionSha256());
        var wrongTenant = new Key(new TrainingDatasetId("tenant-b", "lake", "ml", "multi_media"), 1);
        assertThat(reopened.externalMedia(wrongTenant)).isEmpty();
    }
    @Test
    void pagedMultiSourceMediaUsesOriginalMembershipBeforeProofAndPublication() {
        var first = new Source("cat.raw.a", "4", "ICEBERG", "uuid-a", "s3://bucket/a", "schema-a");
        var second = new Source("cat.raw.b", "7", "LANCE", "uuid-b", "s3://bucket/b", "schema-b");
        var memberList = java.util.stream.IntStream.range(0, 9).mapToObj(i -> {
            var object = new ExactObjectRevision(StorageType.S3, SHA, "stage/media-" + i, "v1", 10);
            return new DatasetExternalMediaManifest.DeclaredMember("sample-" + i, stage.id(),
                    stage.updatedAt(), "media", java.util.UUID.fromString(profile.incarnationId()), profile.revision(), "media-" + i, object, SHA, 0, 10);
        }).toList();
        var good = pagedMedia(memberList, first.id(), second.id());
        var wrong = pagedMedia(memberList, "foreign.raw.source", second.id());
        var duplicate = new java.util.ArrayList<>(memberList);
        duplicate.set(8, memberList.get(7));
        var duplicated = pagedMedia(duplicate, first.id(), second.id());
        var store = store();
        var rejected = enrollPagedMedia(store, "wrong_paged_source", first, second, wrong.header());
        var wrongPage = wrong.pages().get(0);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(rejected.definition().key(),
                rejected.logical().definitionSha256(), "owner", wrongPage, now))
                .hasMessageContaining("exact original source vector");
        assertThatThrownBy(() -> rawPagedMembership(rejected.definition().key(), wrongPage))
                .isInstanceOf(io.grpc.StatusRuntimeException.class)
                .satisfies(error -> assertThat(io.grpc.Status.fromThrowable(error).getCode())
                        .isEqualTo(io.grpc.Status.Code.INVALID_ARGUMENT));
        assertThat(store.mediaDeclarationProgress(rejected.definition().key(), "owner", now).declaredPages()).isZero();

        var repeated = enrollPagedMedia(store, "duplicate_paged_source", first, second, duplicated.header());
        store.appendMediaDeclarationPage(repeated.definition().key(), repeated.logical().definitionSha256(), "owner",
                duplicated.pages().get(0), now);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(
                repeated.definition().key(), repeated.logical().definitionSha256(), "owner",
                duplicated.pages().get(1), now)).hasStackTraceContaining("globally ordered");

        var enrolled = enrollPagedMedia(store, "good_paged_source", first, second, good.header());
        var key = enrolled.definition().key();
        var logical = enrolled.logical();
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(
                key, logical.definitionSha256(), "owner", good.pages().get(1), now))
                .hasStackTraceContaining("globally ordered");
        var switched = pagedMedia(memberList, second.id(), second.id()).pages().get(0);
        assertThatThrownBy(() -> store.appendMediaDeclarationPage(
                key, logical.definitionSha256(), "owner", switched, now)).hasMessageContaining("immutable root");
        for (var page : good.pages()) {
            store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", page, now);
            store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner", page, now);
        }
        store.reservePublication(key, enrolled.intent(), now);
        store.confirmSourceHold(key, enrolled.intent(), enrolled.holds().get(0),
                held -> assertThat(held).isEqualTo(enrolled.holds().get(0)), now);
        assertThatThrownBy(() -> store.nextPagedMediaProof(key, enrolled.intent(), now))
                .hasMessageContaining("retained");
        store.confirmSourceHold(key, enrolled.intent(), enrolled.holds().get(1),
                held -> assertThat(held).isEqualTo(enrolled.holds().get(1)), now);
        String manifest = TrainingDatasetLifecycleStore.publishedVectorManifest(enrolled.definition(), logical,
                enrolled.intent(), DeferredAuthorizationScopeCodec.sha256(enrolled.intent().authorizationScope()),
                enrolled.holds());
        var publication = new SnapshotPublication(manifest, enrolled.holds().get(0).readIdentity(), now);
        var witness = store.beginPagedMediaAuthority(key, enrolled.intent(), SHA, now);
        var incomplete = witness;
        assertThatThrownBy(() -> store.markPagedSnapshotPublished(key, publication, enrolled.intent(), incomplete, now))
                .hasMessageContaining("incomplete");
        for (var expected : good.pages()) {
            var restarted = store();
            var page = restarted.nextPagedMediaProof(key, enrolled.intent(), now).orElseThrow();
            assertThat(page).isEqualTo(expected);
            var proof = new DatasetExternalMediaManifest(logical.definitionSha256(),
                    enrolled.definition().retentionUntil(), page.declaration().members().stream()
                            .map(m -> m.prove(m.object(), m.objectSha256(), enrolled.definition().retentionUntil()))
                            .toList());
            restarted.recordPagedMediaProof(key, enrolled.intent(), page.ordinal(), proof, now);
            witness = restarted.recordPagedMediaAuthority(key, enrolled.intent(), witness, page.ordinal(), now);
            assertThat(restarted.externalMediaPage(key, page.ordinal())).isEmpty();
        }
        var finalWitness = witness;
        assertThat(store.markPagedSnapshotPublished(key, publication, enrolled.intent(), finalWitness, now).state())
                .isEqualTo(TrainingDatasetState.PUBLISHED);
        var reopened = store();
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
}
