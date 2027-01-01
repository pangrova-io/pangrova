package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.governance.api.quality.FrozenMediaValidatorReport;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("e2e")
class MetaDatasetPagedMediaAuthorityTest extends MetaDatasetAuthorityFixture {
    @Test
    void historicalSingleSourcePagesRemainExactAcrossTimeAndMultiSourceUpgrade() {
        var key = publish("priorvalidator", false, false);
        var receipt = store().externalMediaQuality(key).orElseThrow();
        var before = originalPages(key);
        var original = store().operation().require(key).row().control().records();
        assertThat(receipt.similarityEvidence()).isNull();
        publish("timepass", true, false);
        var first = new Source("cat.raw.a", "4", "ICEBERG", "uuid-a", "s3://bucket/a", "schema-a");
        var second = new Source("cat.raw.b", "7", "LANCE", "uuid-b", "s3://bucket/b", "schema-b");
        var mapped = pagedMedia(members(), first.id(), second.id());
        var current = enrollPagedMedia(store(), "mapped", first, second, mapped.header());
        for (var page : mapped.pages()) {
            store().appendMediaDeclarationPage(current.definition().key(), current.logical().definitionSha256(),
                    "owner", page, now);
        }
        assertThat(store().externalMediaQuality(key)).contains(receipt);
        assertThat(originalPages(key)).isEqualTo(before);
        assertThat(store().operation().require(key).row().control().records()).isEqualTo(original);
    }

    private List<DatasetExternalMediaManifest.Page> originalPages(Key key) {
        assertThat(store().externalMediaPage(key, 2)).isEmpty();
        return List.of(store().externalMediaPage(key, 0).orElseThrow(), store().externalMediaPage(key, 1).orElseThrow());
    }

    @Test
    void pagedEventTimeCoverageRequiresDistinctOriginalBucketsAcrossPages() {
        var pass = publish("timepass", true, false);
        var collapse = publish("timecollapse", true, true);
        assertThat(DatasetLedger.decode(store().operation().require(pass).row()).paged.coveredBuckets).hasSize(2);
        assertThat(DatasetLedger.decode(store().operation().require(collapse).row()).paged.coveredBuckets).hasSize(1);
    }

    private List<DatasetExternalMediaManifest.DeclaredMember> members() {
        return IntStream.range(0, 9).mapToObj(i -> {
            var digest = Sha256Digests.sha256Hex(new byte[] {(byte) i});
            var object = new ExactObjectRevision(StorageType.S3, SHA, "stage/media-" + i, "v1", 1);
            return new DatasetExternalMediaManifest.DeclaredMember("sample-" + i, stage.id(), stage.updatedAt(),
                    "media", UUID.fromString(profile.incarnationId()), profile.revision(), "media-" + i,
                    object, digest, 0, 1);
        }).toList();
    }

    private Key publish(String name, boolean time, boolean collapse) {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), 1);
        var source = new Source("lake.raw.source", "42", "ICEBERG", "uuid-a", "s3://bucket/a", "schema-a");
        var base = mediaDefinition(key, source);
        var definition = new Definition(key, source, base.columns(), base.outputSchemaBase64(), base.outputSchemaSha256(),
                base.retentionUntil(), base.pinOwner(), base.strategy(), SHA);
        var hold = new DatasetSourceHold(source, SHA, "batch-selection", definition.pinOwner());
        var all = members();
        var left = new DatasetMediaPageDeclaration.Page(0,
                new DatasetExternalMediaManifest.Declaration(all.subList(0, 8)), List.of());
        var right = new DatasetMediaPageDeclaration.Page(1,
                new DatasetExternalMediaManifest.Declaration(all.subList(8, 9)), List.of());
        var a = DatasetMediaPageDeclaration.leafSha256(0, 8, left.canonicalWire());
        var b = DatasetMediaPageDeclaration.leafSha256(1, 1, right.canonicalWire());
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 9,
                DatasetMediaPageDeclaration.combine(a, b));
        var first = policyPage(left, time, collapse);
        var last = policyPage(right, time, collapse);
        var c = DatasetPagedMediaQualityDeclaration.leafSha256(0, 8, first.canonicalWire());
        var d = DatasetPagedMediaQualityDeclaration.leafSha256(1, 1, last.canonicalWire());
        var validator = new DatasetPagedMediaQualityDeclaration.ValidatorPlan(
                FrozenMediaValidatorReport.producerIdentity("tenant-a", "owner"), "b".repeat(64),
                new FrozenMediaValidatorReport.Thresholds(800_000, 900_000, 500_000, 250_000, 5, 2, 2, 2, 2,
                        time ? new FrozenMediaValidatorReport.TimeCoverage(1000, 4000, 1000, 2) : null));
        var policy = new DatasetPagedMediaQualityDeclaration.Header(DatasetPagedMediaQualityDeclaration.FORMAT,
                "quality-v2", List.of("TRAINING"), Map.of("TRAIN", 1), 9,
                DatasetPagedMediaQualityDeclaration.combine(c, d), validator, null);
        var original = catalogVersion(key.id(), 1);
        var document = CanonicalJsonMapper.readValueUnchecked(original.definitionJson(), ObjectNode.class);
        document.put("read_strategy", "SNAPSHOT");
        document.set("external_media", CanonicalJsonMapper.readValueUnchecked(
                CanonicalJsonMapper.writeValueAsStringUnchecked(header), ObjectNode.class));
        document.set("external_media_quality", CanonicalJsonMapper.readValueUnchecked(
                CanonicalJsonMapper.writeValueAsStringUnchecked(policy), ObjectNode.class));
        var logical = mediaLogical(original, document);
        var store = store();
        store.createWithSources(logical, definition, List.of(hold), false, now);
        store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner",
                new DatasetMediaPageDeclaration.Page(0, left.declaration(), List.of(b),
                        new DatasetPagedMediaQualityDeclaration.Page(first.assignments(), List.of(d))), now);
        store.appendMediaDeclarationPage(key, logical.definitionSha256(), "owner",
                new DatasetMediaPageDeclaration.Page(1, right.declaration(), List.of(a),
                        new DatasetPagedMediaQualityDeclaration.Page(last.assignments(), List.of(c))), now);
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("label", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", name), Set.of(), Privilege.ALTER,
                    AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        store.reservePublication(key, intent, now);
        store.confirmSourceHold(key, intent, hold, held -> assertThat(held).isEqualTo(hold), now);
        var digest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(scope), hold.readIdentity());
        var publication = new SnapshotPublication(digest, hold.readIdentity(), now);
        for (int i = 0; i < 2; i++) {
            var witness = store.beginPagedMediaAuthority(key, intent, SHA, now);
            var page = store.nextPagedMediaProof(key, intent, now).orElseThrow();
            assertThat(page.ordinal()).isEqualTo(i);
            var proof = new DatasetExternalMediaManifest(logical.definitionSha256(), definition.retentionUntil(),
                    page.declaration().members().stream().map(member -> member.prove(member.object(),
                            member.objectSha256(), definition.retentionUntil())).toList());
            store.recordPagedMediaProof(key, intent, i, proof, now);
            witness = store.recordPagedMediaAuthority(key, intent, witness, i, now);
            var selected = store.nextPagedQualityProof(key, intent, witness, now).orElseThrow();
            assertThat(selected.declaration().ordinal()).isEqualTo(i);
            var slices = selected.retained().members().stream().collect(Collectors.toMap(
                    DatasetExternalMediaManifest.Member::memberId, member -> {
                        byte value = Byte.parseByte(member.memberId().substring("sample-".length()));
                        var hash = Sha256Digests.sha256Hex(new byte[] {value});
                        assertThat(member.objectSha256()).isEqualTo(hash);
                        return hash;
                    }));
            assertThat(store.recordPagedQualityProof(key, intent, witness, i, slices, now)).isEqualTo(i + 1);
            assertThat(store.recordPagedQualityProof(key, intent, witness, i, slices, now)).isEqualTo(i + 1);
        }
        var current = store.beginPagedMediaAuthority(key, intent, SHA, now);
        assertThat(store.advancePagedQualityScan(key, intent, current, now)).isTrue();
        if (collapse) {
            assertThatThrownBy(() -> store.markPagedSnapshotPublished(key, publication, intent, current, now))
                    .hasStackTraceContaining("aggregate UTC time coverage");
            assertThat(store.externalMediaQuality(key)).isEmpty();
            assertThat(store.externalMediaPage(key, 0)).isEmpty();
        } else {
            store.markPagedSnapshotPublished(key, publication, intent, current, now);
            assertThat(store.externalMediaQuality(key).orElseThrow().policySha256())
                    .isEqualTo(DatasetPagedMediaQualityDeclaration.policySha256(policy));
        }
        return key;
    }

    private static DatasetPagedMediaQualityDeclaration.Page policyPage(
            DatasetMediaPageDeclaration.Page media, boolean time, boolean collapse) {
        var entries = media.declaration().members().stream().map(member -> {
            boolean last = media.ordinal() == 1;
            String suffix = last ? "b" : "a";
            var observation = new FrozenMediaValidatorReport.Observation(member.memberId(), member.objectSha256(),
                    true, true, true, 10, 10, 2, 0, 5, "category-" + suffix, "source-" + suffix,
                    "region-" + suffix, "scene-" + suffix, time ? new FrozenMediaValidatorReport.EventTime(
                            last && !collapse ? 2000 : 1000, member.objectSha256()) : null);
            return new DatasetPagedMediaQualityDeclaration.Assignment(member.memberId(), "cohort-" + member.memberId(),
                    "TRAIN", List.of(), observation);
        }).toList();
        return new DatasetPagedMediaQualityDeclaration.Page(entries, List.of());
    }
}
