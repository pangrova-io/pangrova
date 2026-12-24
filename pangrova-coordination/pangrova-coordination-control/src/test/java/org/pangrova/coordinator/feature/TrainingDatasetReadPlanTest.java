package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import com.google.protobuf.ByteString;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.substrait.TrainingReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.coordinator.feature.enums.MaterializedReadAdmission;

class TrainingDatasetReadPlanTest {
    private static final String ROOT = "s3://acceptance/export/generation";
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final GenerationOutput FIRST = object("a", 3, "version-a");
    private static final GenerationOutput SECOND = object("b", 5, "version-b");

    @Test
    void projectsExactSchemaAndMapsGlobalRowsToVerifiedObjectVersions() throws Exception {
        var publication = publication(List.of(SECOND, FIRST));
        var planned = create(publication, "read-id", 2, 6, List.of("label", "id"));
        var plan = Plan.parseFrom(planned.bytes());
        assertThat(plan.getRelationsCount()).isEqualTo(1);
        var root = plan.getRelations(0).getRoot();
        assertThat(root.getNamesList()).containsExactly("label", "id");
        var detail = root.getInput().getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class)
                .getTrainingRead();
        assertThat(detail.getReadId()).isEqualTo("read-id");
        assertThat(detail.getObjectRangesList()).hasSize(2);
        assertThat(detail.getObjectRanges(0).getObject().getS3VersionId()).isEqualTo("version-a");
        assertThat(detail.getObjectRanges(0).getStartRow()).isEqualTo(2);
        assertThat(detail.getObjectRanges(0).getStopRow()).isEqualTo(3);
        assertThat(detail.getObjectRanges(1).getObject().getS3VersionId()).isEqualTo("version-b");
        assertThat(detail.getObjectRanges(1).getStartRow()).isZero();
        assertThat(detail.getObjectRanges(1).getStopRow()).isEqualTo(3);
        assertThat(detail.getStorageAuthority().getRootUri()).isEqualTo(ROOT);
        assertThat(TrainingReadContract.validate(detail).getNamesList()).containsExactly("label", "id");
        assertThat(planned.objectBytes()).isEqualTo(200);
        byte[] external = planned.bytes();
        external[0] ^= 1;
        assertThat(Plan.parseFrom(planned.bytes())).isEqualTo(plan);
    }

    @Test
    void retainsTypedVectorOutputUnderReorderedProjectionAndRejectsUnprovenDimensions() throws Exception {
        var vector = org.pangrova.protocol.type.VectorLogicalType.create(3);
        var types = List.of(org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder()
                .setColumnIndex(1).setLogicalType(vector).build());
        var schema = NamedStruct.newBuilder().addAllNames(List.of("id", "embedding"))
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                        .addTypes(vector.getSubstraitType())).build();
        var snapshots = java.util.Map.of("cat.db.source", "5");
        var fixture = publication(List.of(FIRST, SECOND), ByteString.EMPTY, snapshots, schema,
                List.of("id", "embedding"), types);
        var page = fixture.page(0, 3);
        var ownerTypes = org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(
                page.version().definition(), "{\"id\":\"BIGINT\",\"embedding\":\"VECTOR(3)\"}",
                snapshots, page.manifest().dependencySet());
        assertThat(ownerTypes).isEqualTo(types);
        assertThatThrownBy(() -> org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(
                page.version().definition(), "{\"id\":\"BIGINT\",\"embedding\":\"VECTOR(4)\"}",
                snapshots, page.manifest().dependencySet())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(
                page.version().definition(), "{\"id\":\"BIGINT\",\"embedding\":\"VECTOR(3)\"}",
                snapshots, GenerationDependencySet.sourceSnapshotsWithOutputSchema(snapshots,
                        page.version().definition().outputSchemaSha256()))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetReadPlan.create(page, "unproven", 0, 3, List.of("embedding")))
                .isInstanceOf(IllegalArgumentException.class);
        var exact = new TrainingDatasetStatementService.PublishedPage(page.version(), page.manifest(), page.page(),
                snapshots, Optional.empty(), ownerTypes);
        var plan = TrainingDatasetReadPlan.create(exact, "typed", 0, 3, List.of("embedding", "id"));
        var detail = Plan.parseFrom(plan.bytes()).getRelations(0).getRoot().getInput().getExtensionLeaf()
                .getDetail().unpack(RelationDetailEnvelope.class).getTrainingRead();
        assertThat(detail.getSourceLogicalTypesList()).isEqualTo(types);
        assertThat(plan.projectedLogicalTypes()).containsExactly(types.get(0).toBuilder().setColumnIndex(0).build());
        assertThat(TrainingDatasetReadPlan.create(exact, "scalar", 0, 3, List.of("id")).projectedLogicalTypes())
                .isEmpty();
    }

    @Test
    void projectsNestedMediaMetadataByRootNameWithoutLosingChildNames() throws Exception {
        var required = Type.Nullability.NULLABILITY_REQUIRED;
        var label = Type.newBuilder().setString(Type.String.newBuilder().setNullability(required)).build();
        var offset = Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(required)).build();
        var media = Type.newBuilder().setStruct(Type.Struct.newBuilder().setNullability(required)
                .addTypes(label).addTypes(offset)).build();
        var schema = NamedStruct.newBuilder().addAllNames(List.of("media", "uri", "offset", "label"))
                .setStruct(Type.Struct.newBuilder().setNullability(required).addTypes(media).addTypes(label)).build();
        var published = publication(List.of(FIRST, SECOND), ByteString.EMPTY, java.util.Map.of("cat.db.source", "5"),
                schema, List.of("media", "label"));
        var selected = List.of("label", "media");
        assertThat(nextPage(published, 0, 3, selected).stop()).isEqualTo(3);
        var plan = Plan.parseFrom(create(published, "read-media", 0, 3, selected).bytes());
        var root = plan.getRelations(0).getRoot();
        assertThat(root.getNamesList()).containsExactly("label", "media", "uri", "offset");
        var detail = root.getInput().getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class)
                .getTrainingRead();
        assertThat(TrainingReadContract.validate(detail).getStruct().getTypesList()).containsExactly(label, media);
        assertThatThrownBy(() -> nextPage(published, 0, 3, List.of("uri")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readsOnlyPublishedResultRangesForTheWholeProtectedInputVector() throws Exception {
        var sources = java.util.Map.of("cat.db.source", "5", "cat.db.tags", "19");
        var published = publication(List.of(SECOND, FIRST), ByteString.EMPTY, sources);
        var original = published.page(2, 6);
        var exact = new TrainingDatasetStatementService.PublishedPage(
                original.version(), original.manifest(), original.page(), sources);
        var bytes = TrainingDatasetReadPlan.create(exact, "read-vector", 2, 6, List.of("id")).bytes();
        var detail = Plan.parseFrom(bytes).getRelations(0).getRoot().getInput().getExtensionLeaf().getDetail()
                .unpack(RelationDetailEnvelope.class).getTrainingRead();
        assertThat(detail.getSplitRowCount()).isEqualTo(8);
        assertThat(detail.getObjectRangesList()).extracting(range -> range.getObject().getS3VersionId())
                .containsExactly("version-a", "version-b");
        var skewed = new TrainingDatasetStatementService.PublishedPage(original.version(), original.manifest(),
                original.page(), java.util.Map.of("cat.db.source", "5", "cat.db.tags", "20"));
        assertThatThrownBy(() -> TrainingDatasetReadPlan.create(skewed, "read-vector", 2, 6, List.of("id")))
                .hasMessageContaining("retained source vector");
        assertThatThrownBy(() -> TrainingDatasetReadPlan.nextPage(original, 2, 6, List.of("id")))
                .hasMessageContaining("retained source vector");
    }

    @Test
    void carriesThePublishedOriginalTypedReceiptThroughTheActualReadPlan() throws Exception {
        String scope = "c".repeat(64);
        var original = new ExactObjectRevision(StorageType.S3, scope, "export/generation/a.arrow", "version-a", 100);
        var publication = publication(List.of(FIRST.withExactRevision(original)),
                ByteString.copyFrom(java.util.HexFormat.of().parseHex(scope)));
        var planned = create(publication, "typed-read", 0, 3, List.of("id"));
        var detail = Plan.parseFrom(planned.bytes()).getRelations(0).getRoot().getInput()
                .getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class).getTrainingRead();
        var object = detail.getObjectRanges(0).getObject();
        assertThat(object.hasExactRevision()).isTrue();
        assertThat(ObjectRevisionCodec.decode(object.getExactRevision())).isEqualTo(original);
        assertThat(object.getS3VersionId()).isEqualTo(original.versionId());
        assertThat(TrainingReadContract.validate(detail)).isEqualTo(detail.getOutputSchema());
        assertThat(planned.objectBytes()).isEqualTo(100);
    }

    @Test
    void privateMaterializedReadCarriesExactTypedOssReceiptsAndFullObjectBudget() throws Exception {
        String scope = "c".repeat(64);
        var original = new ExactObjectRevision(StorageType.OSS, scope, "export/generation/a.arrow", "original", 100);
        var output = new GenerationOutput("object-a", "oss://acceptance/export/generation/a.arrow",
                "TABULAR_DATA", "a", 0, GenerationOutputScope.WORK_UNIT, 100, 3,
                "b".repeat(64), "", "", Optional.of(original));
        var sources = java.util.Map.of("cat.db.source", "5", "cat.db.tags", "19");
        var fixture = publication(List.of(output), ByteString.copyFrom(java.util.HexFormat.of().parseHex(scope)),
                sources);
        var page = fixture.page(0, 3);
        var candidate = new TrainingDatasetStatementService.PublishedPage(
                page.version(), page.manifest(), page.page(), sources);
        var planned = TrainingDatasetReadPlan.create(candidate, "candidate", 0, 3, List.of("id"),
                MaterializedReadAdmission.QUALIFICATION);
        var detail = Plan.parseFrom(planned.bytes()).getRelations(0).getRoot().getInput()
                .getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class).getTrainingRead();
        var object = detail.getObjectRanges(0).getObject();
        assertThat(object.getS3VersionId()).isEmpty();
        assertThat(ObjectRevisionCodec.decode(object.getExactRevision())).isEqualTo(original);
        assertThat(planned.objectBytes()).isEqualTo(100);
        assertThat(TrainingReadContract.validateQualifiedCandidate(detail)).isEqualTo(detail.getOutputSchema());
        assertThatThrownBy(() -> TrainingDatasetReadPlan.create(candidate, "ordinary", 0, 3, List.of("id")))
                .hasMessageContaining("private retained qualification");
    }

    @Test
    void signedTypedOssOrdinaryReadUsesOriginalExactVersionAndProjectedVector() throws Exception {
        String scope = "c".repeat(64);
        var revision = new ExactObjectRevision(StorageType.OSS, scope, "export/generation/a.arrow", "original", 100);
        var output = new GenerationOutput("object-a", "oss://acceptance/export/generation/a.arrow",
                "TABULAR_DATA", "a", 0, GenerationOutputScope.WORK_UNIT, 100, 3,
                "b".repeat(64), "", "", Optional.of(revision));
        var vector = org.pangrova.protocol.type.VectorLogicalType.create(3);
        var logical = List.of(org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder()
                .setColumnIndex(1).setLogicalType(vector).build());
        var schema = NamedStruct.newBuilder().addAllNames(List.of("id", "embedding"))
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                        .addTypes(vector.getSubstraitType())).build();
        var sources = java.util.Map.of("cat.db.source", "5");
        var fixture = publication(List.of(output), ByteString.copyFrom(java.util.HexFormat.of().parseHex(scope)),
                sources, schema, List.of("id", "embedding"), logical);
        var page = fixture.page(0, 3);
        var signed = new TrainingDatasetStatementService.PublishedPage(page.version(), page.manifest(),
                page.page(), sources, Optional.of("f".repeat(64)), logical, Set.of("worker-1"));
        var planned = TrainingDatasetReadPlan.create(signed, "ordinary", 0, 3, List.of("embedding"));
        var detail = Plan.parseFrom(planned.bytes()).getRelations(0).getRoot().getInput()
                .getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class).getTrainingRead();
        assertThat(ObjectRevisionCodec.decode(detail.getObjectRanges(0).getObject().getExactRevision()))
                .isEqualTo(revision);
        assertThat(planned.projectedLogicalTypes()).hasSize(1);
        assertThat(planned.objectBytes()).isEqualTo(100);
        var unsigned = new TrainingDatasetStatementService.PublishedPage(page.version(), page.manifest(),
                page.page(), sources, Optional.of("f".repeat(64)), logical);
        assertThatThrownBy(() -> TrainingDatasetReadPlan.create(unsigned, "ordinary", 0, 3, List.of("embedding")))
                .hasMessageContaining("private retained qualification");
    }

    @Test
    void rejectsChangedObjectVersionAndProjectionRatherThanRegeneratingManifest() {
        var publication = publication(List.of(FIRST, SECOND));
        var changed = new PublicationFixture(publication.version(),
                publication.manifest(), List.of(object("a", 3, "different-version"), SECOND));
        assertThatThrownBy(() -> create(changed, "read", 0, 1, List.of("id")))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> create(publication, "read", 0, 1, List.of("missing")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> create(publication, "read", 0, 9, List.of("id")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void discoversBoundedContiguousPageAndRefusesOversizedOpenWithoutTruncation() throws Exception {
        long large = 40L * 1024 * 1024;
        var first = object("a", 3, "version-a", large);
        var empty = object("b", 0, "version-b", 100);
        var second = object("c", 5, "version-c", large);
        var publication = publication(List.of(second, empty, first));
        var page = nextPage(publication, 2, 8, List.of("label", "id"));
        assertThat(page.stop()).isEqualTo(3);
        assertThat(page.fullObjectBytes()).isEqualTo(large);
        assertThat(page.objectCount()).isEqualTo(1);
        assertThatThrownBy(() -> create(publication, "too-large", 2, 8,
                List.of("label", "id"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("page limit");

        var admitted = create(publication, "first-page", 2, page.stop(), List.of("label", "id"));
        var detail = Plan.parseFrom(admitted.bytes()).getRelations(0).getRoot().getInput()
                .getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class).getTrainingRead();
        assertThat(detail.getRangeStart()).isEqualTo(2);
        assertThat(detail.getRangeStop()).isEqualTo(3);
        assertThat(detail.getProjectionList()).containsExactly("label", "id");
        assertThat(detail.getObjectRangesList()).hasSize(1);
        assertThat(detail.getObjectRanges(0).getObject().getS3VersionId()).isEqualTo("version-a");
        assertThat(admitted.objectBytes()).isEqualTo(large);

        var next = nextPage(publication, page.stop(), 8, List.of("label", "id"));
        assertThat(next.stop()).isEqualTo(8);
        assertThat(next.objectCount()).isEqualTo(1);
        assertThat(next.fullObjectBytes()).isEqualTo(large);
        var secondPage = create(publication, "second-page", page.stop(),
                next.stop(), List.of("label", "id"));
        var secondDetail = Plan.parseFrom(secondPage.bytes()).getRelations(0).getRoot().getInput()
                .getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class).getTrainingRead();
        assertThat(secondDetail.getRangeStart()).isEqualTo(3);
        assertThat(secondDetail.getRangeStop()).isEqualTo(8);
        assertThat(secondDetail.getObjectRanges(0).getObject().getS3VersionId()).isEqualTo("version-c");
    }

    @Test
    void pageBeginsAtExactOrderedChunkOrdinalWithinOneWorkUnit() throws Exception {
        long large = 40L * 1024 * 1024;
        var first = chunk("work", 0, 3, large);
        var second = chunk("work", 1, 5, large);
        var publication = publication(List.of(second, first));
        var page = nextPage(publication, 1, 8, List.of("id"));
        assertThat(page.stop()).isEqualTo(3);
        var next = nextPage(publication, page.stop(), 8, List.of("id"));
        var admitted = create(publication, "chunk-one", page.stop(), next.stop(), List.of("id"));
        var detail = Plan.parseFrom(admitted.bytes()).getRelations(0).getRoot().getInput()
                .getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class).getTrainingRead();
        assertThat(detail.getRangeStart()).isEqualTo(3);
        assertThat(detail.getRangeStop()).isEqualTo(8);
        assertThat(detail.getObjectRanges(0).getObject().getOrdinal()).isEqualTo(1);
        assertThat(detail.getObjectRanges(0).getObject().getSourceObjectId()).isEqualTo("work");
    }

    @Test
    void pageObjectCountAndProjectionStayBoundedAndManifestExact() {
        var objects = java.util.stream.IntStream.range(0, TrainingDatasetReadPlan.MAX_PAGE_OBJECTS + 1)
                .mapToObj(value -> object(String.format(java.util.Locale.ROOT, "%04d", value), 1, "version-" + value))
                .toList();
        var publication = publication(objects);
        long total = publication.manifest().rowCount();
        var page = nextPage(publication, 0, total, List.of("id"));
        assertThat(page.stop()).isEqualTo(TrainingDatasetReadPlan.MAX_PAGE_OBJECTS);
        assertThat(page.objectCount()).isEqualTo(TrainingDatasetReadPlan.MAX_PAGE_OBJECTS);
        assertThat(page.fullObjectBytes()).isEqualTo(100L * TrainingDatasetReadPlan.MAX_PAGE_OBJECTS);
        assertThatThrownBy(() -> create(publication, "too-many", 0, total, List.of("id")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("page limit");
        assertThatThrownBy(() -> nextPage(publication, 0, total, List.of("id", "id")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> nextPage(publication, 0, total, List.of("unknown")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> nextPage(publication, total, total, List.of("id")))
                .isInstanceOf(IllegalArgumentException.class);
        var changed = new java.util.ArrayList<>(objects);
        changed.set(0, object("0000", 1, "changed-version"));
        var corrupted = new PublicationFixture(publication.version(),
                publication.manifest(), changed);
        assertThatThrownBy(() -> nextPage(corrupted, 0, total, List.of("id")))
                .isInstanceOf(IllegalStateException.class);
    }

    private record PublicationFixture(TrainingDatasetLifecycleStore.Version version, GenerationManifest manifest,
                                      List<GenerationOutput> objects) {
        TrainingDatasetStatementService.PublishedPage page(long start, long stop) {
            if (start >= stop) {
                throw new IllegalArgumentException("Expected nonempty page");
            }
            var summary = TabularExportManifestCodec.planPage(manifest, objects, start, stop,
                    TrainingDatasetReadPlan.MAX_PAGE_OBJECT_BYTES, TrainingDatasetReadPlan.MAX_PAGE_OBJECTS);
            var ranges = TabularExportManifestCodec.planRange(manifest, objects, start, summary.stop()).stream()
                    .map(range -> new TrainingDatasetLifecycleStore.IndexedRange(
                            range.output(), range.start(), range.stop())).toList();
            return new TrainingDatasetStatementService.PublishedPage(version, manifest,
                    new TrainingDatasetLifecycleStore.IndexedPage(summary.stop(), summary.fullObjectBytes(), ranges),
                    java.util.Map.of(version.definition().source().id(), version.definition().source().snapshot()));
        }
    }

    private static TrainingDatasetReadPlan.ReadPlan create(PublicationFixture publication, String readId,
            long start, long stop, List<String> columns) {
        return TrainingDatasetReadPlan.create(publication.page(start, stop), readId, start, stop, columns);
    }

    private static TabularExportManifestCodec.Page nextPage(PublicationFixture publication,
            long start, long stop, List<String> columns) {
        return TrainingDatasetReadPlan.nextPage(publication.page(start, stop), start, stop, columns);
    }

    private static GenerationOutput object(String id, long rows, String version) {
        return object(id, rows, version, 100);
    }

    private static GenerationOutput object(String id, long rows, String version, long bytes) {
        return new GenerationOutput("object-" + id, ROOT + "/" + id + ".arrow", "TABULAR_DATA", id, 0,
                GenerationOutputScope.WORK_UNIT, bytes, rows, "b".repeat(64), "", version);
    }

    private static GenerationOutput chunk(String work, int ordinal, long rows, long bytes) {
        String id = work + "-" + ordinal;
        return new GenerationOutput("object-" + id, ROOT + "/" + id + ".arrow", "TABULAR_DATA", work, ordinal,
                GenerationOutputScope.WORK_UNIT, bytes, rows, "b".repeat(64), "", "version-" + id);
    }

    private static PublicationFixture publication(List<GenerationOutput> objects) {
        return publication(objects, ByteString.EMPTY);
    }

    private static PublicationFixture publication(List<GenerationOutput> objects, ByteString scope) {
        return publication(objects, scope, java.util.Map.of("cat.db.source", "5"));
    }

    private static PublicationFixture publication(List<GenerationOutput> objects, ByteString scope,
            java.util.Map<String, String> snapshots) {
        var type = Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)));
        var schema = NamedStruct.newBuilder().addAllNames(List.of("id", "label")).setStruct(type).build();
        return publication(objects, scope, snapshots, schema, List.of("id", "label"));
    }

    private static PublicationFixture publication(List<GenerationOutput> objects, ByteString scope,
            java.util.Map<String, String> snapshots, NamedStruct schema, List<String> columns) {
        return publication(objects, scope, snapshots, schema, columns, List.of());
    }

    private static PublicationFixture publication(List<GenerationOutput> objects, ByteString scope,
            java.util.Map<String, String> snapshots, NamedStruct schema, List<String> columns,
            List<org.pangrova.protocol.v2.ResultColumnLogicalType> logicalTypes) {
        String schemaSha = Sha256Digests.sha256Hex(schema.toByteArray());
        var key = new TrainingDatasetLifecycleStore.Key(new TrainingDatasetId("tenant", "cat", "db", "dataset"), 1);
        var source = new TrainingDatasetLifecycleStore.Source("cat.db.source", "5", "ICEBERG", "source-uuid",
                "s3://acceptance/source", "e".repeat(64));
        var def = new TrainingDatasetLifecycleStore.Definition(key, source, columns,
                Base64.getEncoder().encodeToString(schema.toByteArray()), schemaSha, NOW.plusSeconds(3600), "pin",
                TrainingDatasetReadStrategy.MATERIALIZED, "e".repeat(64));
        var intent = new TrainingDatasetLifecycleStore.Intent("trainer", DeferredAuthorizationScope.raw(
                new QualifiedTableName("cat", "db", "source"), Set.copyOf(columns),
                new QualifiedTableName("cat", "db", "dataset")));
        boolean oss = objects.get(0).exactRevision().filter(r -> r.provider() == StorageType.OSS).isPresent();
        var storage = ArtifactStorageAuthority.newBuilder()
                .setRootUri(oss ? "oss://acceptance/export/generation" : ROOT).setRequireS3Version(!oss)
                .setExactRevisionProvider(oss ? org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS
                        : org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_UNSPECIFIED)
                .setExactRevisionScopeSha256(scope)
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("cat").setConnectorProvider("iceberg")
                        .setCatalogIncarnationId("05333dd7-1303-4c53-9f31-12bb1043d01d").setCatalogRevision(1)
                        .setConfigurationFingerprint(ProtocolChecksums.sha256(ByteString.copyFromUtf8("configuration"))))
                .build();
        String artifact = "training-dataset/" + "d".repeat(64);
        var export = new TrainingDatasetLifecycleStore.Export(artifact, "generation", "job",
                Base64.getEncoder().encodeToString(storage.toByteArray()));
        var format = BuiltInCapabilityCatalog.tabularExportFormat();
        var identity = new TabularExportManifestCodec.Identity("tenant", artifact, GenerationOutputTypeIds.TABULAR_EXPORT,
                "generation", source.id(), source.snapshot(), GenerationExecutionKind.EXPORT,
                logicalTypes.isEmpty() ? GenerationDependencySet.sourceSnapshotsWithOutputSchema(snapshots, schemaSha)
                        : GenerationDependencySet.sourceSnapshotsWithTypedOutputSchema(snapshots, schemaSha,
                                java.util.HexFormat.of().formatHex(org.pangrova.protocol.type.TabularVectorSchemaContract
                                        .commitment(schema, logicalTypes).toByteArray())),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, format.getFormatId(), format.getMajorVersion(),
                format.getMinorVersion(), java.util.HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()), format.getWriterBuildId());
        var summary = TabularExportManifestCodec.summarize(identity, objects);
        var manifest = new GenerationManifest("tenant", "job", artifact, identity.artifactType(),
                "generation", source.id(), source.snapshot(), identity.executionKind(), identity.dependencySet(),
                identity.emptyPartitionPolicy(), identity.formatId(), identity.formatMajor(), identity.formatMinor(),
                identity.schemaSha256(), identity.writerBuildId(), summary.manifestUri(), summary.manifestSha256(),
                summary.objectCount(), summary.rowCount(), summary.totalBytes(), NOW);
        var version = new TrainingDatasetLifecycleStore.Version(def, TrainingDatasetState.PUBLISHED,
                TrainingDatasetPinState.PINNED, Optional.of(intent), Optional.of(export),
                Optional.of(new TrainingDatasetLifecycleStore.Published(summary.manifestSha256(), schemaSha,
                        summary.rowCount(), summary.objectCount(), summary.totalBytes(), NOW)));
        return new PublicationFixture(version, manifest, objects);
    }
}
