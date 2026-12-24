package org.pangrova.protocol.substrait;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TrainingReadDetail;
import org.pangrova.protocol.v2.TrainingReadObjectRange;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingReadContractTest {
    private static final Type I64 = Type.newBuilder().setI64(Type.I64.newBuilder()
            .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
    private static final Type STRING = Type.newBuilder().setString(Type.String.newBuilder()
            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();

    private static NamedStruct schema(List<String> names, List<Type> types) {
        return NamedStruct.newBuilder().addAllNames(names).setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addAllTypes(types)).build();
    }

    private static TrainingReadObjectRange object(String id, long rows, long start, long stop) {
        var checksum = Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(new byte[32]));
        return TrainingReadObjectRange.newBuilder().setObject(ArtifactObject.newBuilder()
                .setObjectId(id).setSourceObjectId("work-" + id).setOpaqueUri("file:///artifact/" + id)
                .setSizeBytes(100).setChecksum(checksum).setObjectRole("TABULAR_DATA")
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT).setRowCount(rows))
                .setStartRow(start).setStopRow(stop).build();
    }

    private static TrainingReadDetail range() {
        var source = schema(List.of("id", "label"), List.of(I64, STRING));
        var projected = schema(List.of("label", "id"), List.of(STRING, I64));
        return TrainingReadDetail.newBuilder().setReadId("read").setPlanNodeId("node").setGeneration("g1")
                .setManifestSha256(ByteString.copyFrom(new byte[32]))
                .setSchemaSha256(ProtocolChecksums.sha256(source.toByteString()).getDigest())
                .setSourceSchema(source).setOutputSchema(projected).addAllProjection(List.of("label", "id"))
                .setSplitRowCount(10).setRangeStart(2).setRangeStop(8)
                .addObjectRanges(object("a", 5, 2, 5)).addObjectRanges(object("b", 5, 0, 3))
                .setFormat(BuiltInCapabilityCatalog.tabularExportFormat()).build();
    }

    @Test
    void typedSourceCannotInferDimensionFromListOrChangeItsCommitment() {
        var vector = org.pangrova.protocol.type.VectorLogicalType.create(7);
        var typed = org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder()
                .setColumnIndex(1).setLogicalType(vector).build();
        var source = schema(List.of("id", "embedding"), List.of(I64, vector.getSubstraitType()));
        var projection = schema(List.of("embedding", "id"), List.of(vector.getSubstraitType(), I64));
        var digest = org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(source, List.of(typed));
        var actual = range().toBuilder().setSourceSchema(source)
                .setSchemaSha256(ProtocolChecksums.sha256(source.toByteString()).getDigest())
                .setOutputSchema(projection).clearProjection().addAllProjection(List.of("embedding", "id"))
                .addSourceLogicalTypes(typed).setSourceLogicalTypesSha256(digest).build();
        assertThat(TrainingReadContract.validate(actual)).isEqualTo(projection);
        assertThatThrownBy(() -> TrainingReadContract.validate(actual.toBuilder()
                .clearSourceLogicalTypesSha256().build())).hasMessageContaining("logical schema");
        assertThatThrownBy(() -> TrainingReadContract.validate(actual.toBuilder()
                .setSourceLogicalTypes(0, typed.toBuilder().setLogicalType(
                        org.pangrova.protocol.type.VectorLogicalType.create(8)).build()).build()))
                .hasMessageContaining("logical schema");
        assertThatThrownBy(() -> TrainingReadContract.validate(actual.toBuilder()
                .clearSourceLogicalTypes().build())).hasMessageContaining("logical schema");
        assertThat(TrainingReadContract.validate(range())).isEqualTo(range().getOutputSchema());
    }

    @Test
    void describesExactManifestProjectionAndOrderedObjectRanges() {
        var read = range();
        assertThat(TrainingReadContract.validate(read)).isEqualTo(read.getOutputSchema());
        assertThat(TrainingReadContract.objectBytes(read)).isEqualTo(200);
        var leaf = Rel.newBuilder().setExtensionLeaf(ExtensionLeafRel.newBuilder().setDetail(Any.pack(
                RelationDetailEnvelope.newBuilder().setSchemaVersion(1).setTrainingRead(read).build()))).build();
        assertThat(SubstraitRelationLayout.rootSchema(RelRoot.newBuilder().setInput(leaf)
                .addAllNames(read.getOutputSchema().getNamesList()).build())).isEqualTo(read.getOutputSchema());
    }

    @Test
    void rejectsWrongDigestGapDuplicateAndProjectionDrift() {
        var read = range();
        assertThatThrownBy(() -> TrainingReadContract.validate(read.toBuilder()
                .setSchemaSha256(ByteString.copyFrom(new byte[32])).build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingReadContract.validate(read.toBuilder().setObjectRanges(1,
                object("b", 5, 1, 4)).build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingReadContract.validate(read.toBuilder().setObjectRanges(1,
                object("a", 5, 0, 3)).build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingReadContract.validate(read.toBuilder().setProjection(0, "id")
                .build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingReadContract.validate(read.toBuilder().setRangeStop(9)
                .build())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void allowsConsecutiveChunksWithinTheSameWorkUnitButRejectsOrdinalGaps() {
        var read = range().toBuilder();
        read.getObjectRangesBuilder(0).getObjectBuilder().setSourceObjectId("work-a").setOrdinal(4);
        read.getObjectRangesBuilder(1).getObjectBuilder().setSourceObjectId("work-a").setOrdinal(5);
        var contiguous = read.build();
        assertThat(TrainingReadContract.validate(contiguous)).isEqualTo(contiguous.getOutputSchema());
        read.getObjectRangesBuilder(1).getObjectBuilder().setOrdinal(6);
        assertThatThrownBy(() -> TrainingReadContract.validate(read.build()))
                .isInstanceOf(IllegalArgumentException.class);
        read.getObjectRangesBuilder(1).getObjectBuilder().setSourceObjectId("work-b").setOrdinal(1);
        assertThatThrownBy(() -> TrainingReadContract.validate(read.build()))
                .isInstanceOf(IllegalArgumentException.class);
        read.getObjectRangesBuilder(1).getObjectBuilder().setOrdinal(0);
        assertThat(TrainingReadContract.validate(read.build())).isEqualTo(read.getOutputSchema());
    }

    @Test
    void requiresExactVersionAndGenerationRootForScopedS3Objects() {
        var read = range().toBuilder().setStorageAuthority(
                org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder()
                        .setCatalog(org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                                .setCatalogName("lake").setConnectorProvider("lance").setCatalogIncarnationId("deployment")
                                .setCatalogRevision(1).setConfigurationFingerprint(ProtocolChecksums.sha256(ByteString.EMPTY)))
                        .setRootUri("s3://bucket/generation/1").setRequireS3Version(true));
        for (int i = 0; i < read.getObjectRangesCount(); i++) {
            var item = read.getObjectRangesBuilder(i);
            item.getObjectBuilder().setOpaqueUri("s3://bucket/generation/1/" + i)
                    .setS3VersionId("version-" + i);
        }
        var versioned = read.build();
        assertThat(TrainingReadContract.validate(versioned)).isEqualTo(versioned.getOutputSchema());
        for (String invalid : List.of("", "null", " ", "v".repeat(1025))) {
            var malformed = versioned.toBuilder();
            malformed.getObjectRangesBuilder(0).getObjectBuilder().setS3VersionId(invalid);
            assertThatThrownBy(() -> TrainingReadContract.validate(malformed.build()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var escaped = versioned.toBuilder();
        escaped.getObjectRangesBuilder(0).getObjectBuilder().setOpaqueUri("s3://bucket/generation/10/other");
        assertThatThrownBy(() -> TrainingReadContract.validate(escaped.build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingReadContract.validate(versioned.toBuilder().clearStorageAuthority().build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void qualifiesExactOssReadProjectionWithoutChangingOrdinaryAdmission() {
        var provider = org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS;
        var scope = ByteString.copyFrom(new byte[32]);
        var read = range().toBuilder().setStorageAuthority(
                org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder()
                        .setCatalog(org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                                .setCatalogName("lake").setConnectorProvider("iceberg")
                                .setCatalogIncarnationId("deployment").setCatalogRevision(1)
                                .setConfigurationFingerprint(ProtocolChecksums.sha256(ByteString.EMPTY)))
                        .setRootUri("oss://bucket/generation/1").setExactRevisionProvider(provider)
                        .setExactRevisionScopeSha256(scope));
        for (int i = 0; i < read.getObjectRangesCount(); i++) {
            var object = read.getObjectRangesBuilder(i).getObjectBuilder();
            object.setOpaqueUri("oss://bucket/generation/1/" + i)
                    .setExactRevision(org.pangrova.protocol.v2.ExactObjectRevisionRef.newBuilder()
                            .setProvider(provider).setScopeSha256(scope).setObjectKey("generation/1/" + i)
                            .setVersionId("original-" + i).setSizeBytes(object.getSizeBytes()));
        }
        var candidate = read.build();
        assertThat(TrainingReadContract.validateQualifiedCandidate(candidate)).isEqualTo(candidate.getOutputSchema());
        assertThat(TrainingReadContract.objectBytes(candidate)).isEqualTo(200);
        assertThatThrownBy(() -> TrainingReadContract.validate(candidate)).isInstanceOf(IllegalArgumentException.class);
        var leaf = Rel.newBuilder().setExtensionLeaf(ExtensionLeafRel.newBuilder().setDetail(Any.pack(
                RelationDetailEnvelope.newBuilder().setSchemaVersion(1).setTrainingRead(candidate).build()))).build();
        assertThat(SubstraitRelationLayout.rootSchema(RelRoot.newBuilder().setInput(leaf)
                .addAllNames(candidate.getOutputSchema().getNamesList()).build()))
                .isEqualTo(candidate.getOutputSchema());
    }

    @Test
    void admitsZeroRowSchemaBearingObjectWithoutInventingRows() {
        var read = range().toBuilder().setSplitRowCount(0).setRangeStart(0).setRangeStop(0)
                .clearObjectRanges().addObjectRanges(object("empty", 0, 0, 0)).build();
        assertThat(TrainingReadContract.validate(read)).isEqualTo(read.getOutputSchema());
        assertThatThrownBy(() -> TrainingReadContract.validate(read.toBuilder().clearObjectRanges().build()))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
