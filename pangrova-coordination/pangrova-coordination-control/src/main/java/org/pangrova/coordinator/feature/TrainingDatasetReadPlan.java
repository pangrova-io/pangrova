package org.pangrova.coordinator.feature;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.substrait.TrainingReadContract;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TrainingReadDetail;
import org.pangrova.protocol.v2.TrainingReadObjectRange;

import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import org.pangrova.coordinator.feature.enums.MaterializedReadAdmission;

/** Builds one Native leaf from a revalidated immutable export, never from caller-supplied paths. */
final class TrainingDatasetReadPlan {
    // The export writer bounds each immutable object to 64 MiB; the scheduler
    // admits only Workers with at least that much per-task object-read capacity.
    // Count full object bytes, even when a requested page selects only some rows.
    static final long MAX_PAGE_OBJECT_BYTES = 64L * 1024 * 1024;
    static final int MAX_PAGE_OBJECTS = TrainingDatasetLifecycleStore.MAX_INDEX_PAGE_OBJECTS;

    private TrainingDatasetReadPlan() { }

    record ReadPlan(byte[] bytes, long objectBytes,
            List<org.pangrova.protocol.v2.ResultColumnLogicalType> projectedLogicalTypes) {
        ReadPlan {
            bytes = bytes.clone();
            projectedLogicalTypes = List.copyOf(projectedLogicalTypes);
        }

        @Override
        public byte[] bytes() {
            return bytes.clone();
        }

        @Override
        public List<org.pangrova.protocol.v2.ResultColumnLogicalType> projectedLogicalTypes() {
            return List.copyOf(projectedLogicalTypes);
        }
    }

    /** A discovery page is derived from the same immutable metadata as the admitted read. */
    static TabularExportManifestCodec.Page nextPage(TrainingDatasetStatementService.PublishedPage publication,
            long start, long stop, List<String> columns) {
        validateRange(publication, start, stop);
        sourceSchema(publication);
        projectionIndices(publication.version().definition().columns(), columns);
        return verifiedPage(publication, start, stop);
    }

    static ReadPlan create(TrainingDatasetStatementService.PublishedPage publication,
            String readId, long start, long stop, List<String> columns) {
        return create(publication, readId, start, stop, columns,
                MaterializedReadAdmission.ORDINARY);
    }

    static ReadPlan create(TrainingDatasetStatementService.PublishedPage publication,
            String readId, long start, long stop, List<String> columns,
            MaterializedReadAdmission admission) {
        var manifest = publication.manifest();
        validateRange(publication, start, stop);
        var source = sourceSchema(publication);
        var output = SubstraitRelationLayout.projectSchema(source,
                projectionIndices(publication.version().definition().columns(), columns));
        var page = verifiedPage(publication, start, stop);
        if (page.stop() != stop) {
            throw new IllegalArgumentException("Training range exceeds the page limit; discover its next page first");
        }
        var ranges = publication.page().ranges();
        if (ranges.size() != page.objectCount()) {
            throw new IllegalStateException("Training page differs from verified object ranges");
        }
        var read = TrainingReadDetail.newBuilder()
                .setPlanNodeId("training-read").setReadId(readId).setGeneration(manifest.generation())
                .setManifestSha256(digest(manifest.manifestSha256()))
                .setSchemaSha256(digest(publication.version().published().orElseThrow().schemaSha256()))
                .setSourceSchema(source).setOutputSchema(output).addAllProjection(columns)
                .setSplitRowCount(manifest.rowCount()).setRangeStart(start).setRangeStop(stop)
                .setFormat(BuiltInCapabilityCatalog.tabularExportFormat())
                .setStorageAuthority(storageAuthority(publication));
        boolean candidate = admission == MaterializedReadAdmission.QUALIFICATION;
        boolean oss = org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.isOssCandidate(
                read.getStorageAuthority());
        boolean publicTypedOss = !candidate && oss && !publication.typedOssWorkers().isEmpty()
                && !publication.logicalTypes().isEmpty() && publication.qualifiedNativeInventory().isPresent();
        if (oss && !publicTypedOss && (!candidate || !publication.version().definition()
                .privateMaterializedVector(publication.sourceSnapshots().size()))) {
            throw new IllegalArgumentException("OSS materialized Dataset requires private retained qualification");
        }
        for (var range : ranges) {
            org.pangrova.generation.codec.format.TabularOutputCohortContract.requirePersistedRevision(
                    read.getStorageAuthority(), range.output());
            read.addObjectRanges(TrainingReadObjectRange.newBuilder().setObject(object(range.output(), oss))
                    .setStartRow(range.start()).setStopRow(range.stop()));
        }
        var types = publication.logicalTypes();
        read.addAllSourceLogicalTypes(types).setSourceLogicalTypesSha256(
                org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(source, types));
        var detail = read.build();
        var validatedOutput = candidate || publicTypedOss ? TrainingReadContract.validateQualifiedCandidate(detail)
                : TrainingReadContract.validate(detail);
        if (TrainingReadContract.objectBytes(detail) != page.fullObjectBytes()) {
            throw new IllegalStateException("Training page bytes differ from verified object ranges");
        }
        var envelope = RelationDetailEnvelope.newBuilder().setSchemaVersion(1).setTrainingRead(detail).build();
        var leaf = Rel.newBuilder().setExtensionLeaf(ExtensionLeafRel.newBuilder()
                .setDetail(Any.pack(envelope)));
        var plan = Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                        .setInput(leaf).addAllNames(validatedOutput.getNamesList()))).build();
        return new ReadPlan(plan.toByteArray(), page.fullObjectBytes(),
                org.pangrova.protocol.type.TabularVectorSchemaContract.project(source, types, columns));
    }

    private static TabularExportManifestCodec.Page verifiedPage(
            TrainingDatasetStatementService.PublishedPage publication, long start, long stop) {
        var page = publication.page();
        long rows = page.ranges().stream().mapToLong(range -> range.stop() - range.start())
                .reduce(0L, Math::addExact);
        if (page.stop() > stop || page.stop() <= start || rows != page.stop() - start
                || page.ranges().size() > MAX_PAGE_OBJECTS || page.fullObjectBytes() > MAX_PAGE_OBJECT_BYTES) {
            throw new IllegalStateException("Training range differs from bounded indexed page");
        }
        return new TabularExportManifestCodec.Page(page.stop(), page.fullObjectBytes(), page.ranges().size());
    }

    private static void validateRange(TrainingDatasetStatementService.PublishedPage publication,
            long start, long stop) {
        if (start < 0 || start >= stop || stop > publication.manifest().rowCount()) {
            throw new IllegalArgumentException("Requested training range is outside published rows");
        }
    }

    private static ArtifactStorageAuthority storageAuthority(
            TrainingDatasetStatementService.PublishedPage publication) {
        try {
            return ArtifactStorageAuthority.parseFrom(Base64.getDecoder().decode(
                    publication.version().export().orElseThrow().storageAuthorityBase64()));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Published training storage authority cannot be decoded", malformed);
        }
    }

    private static NamedStruct sourceSchema(TrainingDatasetStatementService.PublishedPage publication) {
        try {
            var source = NamedStruct.parseFrom(Base64.getDecoder().decode(
                    publication.version().definition().outputSchemaBase64()));
            String schemaSha256 = Sha256Digests.sha256Hex(source.toByteArray());
            if (!SubstraitRelationLayout.topLevelNames(source).equals(publication.version().definition().columns())
                    || !Sha256Digests.equalSha256(schemaSha256,
                            publication.version().definition().outputSchemaSha256())
                    || !Sha256Digests.equalSha256(schemaSha256,
                            publication.version().published().orElseThrow().schemaSha256())) {
                throw new IllegalArgumentException(
                        "Training read differs from its retained source vector or output schema");
            }
            try {
                org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.requireDependency(source,
                        publication.logicalTypes(), publication.sourceSnapshots(), schemaSha256,
                        publication.manifest().dependencySet());
            } catch (IllegalArgumentException mismatch) {
                throw new IllegalArgumentException(
                        "Training read differs from its retained source vector or output schema", mismatch);
            }
            return source;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Published training schema cannot be decoded", malformed);
        }
    }

    private static List<Integer> projectionIndices(List<String> sourceColumns, List<String> columns) {
        if (columns == null || columns.isEmpty()) {
            throw new IllegalArgumentException("Training projection must contain unique source columns");
        }
        var ordinals = new HashMap<String, Integer>();
        for (int index = 0; index < sourceColumns.size(); index++) {
            ordinals.put(sourceColumns.get(index), index);
        }
        var indices = new ArrayList<Integer>(columns.size());
        for (String column : columns) {
            Integer ordinal = ordinals.remove(column);
            if (ordinal == null) {
                throw new IllegalArgumentException("Unknown or repeated training projection column");
            }
            indices.add(ordinal);
        }
        return indices;
    }

    private static ArtifactObject object(GenerationOutput output, boolean oss) {
        var object = ArtifactObject.newBuilder().setObjectId(output.objectId()).setOpaqueUri(output.opaqueUri())
                .setObjectRole(output.objectRole()).setSourceObjectId(output.sourceObjectId())
                .setOrdinal(output.ordinal()).setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT)
                .setSizeBytes(output.sizeBytes()).setRowCount(output.rowCount())
                .setChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(digest(output.checksumSha256())))
                .setEncryptionKeyRef(output.encryptionKeyRef())
                .setS3VersionId(oss ? output.s3VersionId() : output.wireS3VersionId());
        output.exactRevision().ifPresent(revision -> object.setExactRevision(ObjectRevisionCodec.encode(revision)));
        return object.build();
    }

    private static ByteString digest(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }
}
