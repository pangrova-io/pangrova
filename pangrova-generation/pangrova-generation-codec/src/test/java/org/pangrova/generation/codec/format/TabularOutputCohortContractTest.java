package org.pangrova.generation.codec.format;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.TabularOutputCohort;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TabularOutputCohortContractTest {
    private static final String ROOT = "s3://bucket/training/generation";
    private static final String SHA = "a".repeat(64);

    @Test
    void multipartRequiresFrozenPolicyExactProviderAndMoreThanOnePart() {
        long part = org.pangrova.generation.api.execution.GenerationMultipart.PART_BYTES;
        var original = target();
        var scoped = original.toBuilder().setStorageAuthority(original.getStorageAuthority().toBuilder()
                .setExactRevisionScopeSha256(ByteString.copyFrom(new byte[32]))).build();
        var plain = TabularOutputCohortContract.fromBinding(scoped).orElseThrow();
        assertThatThrownBy(() -> plain.requireMultipartDraft(part + 1, part + 1, 2 * part))
                .hasMessageContaining("Multipart draft");
        var policy = org.pangrova.protocol.v2.VerifiedMultipartWrite.newBuilder()
                .setEncryption("AES256").setExpectedBucketOwner("123456789012").build();
        var opted = scoped.toBuilder().setVerifiedMultipart(policy).build();
        var cohort = TabularOutputCohortContract.fromBinding(opted).orElseThrow();
        assertThat(cohort.requiresMultipart(part)).isFalse();
        assertThat(cohort.requiresMultipart(part + 1)).isTrue();
        cohort.requireMultipartDraft(part + 1, part + 1, 2 * part);
        for (var invalid : List.of(original.toBuilder().setVerifiedMultipart(policy).build(),
                opted.toBuilder().clearTabularOutputCohort().build(),
                opted.toBuilder().setVerifiedMultipart(policy.toBuilder().clearExpectedBucketOwner()).build(),
                opted.toBuilder().setVerifiedMultipart(policy.toBuilder().setKmsKeyId("unexpected")).build())) {
            assertThatThrownBy(() -> TabularOutputCohortContract.fromBinding(invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void explicitOptInAcceptsOnlyCompleteDenseOrderedCohort() {
        var target = target();
        var contract = TabularOutputCohortContract.fromBinding(target).orElseThrow();
        var first = chunk(0, 3, "version-one");
        var second = chunk(1, 5, "version-two");
        contract.requireOutputs("page", List.of(first, second));
        assertThatThrownBy(() -> contract.requireOutputs("page", List.of(first, chunk(2, 1, "version-three"))))
                .hasMessageContaining("chunk shape");
        assertThatThrownBy(() -> contract.requireOutputs("page", List.of(second, first)))
                .hasMessageContaining("chunk shape");
        assertThatThrownBy(() -> contract.requireOutputs("page", List.of(first, chunk(1, 0, "version-two"))))
                .hasMessageContaining("chunk shape");
        contract.requireOutputs("page", List.of(chunk(0, 0, "version-one")));
        assertThat(TabularOutputCohortContract.fromBinding(target.toBuilder().clearTabularOutputCohort().build()))
                .isEmpty();
        assertThatThrownBy(() -> TabularOutputCohortContract.fromBinding(target.toBuilder()
                .setArtifactId("feature-view/other").build())).hasMessageContaining("Unsupported");
    }

    @Test
    void orderedCohortAcceptsCompleteCommittedMultiSourceVector() {
        var target = target();
        var dependencies = org.pangrova.generation.api.dependency.GenerationDependencySet
                .sourceSnapshotsWithOutputSchema(java.util.Map.of(
                        target.getSourceId(), target.getSourceSnapshot(), "lake.raw.other", "17"),
                        Sha256Digests.sha256Hex(target.getTabularOutputSchema().toByteArray()));
        var vector = target.toBuilder().clearDependencies()
                .setDependencySetChecksum(sha256(HexFormat.of().parseHex(dependencies.sha256())));
        dependencies.dependencies().forEach(dependency -> vector.addDependencies(
                org.pangrova.protocol.v2.ArtifactDependency.newBuilder().setKind(dependency.kind())
                        .setId(dependency.id()).setVersion(dependency.version())));
        var contract = TabularOutputCohortContract.fromBinding(vector.build()).orElseThrow();
        contract.requireOutputs("page", List.of(chunk(0, 2, "version-one"), chunk(1, 3, "version-two")));
        assertThat(dependencies.tabularInputs().orElseThrow().snapshots())
                .containsExactlyInAnyOrderEntriesOf(java.util.Map.of("lake.raw.source", "42", "lake.raw.other", "17"));
    }

    @Test
    void rejectsBadStorageReceiptAndOversizedOutputsEvenForSingleton() {
        var contract = TabularOutputCohortContract.fromBinding(target()).orElseThrow();
        assertThatThrownBy(() -> contract.requireOutputs("page", List.of(chunk(0, 3, ""))))
                .hasMessageContaining("storage receipt");
        var escaped = new GenerationOutput("object", ROOT + "/../other", "TABULAR_DATA", "page", 0,
                GenerationOutputScope.WORK_UNIT, 1, 3, SHA, "", "version-one");
        assertThatThrownBy(() -> contract.requireOutputs("page", List.of(escaped)))
                .hasMessageContaining("ambiguous");
        var oversized = new GenerationOutput("object", ROOT + "/object", "TABULAR_DATA", "page", 0,
                GenerationOutputScope.WORK_UNIT, TabularOutputCohortContract.MAX_CHUNK_BYTES + 1,
                3, SHA, "", "version-one");
        assertThatThrownBy(() -> contract.requireOutputs("page", List.of(oversized)))
                .hasMessageContaining("chunk shape");
        assertThatThrownBy(() -> contract.requireWriteBudget(List.of(chunk(0, 3, "version-one")), 1))
                .hasMessageContaining("write/spill budget");
        assertThatThrownBy(() -> TabularOutputCohortContract.requireReportBytes(
                TabularOutputCohortContract.MAX_PAGE_REPORT_BYTES + 1)).hasMessageContaining("metadata budget");
    }

    @Test
    void requiresExactPhysicalSchemaProofIndependentlyOfFormatSignature() {
        var target = target();
        var contract = TabularOutputCohortContract.fromBinding(target).orElseThrow();
        var report = org.pangrova.protocol.v2.ArtifactWorkReport.newBuilder()
                .setTabularOutputSchemaSha256(ByteString.copyFrom(org.pangrova.common.crypto.Sha256Digests.sha256()
                        .digest(target.getTabularOutputSchema().toByteArray()))).build();
        contract.requireReportSchema(report);
        assertThatThrownBy(() -> contract.requireReportSchema(report.toBuilder()
                .clearTabularOutputSchemaSha256().build())).hasMessageContaining("physical schema");
        assertThatThrownBy(() -> TabularOutputCohortContract.fromBinding(target.toBuilder()
                .setTabularOutputSchema(target.getTabularOutputSchema().toBuilder().setNames(0, "wrong")).build()))
                .hasMessageContaining("schema");
    }

    @Test
    void typedOutputDependencyAndNativeReportCannotBeOmittedOrBorrowedFromAnotherDimension() {
        var logical = org.pangrova.protocol.type.VectorLogicalType.create(7);
        var typed = org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder()
                .setColumnIndex(0).setLogicalType(logical).build();
        var schema = target().getTabularOutputSchema().toBuilder().setStruct(
                target().getTabularOutputSchema().getStruct().toBuilder().setTypes(0, logical.getSubstraitType()))
                .build();
        var digest = org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(schema, List.of(typed));
        String physical = Sha256Digests.sha256Hex(schema.toByteArray());
        var original = target().toBuilder().setTabularOutputSchema(schema).addTabularOutputLogicalTypes(typed);
        var dependencies = org.pangrova.generation.api.dependency.GenerationDependencySet
                .sourceSnapshotsWithTypedOutputSchema(java.util.Map.of("lake.raw.source", "42"), physical,
                        HexFormat.of().formatHex(digest.toByteArray()));
        assertThat(dependencies.hasOutputSchema("lake.raw.source", "42", physical)).isFalse();
        original.clearDependencies().setDependencySetChecksum(Checksum.newBuilder()
                .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(dependencies.sha256()))));
        dependencies.dependencies().forEach(dep -> original.addDependencies(
                org.pangrova.protocol.v2.ArtifactDependency.newBuilder().setKind(dep.kind())
                        .setId(dep.id()).setVersion(dep.version())));
        var contract = TabularOutputCohortContract.fromBinding(original.build()).orElseThrow();
        var report = org.pangrova.protocol.v2.ArtifactWorkReport.newBuilder()
                .setTabularOutputSchemaSha256(ByteString.copyFrom(HexFormat.of().parseHex(physical)))
                .setTabularOutputLogicalTypesSha256(digest).build();
        contract.requireReportSchema(report);
        assertThatThrownBy(() -> contract.requireReportSchema(report.toBuilder()
                .clearTabularOutputLogicalTypesSha256().build())).hasMessageContaining("VECTOR logical schema");
        assertThatThrownBy(() -> contract.requireReportSchema(report.toBuilder()
                .setTabularOutputLogicalTypesSha256(ByteString.copyFrom(new byte[32])).build()))
                .hasMessageContaining("VECTOR logical schema");
        assertThatThrownBy(() -> TabularOutputCohortContract.fromBinding(original.clone()
                .setTabularOutputLogicalTypes(0, typed.toBuilder().setLogicalType(
                        org.pangrova.protocol.type.VectorLogicalType.create(8)).build()).build()))
                .hasMessageContaining("VECTOR logical schema dependency");
        assertThatThrownBy(() -> TabularOutputCohortContract.fromBinding(original.clone()
                .clearTabularOutputLogicalTypes().build())).hasMessageContaining("VECTOR logical schema dependency");
    }

    @Test
    void retainsOriginalTypedReceiptAndReplaysLegacyProjectionForTheSameCohort() {
        var frozen = target().toBuilder();
        frozen.getStorageAuthorityBuilder().setExactRevisionScopeSha256(
                ByteString.copyFrom(HexFormat.of().parseHex(SHA)));
        var target = frozen.build();
        var contract = TabularOutputCohortContract.fromBinding(target).orElseThrow();
        var legacy = chunk(0, 3, "version-one");
        var original = new ExactObjectRevision(StorageType.S3, SHA, "training/generation/obj-0", "version-one", 7);
        var persisted = legacy.withExactRevision(original);
        var owner = new GenerationExecutionOwner("owner", "instance", 5);
        var identity = new GenerationArtifactReportEvidence.Identity("job", "page", "generation",
                target.getSourceId(), target.getSourceSnapshot(), 8, 7, owner);
        for (boolean typed : List.of(false, true)) {
            var object = ArtifactObject.newBuilder().setObjectId(legacy.objectId()).setOpaqueUri(legacy.opaqueUri())
                    .setObjectRole(legacy.objectRole()).setSourceObjectId(legacy.sourceObjectId())
                    .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT).setRowCount(legacy.rowCount())
                    .setSizeBytes(legacy.sizeBytes()).setS3VersionId(legacy.s3VersionId())
                    .setChecksum(sha256(HexFormat.of().parseHex(SHA)));
            if (typed) object.setExactRevision(ObjectRevisionCodec.encode(original));
            var work = ArtifactWorkReport.newBuilder().setJobId("job").setPageId("page").setStagingGeneration("generation")
                    .setSourceId(target.getSourceId()).setSourceSnapshot(target.getSourceSnapshot()).setFencingToken(8)
                    .setTabularOutputSchemaSha256(ByteString.copyFrom(Sha256Digests.sha256()
                            .digest(target.getTabularOutputSchema().toByteArray()))).addOutputs(object);
            work.getUsageBuilder().setSpillBytes(7).setObjectStoreWriteBytes(7);
            work.setReportChecksum(sha256(Sha256Digests.sha256().digest(work.build().toByteArray())));
            byte[] bytes = TaskReport.newBuilder().setState(TaskState.TASK_STATE_FINISHED)
                    .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId("job").setStageId(3).setPartitionId(2)
                            .setAttemptId(1).setFencingToken(8).setControlEpoch(7)
                            .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                                    .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken())))
                    .setArtifactWork(work).build().toByteArray();
            String digest = Sha256Digests.sha256Hex(bytes);
            assertThat(GenerationArtifactReportEvidence.verifyOrderedReport(bytes, digest, identity,
                    target.getStorageAuthority().toByteArray()).outputs()).containsExactly(typed ? persisted : legacy);
            assertThat(contract.admitReportEvidence(bytes, digest, identity, List.of(typed ? persisted : legacy)))
                    .containsExactly(persisted);
            contract.requireReportEvidence(bytes, digest, identity, List.of(persisted));
        }
    }

    @Test
    void qualifiedOssCohortReplaysOriginalTypedReceiptWithoutS3Projection() {
        String root = "oss://bucket/training/generation";
        var frozen = target().toBuilder().setStagingUri(root);
        frozen.getStorageAuthorityBuilder().setRootUri(root).setRequireS3Version(false)
                .setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                .setExactRevisionScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(SHA)));
        var target = frozen.build();
        var authority = target.getStorageAuthority();
        assertThat(ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority)).contains(StorageType.OSS);
        // Existing public Worker/reader validators remain the already-qualified S3/local contract.
        assertThatThrownBy(() -> ArtifactStorageAuthorityContract.validate(authority))
                .hasMessageContaining("exact authorized catalog");
        var contract = TabularOutputCohortContract.fromBinding(target).orElseThrow();
        var receipt = new ExactObjectRevision(StorageType.OSS, SHA, "training/generation/obj-0", "oss-original", 7);
        var projected = new GenerationOutput("obj-0", root + "/obj-0", "TABULAR_DATA", "page", 0,
                GenerationOutputScope.WORK_UNIT, 7, 3, SHA, "", "", java.util.Optional.of(receipt));
        contract.requireOutputs("page", List.of(projected));
        TabularOutputCohortContract.requirePersistedRevision(authority, projected);
        TabularOutputCohortContract.requireStoredRevision(authority.toByteArray(), projected);
        var object = ArtifactObject.newBuilder().setObjectId(projected.objectId()).setOpaqueUri(projected.opaqueUri())
                .setObjectRole(projected.objectRole()).setSourceObjectId(projected.sourceObjectId())
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT).setRowCount(projected.rowCount())
                .setSizeBytes(projected.sizeBytes()).setExactRevision(ObjectRevisionCodec.encode(receipt))
                .setChecksum(sha256(HexFormat.of().parseHex(SHA)));
        var owner = new GenerationExecutionOwner("owner", "instance", 5);
        var identity = new GenerationArtifactReportEvidence.Identity("job", "page", "generation",
                target.getSourceId(), target.getSourceSnapshot(), 8, 7, owner);
        var work = ArtifactWorkReport.newBuilder().setJobId("job").setPageId("page").setStagingGeneration("generation")
                .setSourceId(target.getSourceId()).setSourceSnapshot(target.getSourceSnapshot()).setFencingToken(8)
                .setTabularOutputSchemaSha256(ByteString.copyFrom(Sha256Digests.sha256()
                        .digest(target.getTabularOutputSchema().toByteArray()))).addOutputs(object);
        work.getUsageBuilder().setSpillBytes(7).setObjectStoreWriteBytes(7);
        work.setReportChecksum(sha256(Sha256Digests.sha256().digest(work.build().toByteArray())));
        byte[] bytes = TaskReport.newBuilder().setState(TaskState.TASK_STATE_FINISHED)
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId("job").setStageId(3).setPartitionId(2)
                        .setAttemptId(1).setFencingToken(8).setControlEpoch(7)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken())))
                .setArtifactWork(work).build().toByteArray();
        String digest = Sha256Digests.sha256Hex(bytes);
        assertThat(GenerationArtifactReportEvidence.verifyOrderedReport(bytes, digest, identity,
                authority.toByteArray()).outputs()).containsExactly(projected);
        assertThat(contract.admitReportEvidence(bytes, digest, identity, List.of(projected)))
                .containsExactly(projected);
        contract.requireReportEvidence(bytes, digest, identity, List.of(projected));
    }

    private static Checksum sha256(byte[] digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest)).build();
    }

    private static ArtifactWriteBinding target() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogIncarnationId("catalog-instance").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32])));
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("label")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().addTypes(
                        io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder())))
                .build();
        var dependencies = org.pangrova.generation.api.dependency.GenerationDependencySet.sourceSnapshotWithOutputSchema(
                "lake.raw.source", "42", org.pangrova.common.crypto.Sha256Digests.sha256Hex(schema.toByteArray()));
        var target = ArtifactWriteBinding.newBuilder().setArtifactId("training-dataset/" + SHA)
                .setArtifactType("TABULAR_EXPORT").setStagingUri(ROOT).setSourceId("lake.raw.source").setSourceSnapshot("42")
                .setTabularOutputSchema(schema).setDependencySetChecksum(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(ByteString.copyFrom(
                                java.util.HexFormat.of().parseHex(dependencies.sha256()))))
                .setFormat(ArtifactFormatRef.newBuilder().setFormatId("pangrova.tabular-export.arrow-stream"))
                .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT)
                .setEmptyPartitionPolicy(ArtifactEmptyPartitionPolicy.ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS)
                .setStorageAuthority(ArtifactStorageAuthority.newBuilder().setCatalog(catalog)
                        .setRootUri(ROOT).setRequireS3Version(true))
                .setTabularOutputCohort(TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1);
        dependencies.dependencies().forEach(dependency -> target.addDependencies(
                org.pangrova.protocol.v2.ArtifactDependency.newBuilder().setKind(dependency.kind())
                        .setId(dependency.id()).setVersion(dependency.version())));
        return target.build();
    }

    private static GenerationOutput chunk(int ordinal, long rows, String version) {
        return new GenerationOutput("obj-" + ordinal, ROOT + "/obj-" + ordinal, "TABULAR_DATA",
                "page", ordinal, GenerationOutputScope.WORK_UNIT, 7, rows, SHA, "", version);
    }
}
