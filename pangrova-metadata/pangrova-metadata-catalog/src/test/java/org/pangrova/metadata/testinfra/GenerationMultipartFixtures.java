package org.pangrova.metadata.testinfra;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.protocol.v2.TabularOutputCohort;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/** Shared ordered terminal stage used by PostgreSQL and authenticated callback tests. */
public final class GenerationMultipartFixtures {
    private GenerationMultipartFixtures() {}

    private static final long BUDGET = 64L * 1024 * 1024;
    public static final GenerationJobKey KEY = new GenerationJobKey("multipart-tenant", "multipart-job");
    public static final String ROOT = "oss://test-bucket/native";
    private static final String SOURCE = "lake.raw.source";
    private static final String SNAPSHOT = "42";
    private static final String GENERATION = "g1";
    private static final String ARTIFACT = "training-dataset/" + "a".repeat(64);

    private static io.substrait.proto.NamedStruct schema() {
        return io.substrait.proto.NamedStruct.newBuilder().addNames("label")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().addTypes(
                        io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()))).build();
    }

    public static GenerationJob job(Instant now) {
        String schemaDigest = Sha256Digests.sha256Hex(schema().toByteArray());
        return new GenerationJob(KEY.tenantId(), KEY.jobId(), ARTIFACT, GenerationOutputTypeIds.TABULAR_EXPORT,
                GENERATION, SOURCE, SNAPSHOT, GenerationExecutionKind.EXPORT,
                GenerationDependencySet.sourceSnapshotWithOutputSchema(SOURCE, SNAPSHOT, schemaDigest),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, ROOT, "pangrova.tabular-export.arrow-stream",
                1, 0, schemaDigest, "native-fixture", "", "multipart-fixture", 1, 0,
                GenerationJobState.QUEUED, 0, now, now, now);
    }

    public static GenerationDispatchSpec specification(GenerationJob job) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogIncarnationId("catalog-instance").setCatalogRevision(1)
                .setConfigurationFingerprint(checksum("b".repeat(64)));
        var storage = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(ROOT)
                .setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                .setExactRevisionScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex("c".repeat(64))));
        var target = ArtifactWriteBinding.newBuilder().setArtifactId(ARTIFACT).setArtifactType(job.artifactType())
                .setGeneration(GENERATION).setSourceId(SOURCE).setSourceSnapshot(SNAPSHOT).setStagingUri(ROOT)
                .setFormat(ArtifactFormatRef.newBuilder().setFormatId(job.formatId()).setMajorVersion(1)
                        .setSchemaSha256(ByteString.copyFrom(HexFormat.of().parseHex(job.schemaSha256())))
                        .setWriterBuildId(job.writerBuildId()))
                .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT)
                .setEmptyPartitionPolicy(ArtifactEmptyPartitionPolicy.ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS)
                .setTabularOutputCohort(TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)
                .setStorageAuthority(storage).setTabularOutputSchema(schema())
                .setVerifiedMultipart(org.pangrova.protocol.v2.VerifiedMultipartWrite.newBuilder()
                        .setEncryption("AES256"))
                .setDependencySetChecksum(checksum(job.dependencySet().sha256()));
        job.dependencySet().dependencies().forEach(dep -> target.addDependencies(
                ArtifactDependency.newBuilder().setKind(dep.kind()).setId(dep.id()).setVersion(dep.version())));
        var bindings = OperatorBindingSet.newBuilder().addBindings(OperatorBinding.newBuilder()
                .setOutputArtifact(target).setResources(OperatorResourceRequirement.newBuilder()
                        .setObjectStoreReadBytes(BUDGET).setObjectStoreWriteBytes(BUDGET))).build().toByteArray();
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                new byte[]{1}, GenerationStageTemplate.of(bindings, List.of(), List.of()),
                List.of(), List.of(), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.RELATIONAL_EXPORT,
                List.of(stage), List.of(), List.of());
        var table = new QualifiedTableName("lake", "raw", "source");
        return new GenerationDispatchSpec(KEY.jobId(), graph, KEY.tenantId(), "multipart-principal",
                DeferredAuthorizationScope.raw(table, Set.of("label"), table), BUDGET, 1, BUDGET, 60_000);
    }

    public static Checksum checksum(String digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(digest))).build();
    }
}
