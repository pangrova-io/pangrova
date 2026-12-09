package org.pangrova.metadata.generation.jdbc;

import com.google.protobuf.ByteString;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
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
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.GenerationExecutionFixtures;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal.Completion;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal.Draft;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal.Part;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal.Phase;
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
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Positive ordered receipt persistence; the metadata fixture is not a Native provider qualification. */
class PostgresGenerationMultipartJournalTest {
    private static final long PART = GenerationMultipartJournal.PART_BYTES;
    private static final long SIZE = PART + 137;
    private static final long BUDGET = 64L * 1024 * 1024;
    private static final GenerationJobKey KEY = new GenerationJobKey("multipart-tenant", "multipart-job");
    private static final String ROOT = "oss://test-bucket/native";
    private static final String SOURCE = "lake.raw.source";
    private static final String SNAPSHOT = "42";
    private static final String GENERATION = "g1";
    private static final String ARTIFACT = "training-dataset/" + "a".repeat(64);

    @Test
    void persistsOriginalMultipartMetadataAcrossRepositoryReopen() throws Exception {
        DataSource source = SharedPostgresContainer.isolatedDataSource("generation_multipart");
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        verify(source, new Receipts() {
            @Override public String initiate(String target) { return "fixture-original-upload"; }
            @Override public Part upload(String target, String upload, int number, long size) {
                return new Part(number, size, "fixture-part-" + number);
            }
            @Override public Completion complete(String target, String upload, List<Part> parts) {
                return new Completion("fixture-version", "fixture-final-etag");
            }
            @Override public void abort(String target, String upload) { }
        });
    }

    /** Local component qualification can supply actual original SDK responses instead of metadata fixtures. */
    interface Receipts {
        String initiate(String target) throws Exception;
        Part upload(String target, String upload, int number, long size) throws Exception;
        Completion complete(String target, String upload, List<Part> parts) throws Exception;
        void abort(String target, String upload) throws Exception;
    }

    static void verify(DataSource source, Receipts provider) throws Exception {
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var stores = GenerationAuthorityFixtures.artifacts();
        var job = job(now);
        var spec = specification(job);
        GenerationAuthorityFixtures.provision(source, KEY.tenantId(), spec.principal(), spec.authorizationScope());
        var builds = stores.builds(source);
        builds.createJob(job, spec, List.of(new GenerationPage(KEY.jobId(), "page-0", 0, 0, 0,
                GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3)));
        var anchor = new GenerationExecutionFixtures(source).takeOwnership(KEY.tenantId(), KEY.jobId(), "coordinator", 1);
        var lease = builds.claimNextPage(KEY.tenantId(), KEY.jobId(), anchor, 1, Duration.ofMinutes(5), now)
                .orElseThrow();
        var journal = stores.multipart(source);
        var payloadDigest = Sha256Digests.sha256();
        payloadDigest.update("a".repeat(Math.toIntExact(PART)).getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        payloadDigest.update("b".repeat(137).getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        var draft = new Draft(0, HexFormat.of().formatHex(payloadDigest.digest()), SIZE);
        var reserved = journal.reserve(lease, draft, now);
        assertThat(reserved.phase()).isEqualTo(Phase.RESERVED);
        assertThat(journal.reserve(lease, draft, now)).isEqualTo(reserved);
        String target = reserved.targetUri();
        assertThat(target).startsWith(ROOT + "/attempt-").endsWith("/chunk-0/TABULAR_DATA-" + draft.sha256() + ".bin");

        assertThat(journal.beginInitiation(lease, 0, now).phase()).isEqualTo(Phase.INITIATING);
        var reopened = stores.multipart(source);
        assertThat(reopened.load(lease, 0, now).phase()).isEqualTo(Phase.INITIATING);
        String upload = provider.initiate(target);
        assertThat(reopened.recordUpload(lease, 0, upload, now).uploadId()).contains(upload);
        assertThat(reopened.beginPart(lease, 0, 1, now).phase()).isEqualTo(Phase.PART_ISSUED);
        Part first = provider.upload(target, upload, 1, draft.partSize(1));
        assertThat(reopened.recordPart(lease, 0, upload, first, now).acknowledgedParts()).isEqualTo(1);

        journal = stores.multipart(source);
        assertThat(journal.load(lease, 0, now).acknowledgedParts()).isEqualTo(1);
        assertThat(journal.partsAfter(lease, 0, 0, now)).containsExactly(first);
        assertThat(journal.recordPart(lease, 0, upload, first, now).acknowledgedParts()).isEqualTo(1);
        assertThat(journal.beginPart(lease, 0, 2, now).phase()).isEqualTo(Phase.PART_ISSUED);
        Part second = provider.upload(target, upload, 2, draft.partSize(2));
        assertThat(journal.recordPart(lease, 0, upload, second, now).acknowledgedParts()).isEqualTo(2);
        assertThat(journal.partsAfter(lease, 0, 1, now)).containsExactly(second);
        assertThat(journal.beginCompletion(lease, 0, now).phase()).isEqualTo(Phase.COMPLETING);

        reopened = stores.multipart(source);
        assertThat(reopened.load(lease, 0, now).completion()).isEmpty();
        var parts = reopened.partsAfter(lease, 0, 0, now);
        assertThat(parts).containsExactly(first, second);
        Completion completion = provider.complete(target, upload, parts);
        assertThat(reopened.recordCompletion(lease, 0, upload, completion, now).phase()).isEqualTo(Phase.COMPLETED);
        var complete = stores.multipart(source).load(lease, 0, now);
        assertThat(complete.completion()).contains(completion);
        assertThat(reopened.recordCompletion(lease, 0, upload, completion, now)).isEqualTo(complete);

        var other = journal.reserve(lease, new Draft(1, draft.sha256(), SIZE), now);
        journal.beginInitiation(lease, 1, now);
        String abandoned = provider.initiate(other.targetUri());
        journal.recordUpload(lease, 1, abandoned, now);
        assertThat(journal.beginAbort(lease, 1, now).phase()).isEqualTo(Phase.ABORTING);
        provider.abort(other.targetUri(), abandoned);
        assertThat(stores.multipart(source).recordAbort(lease, 1, abandoned, now).phase()).isEqualTo(Phase.ABORTED);
        assertThat(stores.multipart(source).load(lease, 1, now).phase()).isEqualTo(Phase.ABORTED);

        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().completedPages()).isZero();
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().state()).isEqualTo(GenerationJobState.RUNNING);
    }

    private static io.substrait.proto.NamedStruct schema() {
        return io.substrait.proto.NamedStruct.newBuilder().addNames("label")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().addTypes(
                        io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()))).build();
    }

    private static GenerationJob job(Instant now) {
        String schemaDigest = Sha256Digests.sha256Hex(schema().toByteArray());
        return new GenerationJob(KEY.tenantId(), KEY.jobId(), ARTIFACT, GenerationOutputTypeIds.TABULAR_EXPORT,
                GENERATION, SOURCE, SNAPSHOT, GenerationExecutionKind.EXPORT,
                GenerationDependencySet.sourceSnapshotWithOutputSchema(SOURCE, SNAPSHOT, schemaDigest),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, ROOT, "pangrova.tabular-export.arrow-stream",
                1, 0, schemaDigest, "native-fixture", "", "multipart-fixture", 1, 0,
                GenerationJobState.QUEUED, 0, now, now, now);
    }

    private static GenerationDispatchSpec specification(GenerationJob job) {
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
                .setDependencySetChecksum(checksum(job.dependencySet().sha256()));
        job.dependencySet().dependencies().forEach(dep -> target.addDependencies(
                ArtifactDependency.newBuilder().setKind(dep.kind()).setId(dep.id()).setVersion(dep.version())));
        var bindings = OperatorBindingSet.newBuilder().addBindings(OperatorBinding.newBuilder()
                .setOutputArtifact(target).setResources(OperatorResourceRequirement.newBuilder()
                        .setObjectStoreWriteBytes(BUDGET))).build().toByteArray();
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                new byte[]{1}, GenerationStageTemplate.of(bindings, List.of(), List.of()),
                List.of(), List.of(), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.RELATIONAL_EXPORT,
                List.of(stage), List.of(), List.of());
        var table = new QualifiedTableName("lake", "raw", "source");
        return new GenerationDispatchSpec(KEY.jobId(), graph, KEY.tenantId(), "multipart-principal",
                DeferredAuthorizationScope.raw(table, Set.of("label"), table), BUDGET, 1, BUDGET, 60_000);
    }

    private static Checksum checksum(String digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(digest))).build();
    }
}
