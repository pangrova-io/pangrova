package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.IndexedRange;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.enums.GenerationExchangeDistribution;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.execution.validation.GenerationDispatchProtocolValidator;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.protocol.v2.ResourceUsage;
import org.pangrova.protocol.v2.TabularOutputCohort;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import com.google.protobuf.ByteString;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.server.coordinator.bootstrap.DatasetRetentionPollOracle.observed;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real cross-domain transaction path with fixture connector/Native work receipts. */
class TrainingDatasetPublicationLifecycleIntegrationTest extends ContainerTestBase {
    private static final String SHA = "a".repeat(64);

    @Test
    void exactGenericPublicationReadAndRetirementPersistTheirActualReceipts() throws Exception {
        verifyPublicationLifecycle(MigratedPostgres.create());
    }

    @Test
    void providerNeutralWriteReceiptIsPersistedInOwnerAndPublicationFlow() throws Exception {
        verifyExactRevisionLifecycle(MigratedPostgres.create());
    }

    @Test
    void qualifiedOssOrderedReportPersistsOriginalProviderVersionWithoutS3() throws Exception {
        verifyOssOrderedReceiptCandidate(MigratedPostgres.create());
    }

    @Test
    void typedOssRetirementRequiresExactProviderAbsenceAndCompleteDrain(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        verifyOssReclaimLifecycle(MigratedPostgres.create(), directory);
    }

    /** Actual official SDK/HTTPS original ACK, exact historical delete and durable PG lifecycle. */
    static void verifyOssReclaimLifecycle(DataSource ds, java.nio.file.Path directory) throws Exception {
        try (var ca = new org.pangrova.testing.testkit.security.TestTlsAuthority(directory);
             var wire = org.pangrova.testing.testkit.file.OssVersionedObjectFixture.exactRetirement(
                     org.pangrova.testing.testkit.security.TestHttpsEndpoint.serverContext(
                             ca.root(), ca.issue("dataset-reclaim", "localhost", false)),
                     TrainingDatasetPublicationLifecycleIntegrationTest::ossCrc64);
             var provider = new org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider(
                     new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"),
                     org.pangrova.testing.testkit.security.TestHttpsEndpoint.trustContext(ca.root()))) {
            for (boolean published : new boolean[]{true, false}) {
                verifyOssReclaimCohort(ds, wire, provider, published);
            }
        }
    }

    private static long ossCrc64(byte[] bytes) {
        var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
        crc.update(bytes, 0, bytes.length);
        return crc.getValue();
    }

    private static void verifyOssReclaimCohort(DataSource ds,
            org.pangrova.testing.testkit.file.OssVersionedObjectFixture wire,
            org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider provider, boolean published) throws Exception {
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        Instant expired = now.plusSeconds(61);
        String tenant = published ? "oss-published-reclaim" : "oss-cancelled-reclaim";
        var id = new TrainingDatasetId(tenant, "lake", "ml", "dataset");
        var key = new Key(id, 1);
        var scope = sourceScope(true);
        GenerationAuthorityFixtures.provision(ds, tenant, "alice", scope);
        var artifacts = ModelAuthorityFixtures.artifacts();
        var jobs = artifacts.builds(ds);
        var lifecycle = DataCatalogStores.trainingDatasets(ds, jobs, artifacts.authority(),
                new JdbcExecutionTransactionFence());
        var intent = new Intent("alice", scope);
        byte[] schema = trainingSchema().toByteArray();
        var snapshots = Map.of("lake.raw.source", "42", "lake.raw.tags", "17");
        var source = new Source("lake.raw.source", "42", "ICEBERG", "source-uuid",
                "oss://warehouse/source", "schema-fingerprint");
        var definition = new Definition(key, source, List.of("label"),
                Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema),
                now.plusSeconds(60), "fixture-pin",
                org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.MATERIALIZED, SHA);
        var originalHold = new DatasetSourceHold(source, SHA, "exact-source-selection", definition.pinOwner());
        var tags = new DatasetSourceHold(new Source("lake.raw.tags", "17", "LANCE", "tags-uuid",
                "oss://warehouse/tags", "tags-schema"), SHA, "exact-tags-selection", "tags-pin");
        String definitionJson = """
                {"source_snapshots":{"lake.raw.source":"42","lake.raw.tags":"17"},
                 "source_query":"SELECT s.label FROM lake.raw.source s JOIN lake.raw.tags t ON s.label=t.label",
                 "schema":{"label":"BIGINT"},"lineage":["lake.raw.source","lake.raw.tags"],
                 "retention_until_epoch_ms":1893456000000,"read_strategy":"MATERIALIZED"}
                """;
        lifecycle.createWithSources(new TrainingDatasetVersion(id, 1, "alice", snapshots,
                Map.of(), null, new byte[]{1}, SHA, FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                "{\"label\":\"BIGINT\"}", "[\"lake.raw.source\",\"lake.raw.tags\"]",
                definitionJson, SHA, now), definition, List.of(originalHold, tags), false, now);
        lifecycle.reservePublication(key, intent, now);
        lifecycle.confirmSourceHold(key, intent, originalHold, ignored -> {}, now);
        lifecycle.confirmSourceHold(key, intent, tags, ignored -> {}, now);
        String staging = "oss://warehouse/" + tenant + "/training-generation";
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.REVISION_PROFILE,
                StorageType.OSS, staging, wire.endpoint(), "cn-hangzhou", Map.of(),
                Map.of("path-style-access", "true"));
        var job = job(id, now, 1, snapshots, staging);
        var frozen = binding(job, true).toBuilder();
        frozen.getStorageAuthorityBuilder().setRequireS3Version(false)
                .setExactRevisionProvider(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                .setExactRevisionScopeSha256(ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(location.revisionScopeSha256())));
        var authority = frozen.getStorageAuthority();
        var writeBytes = 2L * 1024 * 1024;
        var bindings = OperatorBindingSet.newBuilder().addBindings(OperatorBinding.newBuilder()
                .setOutputArtifact(frozen).setResources(OperatorResourceRequirement.newBuilder()
                        .setObjectStoreWriteBytes(writeBytes))).build();
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                new byte[]{1}, GenerationStageTemplate.of(bindings.toByteArray(), List.of(), List.of()),
                snapshots.keySet().stream().sorted().toList(), List.of(), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                GenerationGraphPurpose.RELATIONAL_EXPORT, List.of(stage), List.of(), List.of());
        var dispatch = GenerationDispatchSpecFactory.create(job.jobId(), graph, tenant, "alice", scope,
                new GenerationDispatchSpec.ResourceGrant(4096, 1, writeBytes, 60_000));
        var export = new CatalogExportRequest(tenant, CatalogExportKind.TRAINING_DATASET, id.catalogName(),
                id.schemaName(), id.datasetName(), 1, job.stagingGeneration(), job.artifactId(), job.jobId(),
                job.dependencySet().sha256(), "alice", now);
        var page = new GenerationPage(job.jobId(), "terminal-0", 0, 0, 0, GenerationPageKind.RELATIONAL_PARTITION,
                List.of(), List.of(), 3);
        lifecycle.bindExport(key, export, job, dispatch, List.of(page),
                Base64.getEncoder().encodeToString(authority.toByteArray()), now);
        var accessor = provider.accessor(location.profile());
        byte[] originalBytes = new byte[200_000];
        java.util.Arrays.fill(originalBytes, (byte) 7);
        var stat = accessor.put(location, "part.arrow", new java.io.ByteArrayInputStream(originalBytes),
                originalBytes.length, null);
        var original = location.exactRevision("part.arrow", stat.immutableVersionId(), stat.size());
        var replacement = accessor.put(location, "part.arrow", new java.io.ByteArrayInputStream(new byte[]{9}),
                1, null);
        var output = new GenerationOutput("original-object", staging + "/part.arrow", "TABULAR_DATA",
                "terminal-0", 0, GenerationOutputScope.WORK_UNIT, stat.size(), 3,
                Sha256Digests.sha256Hex(originalBytes), "", "", Optional.of(original));
        try (var executions = new CoordinatorGenerationExecutionFixtures(ds)) {
            var anchor = executions.takeOwnership(tenant, job.jobId(), "oss-dispatcher", 1);
            var lease = jobs.claimNextPage(tenant, job.jobId(), anchor, 1,
                    Duration.ofSeconds(30), now).orElseThrow();
            var owner = executions.reportedOwner(tenant, job.jobId(), 1);
            byte[] report = report(job, lease, owner, List.of(output));
            assertThat(new org.pangrova.coordinator.query.task.report.DurableGenerationWorkReportSink(
                    jobs, artifacts.stages(ds)).commit(tenant,
                            org.pangrova.protocol.rest.task.TaskReportEvidence.decode(ByteString.copyFrom(report))))
                    .isTrue();
            var publisher = executions.takeOwnership(tenant, job.jobId(), "oss-publisher", 2);
            var claim = jobs.claimReadyForPublication(tenant, job.jobId(), publisher, 2,
                    Duration.ofSeconds(30), Instant.now()).orElseThrow();
            if (published) {
                artifacts.tabularPublications(ds).publishClaimed(claim, "oss-publisher", 2, Instant.now());
                var manifest = jobs.findPublishedGeneration(tenant, job.artifactId(), job.stagingGeneration(),
                        job.sourceSnapshot()).orElseThrow();
                lifecycle.markPublished(key, manifest, intent, ignored -> {}, now);
            } else {
                assertThat(jobs.cancelPublicationClaim(claim, "oss-publisher", 2, "cancel pending publish", now))
                        .isTrue();
            }
            lifecycle.retire(key, now);
            assertThat(lifecycle.claimSourceReleases(key, expired)).isEmpty();
            assertThat(lifecycle.artifactReclaimCandidates(key, 1, expired, Optional.empty())).isEmpty();
            executions.ownership("oss-publisher").release(new GenerationJobKey(tenant, job.jobId()));
            assertThat(lifecycle.claimSourceReleases(key, now)).isEmpty();
            var releases = lifecycle.claimSourceReleases(key, expired);
            assertThat(releases).hasSize(2);
            lifecycle.acknowledgeSourceRelease(releases.get(0), expired);
            assertThat(lifecycle.artifactReclaimCandidates(key, 1, expired, Optional.empty())).isEmpty();
            lifecycle.acknowledgeSourceRelease(releases.get(1), expired);
            var receipts = lifecycle.artifactReclaimCandidates(key, 1, expired, Optional.empty());
            assertThat(receipts).hasSize(1);
            var receipt = receipts.get(0);
            assertThat(receipt.exactRevision()).contains(original);
            assertThat(receipt.s3VersionId()).isEmpty();
            assertThat(lifecycle.artifactReclaimCurrent(key, receipt, expired)).isTrue();
            assertThat(lifecycle.reserveArtifactReclaim(key, receipt, original, expired)).isTrue();
            var completion = org.pangrova.coordinator.feature.DatasetArtifactReclaimTestSupport.reclaim(
                    authority, job.jobId(), location, receipt, accessor, () ->
                            assertThat(lifecycle.artifactReclaimCurrent(key, receipt, expired)).isTrue(),
                    lifecycle.find(key).orElseThrow().definition().retentionUntil(),
                    java.time.Clock.fixed(expired, java.time.ZoneOffset.UTC),
                    ack -> assertThat(lifecycle.recordArtifactReclaimed(key, ack, expired)).isTrue());
            assertThat(completion.evidence().observation())
                    .isEqualTo(org.pangrova.common.enums.ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            assertThat(lifecycle.recordArtifactReclaimed(key, completion, expired)).isTrue();
            assertThat(lifecycle.recordArtifactReclaimed(key, DatasetRetentionPollOracle.observed(receipt), expired))
                    .isFalse();
            assertThat(lifecycle.recordArtifactReclaimed(key, completion, expired)).isTrue();
            assertThat(lifecycle.finishRetirement(key, expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
            assertThat(wire.historicalObject("/warehouse/" + tenant + "/training-generation/part.arrow",
                    original.versionId())).isEmpty();
            assertThat(wire.historicalObject("/warehouse/" + tenant + "/training-generation/part.arrow",
                    replacement.immutableVersionId())).isPresent();
        }
        try (var connection = ds.getConnection(); var query = connection.prepareStatement("""
                SELECT training_reclaim_observation,training_reclaim_absence_reason
                FROM artifact_build_outputs WHERE tenant_id=? AND training_reclaimed_at IS NOT NULL
                """)) {
            query.setString(1, tenant);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("AFTER_DELETE_REQUEST");
                assertThat(rows.getString(2)).isEqualTo("NO_SUCH_VERSION");
                assertThat(rows.next()).isFalse();
            }
        }
    }

    /** Actual durable generation-page receipt; no SDK upload or serving capability is asserted. */
    static void verifyOssOrderedReceiptCandidate(DataSource ds) throws Exception {
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var id = new TrainingDatasetId("oss-cohort-tenant", "lake", "ml", "dataset");
        var scope = sourceScope(false);
        GenerationAuthorityFixtures.provision(ds, id.tenantId(), "alice", scope);
        var jobs = ModelAuthorityFixtures.artifacts().builds(ds);
        var job = job(id, now, 1, Map.of("lake.raw.source", "42"), "oss://warehouse/training-generation");
        var frozen = binding(job, true).toBuilder();
        frozen.getStorageAuthorityBuilder().setRequireS3Version(false)
                .setExactRevisionProvider(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        var bindings = OperatorBindingSet.newBuilder().addBindings(OperatorBinding.newBuilder()
                .setOutputArtifact(frozen).setResources(OperatorResourceRequirement.newBuilder()
                        .setObjectStoreWriteBytes(4096))).build();
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                new byte[]{1}, GenerationStageTemplate.of(bindings.toByteArray(), List.of(), List.of()),
                List.of(), List.of(), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                GenerationGraphPurpose.RELATIONAL_EXPORT, List.of(stage), List.of(), List.of());
        var dispatch = GenerationDispatchSpecFactory.create(job.jobId(), graph, id.tenantId(), "alice", scope,
                new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
        jobs.createJob(job, dispatch, List.of(new GenerationPage(job.jobId(), "terminal-0", 0, 0, 0,
                GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3)));
        try (var executions = new CoordinatorGenerationExecutionFixtures(ds)) {
            var anchor = executions.takeOwnership(id.tenantId(), job.jobId(), "oss-dispatcher", 1);
            var lease = jobs.claimNextPage(id.tenantId(), job.jobId(), anchor, 1,
                    Duration.ofSeconds(30), now).orElseThrow();
            var owner = executions.reportedOwner(job.tenantId(), job.jobId(), 1);
            var exact = new ExactObjectRevision(StorageType.OSS, SHA, "training-generation/terminal-0", "oss-v1", 7);
            var output = new GenerationOutput("oss-object", job.stagingUri() + "/terminal-0",
                    "TABULAR_DATA", lease.pageId(), 0, GenerationOutputScope.WORK_UNIT, 7, 3, SHA, "", "",
                    Optional.of(exact));
            byte[] report = report(job, lease, owner, List.of(output));
            var sink = new org.pangrova.coordinator.query.task.report.DurableGenerationWorkReportSink(
                    jobs, ModelAuthorityFixtures.artifacts().stages(ds));
            assertThat(sink.commit(job.tenantId(), org.pangrova.protocol.rest.task.TaskReportEvidence.decode(
                    com.google.protobuf.ByteString.copyFrom(report)))).isTrue();
            var reopened = ModelAuthorityFixtures.artifacts().builds(ds);
            assertThat(reopened.loadCompleteOutputs(job.tenantId(), job.jobId())).containsExactly(output);
            assertThat(reopened.findJob(job.tenantId(), job.jobId()).orElseThrow().state())
                    .isEqualTo(GenerationJobState.READY_TO_PUBLISH);
        }
    }

    @Test
    void legacyFeatureViewStillRejectsMultiObjectWorkUnit() throws Exception {
        verifyLegacySingleton(MigratedPostgres.create());
    }

    static void verifyLegacySingleton(DataSource ds) throws Exception {
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        String tenant = "legacy-export-tenant";
        var scope = DeferredAuthorizationScope.raw(new QualifiedTableName("lake", "raw", "source"),
                Set.of("label"), new QualifiedTableName("lake", "ml", "features"));
        GenerationAuthorityFixtures.provision(ds, tenant, "alice", scope);
        var artifacts = ModelAuthorityFixtures.artifacts();
        var jobs = artifacts.builds(ds);
        var job = new GenerationJob(tenant, "legacy-feature-job", "feature-view/legacy",
                GenerationOutputTypeIds.TABULAR_EXPORT, "legacy-generation", "lake.raw.source", "42",
                GenerationExecutionKind.EXPORT, GenerationDependencySet.sourceSnapshot("lake.raw.source", "42"),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://warehouse/legacy-generation",
                "pangrova.tabular-export.arrow-stream", 1, 0, SHA, "native-build", "", "legacy-feature-job",
                1, 0, GenerationJobState.QUEUED, 0, now, now, now);
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                new byte[]{1}, GenerationStageTemplate.of(new byte[]{2}, List.of(), List.of()),
                List.of(), List.of(), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                GenerationGraphPurpose.RELATIONAL_EXPORT, List.of(stage), List.of(), List.of());
        var dispatch = GenerationDispatchSpecFactory.create(job.jobId(), graph, tenant, "alice", scope,
                new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
        jobs.createJob(job, dispatch, List.of(new GenerationPage(job.jobId(), "terminal-0", 0, 0, 0,
                GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3)));
        try (var executions = new CoordinatorGenerationExecutionFixtures(ds)) {
            var anchor = executions.takeOwnership(tenant, job.jobId(), "legacy-dispatcher", 1);
            var lease = jobs.claimNextPage(tenant, job.jobId(), anchor, 1, Duration.ofSeconds(30), now).orElseThrow();
            var owner = executions.reportedOwner(tenant, job.jobId(), 1);
            var first = new GenerationOutput("legacy-one", job.stagingUri() + "/one", "TABULAR_DATA", "terminal-0",
                    0, GenerationOutputScope.WORK_UNIT, 7, 3, SHA, "");
            var second = new GenerationOutput("legacy-two", job.stagingUri() + "/two", "TABULAR_DATA", "terminal-0",
                    1, GenerationOutputScope.WORK_UNIT, 9, 4, SHA, "");
            byte[] report = {1, 2};
            assertThatThrownBy(() -> jobs.completePage(new GenerationPageCompletion(tenant, job.jobId(),
                    lease.pageId(), lease.fencingToken(), lease.ownerEpoch(), report, Sha256Digests.sha256Hex(report),
                    List.of(first, second), Instant.now(), owner))).hasMessageContaining("role contract");
            assertThat(jobs.completePage(new GenerationPageCompletion(tenant, job.jobId(), lease.pageId(),
                    lease.fencingToken(), lease.ownerEpoch(), report, Sha256Digests.sha256Hex(report),
                    List.of(first), Instant.now(), owner))).isTrue();
            var publisher = executions.takeOwnership(tenant, job.jobId(), "legacy-publisher", 2);
            var claim = jobs.claimReadyForPublication(tenant, job.jobId(), publisher, 2,
                    Duration.ofSeconds(30), Instant.now()).orElseThrow();
            try (var connection = ds.getConnection(); var update = connection.createStatement()) {
                update.executeUpdate("""
                        UPDATE artifact_build_outputs SET s3_version_id='foreign-version',
                            exact_revision_provider='S3',exact_revision_scope_sha256=repeat('a',64),
                            exact_revision_key='legacy-generation/one',exact_revision_version='foreign-version'
                        WHERE tenant_id='legacy-export-tenant'
                        """);
                assertThatThrownBy(() -> artifacts.tabularPublications(ds).publishClaimed(
                        claim, "legacy-publisher", 2, Instant.now())).hasMessageContaining("authorized durable");
                update.executeUpdate("""
                        UPDATE artifact_build_outputs SET s3_version_id=NULL,exact_revision_provider=NULL,
                            exact_revision_scope_sha256=NULL,exact_revision_key=NULL,exact_revision_version=NULL
                        WHERE tenant_id='legacy-export-tenant'
                        """);
            }
            artifacts.tabularPublications(ds).publishClaimed(claim, "legacy-publisher", 2, Instant.now());
            var manifest = jobs.findPublishedGeneration(tenant, job.artifactId(), job.stagingGeneration(),
                    job.sourceSnapshot()).orElseThrow();
            assertThat(manifest.rowCount()).isEqualTo(3);
            assertThat(TabularExportManifestCodec.verifyAndOrder(manifest,
                    jobs.loadCompleteOutputs(tenant, job.jobId()))).containsExactly(first);
        }
    }

    @Test
    void retainedVectorMixedExchangePersistsOnlyItsOwnLocalScan() throws Exception {
        verifyMixedExchange(MigratedPostgres.create());
    }

    // Exercises the durable graph/page boundary, not native relational execution.
    static void verifyMixedExchange(DataSource ds) throws Exception {
        var id = new TrainingDatasetId("mixed-exports", "lake", "ml", "dataset");
        var scope = sourceScope(true);
        GenerationAuthorityFixtures.provision(ds, id.tenantId(), "alice", scope);
        var artifacts = ModelAuthorityFixtures.artifacts();
        var jobs = artifacts.builds(ds);
        String left = "lake.raw.source";
        String right = "lake.raw.tags";
        var job = job(id, Instant.now(), 2, Map.of(left, "42", right, "17"));
        var input = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_COMPUTE,
                new byte[]{1}, GenerationStageTemplate.of(new byte[0], List.of(), List.of()),
                List.of(left), List.of(), false);
        var bindings = OperatorBindingSet.newBuilder().addBindings(OperatorBinding.newBuilder()
                .setOutputArtifact(binding(job, true)).setResources(OperatorResourceRequirement.newBuilder()
                        .setObjectStoreWriteBytes(4096))).build();
        var sink = GenerationStageGraph.StagePlan.of(1, 1, GenerationPageKind.RELATIONAL_PARTITION,
                new byte[]{2}, GenerationStageTemplate.of(bindings.toByteArray(), List.of(), List.of()),
                List.of(right), List.of(), true);
        var exchange = new GenerationStageGraph.Exchange("gather", 0, 1, GenerationExchangeDistribution.SINGLETON,
                List.of(), 1, "BATCH_SERDE_ARROW_BATCH", true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.RELATIONAL_EXPORT,
                List.of(input, sink), List.of(exchange), List.of());
        var dispatch = GenerationDispatchSpecFactory.create(job.jobId(), graph, id.tenantId(), "alice", scope,
                new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
        var producer = new GenerationPage(job.jobId(), "compute", 0, 0, 0, GenerationPageKind.RELATIONAL_COMPUTE,
                List.of(physicalSplit(left, "42", "left.parquet")), List.of(), 3);
        var rightSplit = physicalSplit(right, "17", "right.parquet");
        var terminal = new GenerationPage(job.jobId(), "mixed", 1, 0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                List.of(rightSplit), List.of(), 3);
        var misrouted = new GenerationPage(job.jobId(), "mixed", 1, 0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                producer.splits(), List.of(), 3);
        assertThatThrownBy(() -> jobs.createJob(job, dispatch, List.of(producer, misrouted)))
                .hasMessageContaining("split identity");
        var stale = new GenerationPage(job.jobId(), "mixed", 1, 0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                List.of(physicalSplit(right, "18", "right.parquet")), List.of(), 3);
        assertThatThrownBy(() -> jobs.createJob(job, dispatch, List.of(producer, stale)))
                .hasMessageContaining("split identity");
        var missing = GenerationStageGraph.StagePlan.of(1, 1, sink.pageKind(), sink.planBytes(), sink.template(),
                List.of(), List.of(), true);
        var partial = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, graph.purpose(),
                List.of(input, missing), List.of(exchange), List.of());
        var missingInput = GenerationDispatchSpecFactory.create(job.jobId(), partial, id.tenantId(), "alice", scope,
                new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
        assertThatThrownBy(() -> jobs.createJob(job, missingInput, List.of(producer, terminal)))
                .hasMessageContaining("source vector");
        assertThat(jobs.findJob(id.tenantId(), job.jobId())).isEmpty();
        jobs.createJob(job, dispatch, List.of(producer, terminal));
        var reopened = artifacts.builds(ds).loadAuthorizedDispatchSpec(id.tenantId(), job.jobId());
        assertThat(reopened.stageGraph()).isEqualTo(graph);
        try (var connection = ds.getConnection(); var query = connection.prepareStatement(
                "SELECT source_object_id,split_bytes,split_sha256 FROM artifact_build_page_sources "
                        + "WHERE tenant_id=? AND job_id=? AND page_id=? ORDER BY source_ordinal")) {
            query.setString(1, id.tenantId());
            query.setString(2, job.jobId());
            query.setString(3, terminal.pageId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var persisted = new GenerationSplit(rows.getString(1),
                        Base64.getEncoder().encodeToString(rows.getBytes(2)), rows.getString(3));
                var decoded = GenerationDispatchProtocolValidator.parseSplits(job, List.of(persisted),
                        reopened.stageGraph().stages().get(1).sourceKeys());
                assertThat(decoded).singleElement().satisfies(split -> {
                    assertThat(split.getSourceId()).isEqualTo(right);
                    assertThat(split.getSourceSnapshot()).isEqualTo("17");
                });
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static GenerationSplit physicalSplit(String id, String snapshot, String object) {
        return GenerationSplit.of(object, DataSplit.newBuilder().setSourceId(id).setSourceSnapshot(snapshot)
                .setConnectorId("iceberg").setDataObjectId(object).setSplitId(object)
                .setOpaqueLocation("s3://warehouse/" + object).setLength(32)
                .setFileDetail(FileSplitDetail.newBuilder()).build().toByteArray());
    }

    private enum Cohort { FOREIGN_MEDIA, CURRENT, ZERO_ROWS, UNPUBLISHED, FAILED_PAGE, HISTORICAL, BOUNDED, PROTECTED_VECTOR, PRIVATE_TYPED }

    @Test
    void scheduledReclaimChecksFourOf257OriginalsAndResumesAtDurableDueTime() throws Exception {
        verifyPublicationLifecycle(MigratedPostgres.create(), true, Cohort.BOUNDED);
    }

    private static void verifyOrdinaryBoundedIndexedRanges(TrainingDatasetLifecycleStore lifecycle,
            Key key, GenerationManifest manifest, Intent intent, List<GenerationOutput> expected, Instant now) {
        // A single original among 257 must not fetch unrelated future receipts.
        var single = lifecycle.indexedPage(key, manifest, intent, 128, 129, 257, 256, now);
        assertThat(single.stop()).isEqualTo(129);
        assertThat(single.fullObjectBytes()).isOne();
        assertThat(single.ranges()).containsExactly(new IndexedRange(expected.get(128), 0, 1));

        // Preserve both the original object-count lookahead and byte-budget boundary.
        var first = lifecycle.indexedPage(key, manifest, intent, 127, 132, 257, 2, now);
        assertThat(first.stop()).isEqualTo(129);
        assertThat(first.ranges()).containsExactly(new IndexedRange(expected.get(127), 0, 1),
                new IndexedRange(expected.get(128), 0, 1));
        var second = lifecycle.indexedPage(key, manifest, intent, first.stop(), 132, 2, 256, now);
        assertThat(second.stop()).isEqualTo(131);
        assertThat(second.fullObjectBytes()).isEqualTo(2);
        assertThat(second.ranges()).containsExactly(new IndexedRange(expected.get(129), 0, 1),
                new IndexedRange(expected.get(130), 0, 1));
        var last = lifecycle.indexedPage(key, manifest, intent, second.stop(), 132, 257, 256, now);
        assertThat(last.stop()).isEqualTo(132);
        assertThat(last.ranges()).containsExactly(new IndexedRange(expected.get(131), 0, 1));

        // A complete ordinary range still consumes exactly the same two bounded pages.
        var full = lifecycle.indexedPage(key, manifest, intent, 0, 257, 257, 256, now);
        assertThat(full.stop()).isEqualTo(256);
        assertThat(full.fullObjectBytes()).isEqualTo(256);
        assertThat(full.ranges().stream().map(IndexedRange::output).toList())
                .containsExactlyElementsOf(expected.subList(0, 256));
        var tail = lifecycle.indexedPage(key, manifest, intent, full.stop(), 257, 257, 256, now);
        assertThat(tail.stop()).isEqualTo(257);
        assertThat(tail.ranges()).containsExactly(new IndexedRange(expected.get(256), 0, 1));
    }

    @Test
    void publishedZeroRowObjectHasAnExactReclaimReceipt() throws Exception {
        verifyEmptySchemaLifecycle(MigratedPostgres.create());
    }

    @Test
    void privateTypedPublicationCannotAcquirePublicReadLease() throws Exception {
        verifyPrivateTypedReadLifecycle(MigratedPostgres.create());
    }

    static void verifyPrivateTypedReadLifecycle(DataSource dataSource) throws Exception {
        verifyPublicationLifecycle(dataSource, true, Cohort.PRIVATE_TYPED);
    }

    static void verifyEmptySchemaLifecycle(DataSource dataSource) throws Exception {
        verifyPublicationLifecycle(dataSource, true, Cohort.ZERO_ROWS);
    }

    @Test
    void cancelledPublicationKeepsOriginalReceiptsWithoutInventingAManifest() throws Exception {
        verifyPublicationLifecycle(MigratedPostgres.create(), true, Cohort.UNPUBLISHED);
    }

    @Test
    void failedPageWithoutAReceiptKeepsRetirementOpenAfterOriginalObjectsAreReclaimed() throws Exception {
        verifyPublicationLifecycle(MigratedPostgres.create(), true, Cohort.FAILED_PAGE);
    }

    @Test
    void historicalPartiallyReclaimedPublicationVerifiesOriginalCohortOnce() throws Exception {
        // Run the real publisher with the current execution and multipart journals. Its original
        // accepted rows seed the V239 database before the partial acknowledgement and upgrade.
        verifyPublicationLifecycle(MigratedPostgres.create(), true, Cohort.HISTORICAL);
    }

    private static DataSource historicalLifecycle(String version) throws Exception {
        var ds = org.pangrova.testing.testkit.postgres.SharedPostgres.isolatedDataSource();
        org.flywaydb.core.Flyway.configure().dataSource(ds).locations("classpath:db/migration")
                .target(version).load().migrate();
        // V314 renamed this column. Both fixture definitions are private materializations, so
        // require both names to be false. All original projection triggers stay in force.
        try (var c = ds.getConnection(); var sql = c.createStatement()) {
            sql.execute("""
                    ALTER TABLE training_dataset_lifecycle ADD COLUMN public_source_vector BOOLEAN NOT NULL
                        CHECK (NOT public_source_vector AND public_source_vector=public_snapshot_vector)
                    """);
        }
        return ds;
    }

    private static void restoreHistoricalName(DataSource ds) throws java.sql.SQLException {
        try (var c = ds.getConnection(); var sql = c.createStatement()) {
            sql.execute("ALTER TABLE training_dataset_lifecycle DROP COLUMN public_source_vector");
        }
    }

    static void verifyPublicationLifecycle(DataSource ds) throws Exception {
        verifyPublicationLifecycle(ds, false, Cohort.CURRENT);
    }

    static void verifyExactRevisionLifecycle(DataSource ds) throws Exception {
        verifyPublicationLifecycle(ds, true, Cohort.CURRENT);
    }

    @Test
    void materializedResultRetainsEveryProtectedInputAndResumesByOutputRange() throws Exception {
        verifyProtectedVector(MigratedPostgres.create());
    }

    static void verifyProtectedVector(DataSource ds) throws Exception {
        verifyPublicationLifecycle(ds, true, Cohort.PROTECTED_VECTOR);
    }

    @Test
    void preexistingConfirmedVectorCanBindOnlyAfterExactExportProjectionIsInstalled() throws Exception {
        var ds = historicalLifecycle("266");
        verifyProtectedVectorUpgrade(ds, () -> org.flywaydb.core.Flyway.configure()
                .dataSource(ds).locations("classpath:db/migration").target("267").load().migrate());
    }

    static void verifyProtectedVectorUpgrade(DataSource ds, Runnable upgrade) throws Exception {
        verifyPublicationLifecycle(ds, true, Cohort.PROTECTED_VECTOR, upgrade);
    }

    @Test
    void retainedExternalMediaAndOriginalExportHandoffAreExclusive() throws Exception {
        verifyPublicationLifecycle(MigratedPostgres.create(), true, Cohort.FOREIGN_MEDIA);
    }

    private static DeferredAuthorizationScope sourceScope(boolean vector) {
        var single = TrainingDatasetReadFenceIntegrationTest.protectedScope("label", "dataset");
        if (!vector) return single;
        var permissions = new java.util.ArrayList<>(single.permissions());
        var source = permissions.get(0);
        permissions.add(new DeferredAuthorizationScope.TablePermission(new QualifiedTableName("lake", "raw", "tags"),
                source.columns(), source.privilege(), source.readMode(), source.observedPolicy()));
        return new DeferredAuthorizationScope(permissions, Optional.empty());
    }

    private static void verifyPublicationLifecycle(DataSource ds, boolean typed, Cohort cohort) throws Exception {
        verifyPublicationLifecycle(ds, typed, cohort, null);
    }

    private static void verifyPublicationLifecycle(DataSource ds, boolean typed, Cohort cohort, Runnable upgrade)
            throws Exception {
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var id = new TrainingDatasetId("training-tenant", "lake", "ml", "dataset");
        var key = new Key(id, 1);
        boolean vector = cohort == Cohort.PROTECTED_VECTOR;
        boolean privateTyped = cohort == Cohort.PRIVATE_TYPED;
        var scope = sourceScope(vector);
        GenerationAuthorityFixtures.provision(ds, id.tenantId(), "alice", scope);
        var artifacts = ModelAuthorityFixtures.artifacts();
        var jobs = artifacts.builds(ds);
        var lifecycle = DataCatalogStores.trainingDatasets(ds, jobs, artifacts.authority(),
                new JdbcExecutionTransactionFence());
        var intent = new Intent("alice", scope);
        byte[] schema = (privateTyped ? typedTrainingSchema() : trainingSchema()).toByteArray();
        var definition = new Definition(key, new Source("lake.raw.source", "42", "ICEBERG", "source-uuid",
                "s3://warehouse/source", "schema-fingerprint"), List.of("label"),
                Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema),
                now.plusSeconds(60), "fixture-pin",
                org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.MATERIALIZED, SHA);
        String definitionJson = """
                {"source_snapshots":{"lake.raw.source":"42"},"source_query":"SELECT label FROM lake.raw.source",
                 "schema":{"label":"BIGINT"},
                 "lineage":["lake.raw.source"],"retention_until_epoch_ms":1893456000000,"read_strategy":"MATERIALIZED"}
                """;
        var hold = new DatasetSourceHold(definition.source(), SHA, "exact-source-selection", definition.pinOwner());
        var snapshots = vector ? Map.of("lake.raw.source", "42", "lake.raw.tags", "17") : Map.of("lake.raw.source", "42");
        var tags = new DatasetSourceHold(new Source("lake.raw.tags", "17", "LANCE", "tags-uuid",
                "s3://warehouse/tags", "tags-schema"), SHA, "exact-tags-selection", "tags-pin");
        if (vector) {
            definitionJson = """
                    {"source_snapshots":{"lake.raw.source":"42","lake.raw.tags":"17"},
                     "source_query":"SELECT s.label FROM lake.raw.source s JOIN lake.raw.tags t ON s.label=t.label",
                     "schema":{"label":"BIGINT"},"lineage":["lake.raw.source","lake.raw.tags"],
                     "retention_until_epoch_ms":1893456000000,"read_strategy":"MATERIALIZED"}
                    """;
        }
        if (privateTyped) {
            definitionJson = definitionJson.replace("BIGINT", "VECTOR(3)")
                    .replace("\"source_query\"", "\"private_typed_materialized_inventory_sha256\":\"" + SHA + "\",\"source_query\"");
        }
        var catalogVersion = new TrainingDatasetVersion(id, 1, "alice", snapshots,
                Map.of(), null, new byte[]{1}, SHA, FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                privateTyped ? "{\"label\":\"VECTOR(3)\"}" : "{\"label\":\"BIGINT\"}",
                "[\"lake.raw.source\"]", definitionJson, SHA, now);
        lifecycle.createWithSources(catalogVersion, definition, vector ? List.of(tags, hold) : List.of(hold), false, now);
        lifecycle.reservePublication(key, intent, now);
        lifecycle.confirmSourceHold(key, intent, hold, ignored -> {}, now);
        int partitions = cohort == Cohort.FAILED_PAGE ? 2 : 1;
        var job = privateTyped ? typedTrainingJob(id, now, partitions, snapshots) : job(id, now, partitions, snapshots);
        var binding = binding(job, typed);
        var operator = OperatorBinding.newBuilder().setOutputArtifact(binding)
                .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreWriteBytes(4096));
        if (privateTyped) {
            operator.setCapability(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.tabularExportTypedVectorPlanRef());
        }
        var bindings = OperatorBindingSet.newBuilder().addBindings(operator).build();
        var stage = GenerationStageGraph.StagePlan.of(0, partitions, GenerationPageKind.RELATIONAL_PARTITION,
                new byte[]{1}, GenerationStageTemplate.of(bindings.toByteArray(), List.of(), List.of()),
                vector ? snapshots.keySet().stream().sorted().toList() : List.of(), List.of(), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                GenerationGraphPurpose.RELATIONAL_EXPORT, List.of(stage), List.of(), List.of());
        var dispatch = GenerationDispatchSpecFactory.create(job.jobId(), graph, id.tenantId(), "alice", scope,
                new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
        var request = new CatalogExportRequest(id.tenantId(), CatalogExportKind.TRAINING_DATASET, id.catalogName(),
                id.schemaName(), id.datasetName(), 1, job.stagingGeneration(), job.artifactId(), job.jobId(),
                job.dependencySet().sha256(), "alice", now);
        var page = new GenerationPage(job.jobId(), "terminal-0", 0, 0, 0, GenerationPageKind.RELATIONAL_PARTITION,
                List.of(), List.of(), 3);
        var pages = partitions == 1 ? List.of(page) : List.of(page, new GenerationPage(job.jobId(), "terminal-1",
                0, 1, 1, GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 1));
        if (vector) {
            String storage = Base64.getEncoder().encodeToString(binding.getStorageAuthority().toByteArray());
            assertThatThrownBy(() -> lifecycle.bindExport(key, request, job, dispatch, pages, storage, now))
                    .hasMessageContaining("every enrolled source pin");
            lifecycle.confirmSourceHold(key, intent, tags, ignored -> {}, now);
            var wrongJob = job(id, now, partitions, Map.of("lake.raw.source", "42", "lake.raw.tags", "18"));
            assertThatThrownBy(() -> lifecycle.bindExport(key, request, wrongJob, dispatch, pages, storage, now))
                    .hasMessageContaining("frozen source vector");
            if (upgrade != null) {
                assertThatThrownBy(() -> lifecycle.bindExport(key, request, job, dispatch, pages, storage, now))
                        .rootCause().hasMessageContaining("Dataset lifecycle requires complete member proof");
                upgrade.run();
            }
            assertThat(lifecycle.find(key).orElseThrow().export()).isEmpty();
        }
        assertThat(lifecycle.bindExport(key, request, job, dispatch, pages,
                Base64.getEncoder().encodeToString(binding.getStorageAuthority().toByteArray()), now).state())
                .isEqualTo(TrainingDatasetState.PUBLISHING);
        if (upgrade != null) {
            // The same pinned vector must bind under V267. Upgrade the bound job before
            // dispatch, which now requires the independent multipart and execution journals.
            var bound = lifecycle.find(key).orElseThrow().export().orElseThrow();
            restoreHistoricalName(ds);
            org.flywaydb.core.Flyway.configure().dataSource(ds).locations("classpath:db/migration").load().migrate();
            assertThat(lifecycle.find(key).orElseThrow().export()).contains(bound);
        }
        try (var executions = new CoordinatorGenerationExecutionFixtures(ds)) {
            var anchor = executions.takeOwnership(id.tenantId(), job.jobId(), "dispatcher", 1);
            var lease = jobs.claimNextPage(id.tenantId(), job.jobId(), anchor, 1,
                    Duration.ofSeconds(30), now).orElseThrow();
            var owner = executions.reportedOwner(job.tenantId(), job.jobId(), 1);
            var first = new GenerationOutput("object-terminal-0", job.stagingUri() + "/terminal-0",
                    "TABULAR_DATA", "terminal-0", 0, GenerationOutputScope.WORK_UNIT, 7, cohort == Cohort.ZERO_ROWS ? 0 : 3,
                    SHA, "", "version-one");
            var second = new GenerationOutput("object-terminal-1", job.stagingUri() + "/terminal-1",
                    "TABULAR_DATA", "terminal-0", 1, GenerationOutputScope.WORK_UNIT, 9, 4, SHA, "", "version-two");
            var outputs = switch (cohort) {
                case ZERO_ROWS -> List.of(first);
                case BOUNDED -> java.util.stream.IntStream.range(0, 257).mapToObj(i -> new GenerationOutput(
                        "ordered-%04d".formatted(i), job.stagingUri() + "/ordered-" + i,
                        "TABULAR_DATA", "terminal-0", i, GenerationOutputScope.WORK_UNIT, 1, 1,
                        SHA, "", "version-" + i)).toList();
                default -> List.of(first, second);
            };
            byte[] report = report(job, lease, owner, outputs);
            // A validly checksummed receipt for another logical schema is still invalid.
            var wrongReport = TaskReport.parseFrom(report).toBuilder();
            var wrongWork = wrongReport.getArtifactWork().toBuilder().clearReportChecksum()
                    .setTabularOutputSchemaSha256(ByteString.copyFrom(new byte[32]));
            wrongWork.setReportChecksum(checksum(Sha256Digests.sha256().digest(wrongWork.build().toByteArray())));
            byte[] wrongReceipt = wrongReport.setArtifactWork(wrongWork).build().toByteArray();
            assertThatThrownBy(() -> jobs.completePage(new GenerationPageCompletion(job.tenantId(), job.jobId(),
                    lease.pageId(), lease.fencingToken(), lease.ownerEpoch(), wrongReceipt,
                    Sha256Digests.sha256Hex(wrongReceipt), outputs, Instant.now(), owner)))
                    .hasMessageContaining("physical schema");
            if (cohort == Cohort.ZERO_ROWS) {
                // Same original physical field, page, objects and valid report checksum,
                // but a VECTOR extension absent from the frozen logical commitment.
                byte[] uncommitted = uncommittedVectorSchema(report);
                assertThatThrownBy(() -> jobs.completePage(new GenerationPageCompletion(job.tenantId(), job.jobId(),
                        lease.pageId(), lease.fencingToken(), lease.ownerEpoch(), uncommitted,
                        Sha256Digests.sha256Hex(uncommitted), outputs, Instant.now(), owner)))
                        .hasMessageContaining("VECTOR");
                assertThat(jobs.findJob(job.tenantId(), job.jobId()).orElseThrow().completedPages()).isZero();
            }
            // The original complete evidence cannot be made into an accepted prefix.
            assertThatThrownBy(() -> jobs.completePage(new GenerationPageCompletion(job.tenantId(), job.jobId(),
                    lease.pageId(), lease.fencingToken(), lease.ownerEpoch(), report, Sha256Digests.sha256Hex(report),
                    List.of(second), Instant.now(), owner))).hasMessageContaining("cohort differs");
            assertThat(jobs.findJob(job.tenantId(), job.jobId()).orElseThrow().completedPages()).isZero();
            assertThat(jobs.completePage(new GenerationPageCompletion(job.tenantId(), job.jobId(), lease.pageId(),
                    lease.fencingToken(), lease.ownerEpoch(), report, Sha256Digests.sha256Hex(report),
                    outputs, Instant.now(), owner))).isTrue();
            var expected = typed ? outputs.stream().map(output -> output.withExactRevision(
                    new ExactObjectRevision(StorageType.S3, SHA, java.net.URI.create(output.opaqueUri())
                            .getRawPath().substring(1), output.s3VersionId(), output.sizeBytes()))).toList() : outputs;
            if (cohort == Cohort.FAILED_PAGE) {
                var failed = jobs.claimNextPage(id.tenantId(), job.jobId(), anchor, 1,
                        Duration.ofSeconds(30), Instant.now()).orElseThrow();
                assertThat(jobs.failPage(failed, "second Worker failed before reporting output", Instant.now())).isTrue();
                assertThat(jobs.findJob(id.tenantId(), job.jobId()).orElseThrow().state()).isEqualTo(GenerationJobState.FAILED);
                lifecycle.retire(key, now);
                executions.ownership("dispatcher").release(new GenerationJobKey(job.tenantId(), job.jobId()));
                var release = lifecycle.claimSourceReleases(key, now.plusSeconds(61)).get(0);
                lifecycle.acknowledgeSourceRelease(release, now.plusSeconds(61));
                var receipts = lifecycle.artifactReclaimCandidates(key, 2, now.plusSeconds(61), Optional.empty());
                assertThat(receipts).extracting(ArtifactReclaim::exactRevision)
                        .containsExactly(expected.get(0).exactRevision(), expected.get(1).exactRevision());
                changeRevisionScope(ds, "b".repeat(64));
                assertThatThrownBy(() -> lifecycle.artifactReclaimCandidates(key, 2, now.plusSeconds(61), Optional.empty()))
                        .hasMessageContaining("immutable authority");
                changeRevisionScope(ds, SHA);
                changeSecondRows(ds, 5);
                assertThatThrownBy(() -> lifecycle.artifactReclaimCandidates(key, 2, now.plusSeconds(61), Optional.empty()))
                        .hasMessageContaining("original Worker object");
                changeSecondRows(ds, 4);
                for (var receipt : receipts) {
                    reserve(lifecycle, key, receipt, now.plusSeconds(61));
                    assertThat(lifecycle.recordArtifactReclaimed(key, observed(receipt), now.plusSeconds(61))).isTrue();
                }
                assertThat(lifecycle.finishRetirement(key, now.plusSeconds(61)).state()).isEqualTo(TrainingDatasetState.RETIRING);
                return;
            }
            assertThat(jobs.loadCompleteOutputs(job.tenantId(), job.jobId())).containsExactlyElementsOf(expected);
            var publisher = executions.takeOwnership(id.tenantId(), job.jobId(), "publisher", 2);
            var claim = jobs.claimReadyForPublication(id.tenantId(), job.jobId(), publisher, 2,
                    Duration.ofSeconds(30), Instant.now()).orElseThrow();
            if (cohort == Cohort.UNPUBLISHED) {
                assertThat(jobs.cancelPublicationClaim(claim, "publisher", 2, "cancel pending publish", now)).isTrue();
                assertThat(jobs.findJob(id.tenantId(), job.jobId()).orElseThrow().state())
                        .isEqualTo(GenerationJobState.CANCELLED);
                retireCohort(lifecycle, key, job, executions, now);
                var receipts = lifecycle.artifactReclaimCandidates(key, 1, now.plusSeconds(61), Optional.empty());
                assertThat(receipts).singleElement().satisfies(receipt ->
                        assertThat(receipt.exactRevision()).isEqualTo(expected.get(0).exactRevision()));
                reserve(lifecycle, key, receipts.get(0), now.plusSeconds(61));
                assertThat(lifecycle.recordArtifactReclaimed(key, observed(receipts.get(0)),
                        now.plusSeconds(61))).isTrue();
                assertThat(lifecycle.artifactReclaimCandidates(key, 1, now.plusSeconds(61), Optional.empty()))
                        .singleElement().satisfies(receipt ->
                                assertThat(receipt.exactRevision()).isEqualTo(expected.get(1).exactRevision()));
                return;
            }
            if (cohort != Cohort.CURRENT && cohort != Cohort.PROTECTED_VECTOR && cohort != Cohort.FOREIGN_MEDIA) {
                artifacts.tabularPublications(ds).publishClaimed(claim, "publisher", 2, Instant.now());
                var manifest = jobs.findPublishedGeneration(id.tenantId(), job.artifactId(), job.stagingGeneration(),
                        job.sourceSnapshot()).orElseThrow();
                if (privateTyped) {
                    lifecycle.markPublished(key, manifest, intent, ignored -> {}, now);
                    var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(ds);
                    var anchorRead = anchors.tryAcquireLimitedQuery("typed-private-read", "coordinator", "qualification",
                            Duration.ofMinutes(1), id.tenantId(), 4).orElseThrow().anchor();
                    var read = new TrainingDatasetLifecycleStore.ReadRequest(key, manifest.manifestSha256(), "alice",
                            "typed-private-read", 0, 2, List.of("label"), "worker", "worker-incarnation",
                            anchorRead.ownerId(), anchorRead.ownerIncarnation(), anchorRead.fencingToken(), now.plusSeconds(30));
                    assertThatThrownBy(() -> lifecycle.prepareRead(read, intent, now))
                            .hasMessageContaining("no public read lease");
                    assertThat(lifecycle.prepareMaterializedQualificationRead(read, intent, now).state())
                            .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.PREPARING);
                    try (var connection = ds.getConnection(); var statement = connection.prepareStatement(
                            "UPDATE training_dataset_read_leases SET read_purpose='PUBLIC' WHERE read_id=?")) {
                        statement.setString(1, read.readId());
                        assertThatThrownBy(statement::executeUpdate).hasMessageContaining("no public read lease");
                    }
                    assertThat(lifecycle.activateRead(read, now)).isTrue();
                    assertThat(lifecycle.findReadByExecution(read.readId()).orElseThrow().state())
                            .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
                    return;
                }
                if (cohort == Cohort.BOUNDED) {
                    lifecycle.markPublished(key, manifest, intent, ignored -> {}, now);
                    verifyOrdinaryBoundedIndexedRanges(lifecycle, key, manifest, intent, expected, now);
                    executions.ownership("publisher").release(new GenerationJobKey(job.tenantId(), job.jobId()));
                    DatasetRetentionPollOracle.verify(ds, lifecycle, jobs, key, manifest, now);
                    return;
                }
                if (cohort == Cohort.ZERO_ROWS) {
                    assertThat(manifest.rowCount()).isZero();
                    lifecycle.markPublished(key, manifest, intent, ignored -> {}, now);
                    var reopened = DataCatalogStores.trainingDatasets(ds, jobs, artifacts.authority(),
                            new JdbcExecutionTransactionFence());
                    var schemaReceipt = reopened.emptyResultSchema(key, manifest, intent, now);
                    var ipc = java.util.Base64.getDecoder().decode(schemaReceipt.ipcBase64());
                    assertThat(schemaReceipt.logicalSchemaSha256()).isEqualTo(definition.outputSchemaSha256());
                    assertThat(schemaReceipt.ipcSha256()).isEqualTo(Sha256Digests.sha256Hex(ipc));
                    assertThat(org.pangrova.protocol.arrow.SchemaOnlyIpc.open(ipc, 1024 * 1024))
                            .isEqualTo(fixtureArrowSchema());
                    assertThatThrownBy(() -> reopened.emptyResultSchema(key, manifest, intent, now.plusSeconds(61)))
                            .isInstanceOf(RuntimeException.class);
                    retireCohort(lifecycle, key, job, executions, now);
                    assertThatThrownBy(() -> reopened.emptyResultSchema(key, manifest, intent, now))
                            .isInstanceOf(RuntimeException.class);
                    var receipts = lifecycle.artifactReclaimCandidates(key, 1, now.plusSeconds(61), Optional.empty());
                    assertThat(receipts).singleElement().satisfies(receipt ->
                            assertThat(receipt.exactRevision()).isEqualTo(expected.get(0).exactRevision()));
                    reserve(lifecycle, key, receipts.get(0), now.plusSeconds(61));
                    assertThat(lifecycle.recordArtifactReclaimed(key, observed(receipts.get(0)),
                            now.plusSeconds(61))).isTrue();
                    assertThat(lifecycle.finishRetirement(key, now.plusSeconds(61)).state()).isEqualTo(TrainingDatasetState.RETIRED);
                } else {
                    retireCohort(lifecycle, key, job, executions, now);
                    verifyHistoricalReclaim(ds, catalogVersion, definition, hold, intent,
                            lifecycle.find(key).orElseThrow().export().orElseThrow(), manifest, now);
                }
                return;
            }
            // Publication independently validates the original accepted report, not only cached output rows.
            changeSecondRows(ds, 5);
            assertThatThrownBy(() -> artifacts.tabularPublications(ds).publishClaimed(claim, "publisher", 2, Instant.now()))
                    .hasMessageContaining("cohort differs");
            changeSecondRows(ds, 4);
            if (typed) {
                requireTypedConstraints(ds);
                changeRevisionScope(ds, "b".repeat(64));
                assertThatThrownBy(() -> artifacts.tabularPublications(ds).publishClaimed(
                        claim, "publisher", 2, Instant.now())).hasMessageContaining("cohort differs");
                changeRevisionScope(ds, SHA);
            }
            artifacts.tabularPublications(ds).publishClaimed(claim, "publisher", 2, Instant.now());
            var manifest = jobs.findPublishedGeneration(job.tenantId(), job.artifactId(), job.stagingGeneration(),
                    job.sourceSnapshot()).orElseThrow();
            assertThat(TabularExportManifestCodec.verifyAndOrder(manifest,
                    jobs.loadCompleteOutputs(job.tenantId(), job.jobId()))).containsExactlyElementsOf(expected);
            assertThat(manifest.rowCount()).isEqualTo(7);
            assertThat(manifest.objectCount()).isEqualTo(2);
            assertThat(TabularExportManifestCodec.planRange(manifest, expected, 2, 5))
                    .containsExactly(new TabularExportManifestCodec.ObjectRange(expected.get(0), 2, 3),
                            new TabularExportManifestCodec.ObjectRange(expected.get(1), 0, 2));
            assertThat(lifecycle.publicationCandidates(10, now)).contains(key);
            var published = publishWithConcurrentMetadataPolls(ds, lifecycle, key, manifest, intent, expected);
            assertThat(published.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
            assertThat(published.published().orElseThrow().schemaSha256())
                    .isEqualTo(definition.outputSchemaSha256()).isNotEqualTo(manifest.schemaSha256());
            var indexed = lifecycle.indexedPage(key, manifest, intent, 2, 7, 16, 2, Instant.now());
            assertThat(indexed.stop()).isEqualTo(7);
            assertThat(indexed.fullObjectBytes()).isEqualTo(16);
            assertThat(indexed.ranges()).containsExactly(new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore
                    .IndexedRange(expected.get(0), 2, 3), new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore
                    .IndexedRange(expected.get(1), 0, 4));
            var reopened = DataCatalogStores.trainingDatasets(ds, jobs, artifacts.authority(),
                    new JdbcExecutionTransactionFence());
            var pageOne = reopened.indexedPage(key, manifest, intent, 2, 7, 8, 2, Instant.now());
            assertThat(pageOne.stop()).isEqualTo(3);
            assertThat(lifecycle.indexedPage(key, manifest, intent, pageOne.stop(), 7, 9, 2, Instant.now())
                    .ranges()).containsExactly(new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore
                    .IndexedRange(expected.get(1), 0, 4));
            // An indexed read revalidates the selected receipt and rejects mutated metadata.
            if (typed) {
                changeRevisionScope(ds, "b".repeat(64));
                assertThatThrownBy(() -> lifecycle.indexedPage(key, manifest, intent, 3, 7, 16, 2, Instant.now()))
                        .isInstanceOf(RuntimeException.class);
                changeRevisionScope(ds, SHA);
            }
            changeSecondRows(ds, 5);
            assertThatThrownBy(() -> lifecycle.indexedPage(key, manifest, intent, 3, 7, 16, 2, Instant.now()))
                    .isInstanceOf(RuntimeException.class);
            changeSecondRows(ds, 4);
            try (var connection = ds.getConnection(); var mutation = connection.createStatement()) {
                // Simulate a pre-V164 published version: one authorized first read rebuilds atomically.
                mutation.executeUpdate("DELETE FROM training_dataset_read_segments WHERE tenant_id='training-tenant'");
                mutation.executeUpdate("UPDATE training_dataset_lifecycle SET range_index_root=NULL,"
                        + "range_index_segments=NULL WHERE tenant_id='training-tenant'");
            }
            assertThat(lifecycle.indexedPage(key, manifest, intent, 2, 7, 16, 2, Instant.now())).isEqualTo(indexed);
            try (var connection = ds.getConnection(); var mutation = connection.createStatement()) {
                // A missing segment must not silently trigger a rebuild or expose a noncontiguous range.
                mutation.executeUpdate("DELETE FROM training_dataset_read_segments WHERE tenant_id='training-tenant'"
                        + " AND segment_index=0");
            }
            assertThatThrownBy(() -> lifecycle.indexedPage(key, manifest, intent, 2, 7, 16, 2, Instant.now()))
                    .hasMessageContaining("missing or reordered segment");
            lifecycle.retire(key, now);
            assertThatThrownBy(() -> lifecycle.indexedPage(key, manifest, intent, 3, 7, 16, 2, Instant.now()))
                    .hasMessageContaining("no longer readable");
            assertThat(lifecycle.claimSourceReleases(key, now.plusSeconds(61))).isEmpty();
            executions.ownership("publisher").release(new GenerationJobKey(job.tenantId(), job.jobId()));
            var releases = lifecycle.claimSourceReleases(key, now.plusSeconds(61));
            assertThat(releases).hasSize(snapshots.size());
            assertThat(lifecycle.find(key).orElseThrow().pinState()).isEqualTo(TrainingDatasetPinState.RELEASING);
            try (var c = ds.getConnection(); var query = c.createStatement(); var rows = query.executeQuery(
                    "SELECT state FROM tabular_export_generations WHERE tenant_id='training-tenant'")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("RETIRED");
            }
            assertThat(lifecycle.artifactReclaimCandidates(key, 10, now.plusSeconds(61), Optional.empty())).isEmpty();
            try (var connection = ds.getConnection(); var mutation = connection.createStatement()) {
                assertThatThrownBy(() -> mutation.executeUpdate("""
                        UPDATE artifact_build_outputs SET training_reclaimed_at=CURRENT_TIMESTAMP+INTERVAL '1 day',
                            training_reclaim_observation='ALREADY_ABSENT',training_reclaim_absence_reason='NO_SUCH_KEY'
                        WHERE tenant_id='training-tenant' AND object_ordinal=0
                        """)).hasMessageContaining("requires a drained original retirement");
            }
            for (var release : releases) lifecycle.acknowledgeSourceRelease(release, now.plusSeconds(61));
            var reclaims = lifecycle.artifactReclaimCandidates(key, 10, now.plusSeconds(61), Optional.empty());
            assertThat(reclaims).hasSize(2);
            changeSecondRows(ds, 5);
            assertThat(lifecycle.artifactReclaimCandidates(key, 1, now.plusSeconds(61), Optional.empty()))
                    .containsExactly(reclaims.get(0));
            assertThatThrownBy(() -> lifecycle.artifactReclaimCandidates(key, 2, now.plusSeconds(61), Optional.empty()))
                    .hasMessageContaining("differs from its publication");
            assertThat(lifecycle.artifactReclaimCurrent(key, reclaims.get(1), now.plusSeconds(61))).isFalse();
            assertThat(lifecycle.recordArtifactReclaimed(key, observed(reclaims.get(1)), now.plusSeconds(61))).isFalse();
            try (var connection = ds.getConnection(); var mutation = connection.createStatement()) {
                // A separate update changed the output after membership was sealed and all readers drained.
                assertThatThrownBy(() -> mutation.executeUpdate("""
                        UPDATE artifact_build_outputs SET training_reclaimed_at=CURRENT_TIMESTAMP+INTERVAL '1 day',
                            training_reclaim_observation='ALREADY_ABSENT',training_reclaim_absence_reason='NO_SUCH_KEY'
                        WHERE tenant_id='training-tenant' AND object_ordinal=1
                        """)).hasMessageContaining("requires a drained original retirement");
            }
            changeSecondRows(ds, 4);
            try (var c = ds.getConnection(); var statement = c.createStatement()) {
                assertThatThrownBy(() -> statement.executeUpdate("""
                        UPDATE artifact_build_outputs SET training_reclaimed_at=CURRENT_TIMESTAMP
                        WHERE tenant_id='training-tenant' AND object_ordinal=0
                        """)).hasMessageContaining("requires evidence for the original exact output");
                assertThatThrownBy(() -> statement.executeUpdate(
                        "DELETE FROM training_dataset_reclaim_members WHERE tenant_id='training-tenant'"))
                        .hasMessageContaining("reclaim index is immutable");
                assertThatThrownBy(() -> statement.executeUpdate("""
                        DELETE FROM artifact_build_outputs WHERE tenant_id='training-tenant' AND object_ordinal=1
                        """)).isInstanceOf(java.sql.SQLException.class);
            }
            var output = reclaims.get(0);
            assertThat(output.s3VersionId()).isEqualTo("version-one");
            assertThat(output.exactRevision()).isEqualTo(expected.get(0).exactRevision());
            if (typed) {
                assertThat(lifecycle.recordArtifactReclaimed(key, observed(new ArtifactReclaim(output.jobId(),
                        output.pageId(), output.objectId(), output.uri(), output.sizeBytes(), output.checksumSha256(),
                        output.s3VersionId())), now.plusSeconds(61))).isFalse();
            }
            assertThat(lifecycle.recordArtifactReclaimed(key, observed(new ArtifactReclaim(
                    output.jobId(), output.pageId(),
                    output.objectId(), output.uri(), output.sizeBytes(), output.checksumSha256(), "wrong-version")),
                    now.plusSeconds(61))).isFalse();
            assertThat(lifecycle.finishRetirement(key, now.plusSeconds(61)).state()).isEqualTo(TrainingDatasetState.RETIRING);
            if (cohort == Cohort.FOREIGN_MEDIA) {
                // Original API calls, independent SQL transactions; establish a real blocked waiter before release.
                var revision = output.exactRevision().orElseThrow();
                var pool = Executors.newFixedThreadPool(2);
                try (var pin = ds.getConnection()) {
                    pin.setAutoCommit(false);
                    addDatasetMediaOwner(pin, "foreign-export-media", revision,
                            java.net.URI.create(output.uri()).getAuthority(), true);
                    int pinOwner = backendPid(pin);
                    var reserve = pool.submit(() -> lifecycle.reserveArtifactReclaim(key, output,
                            revision, now.plusSeconds(61)));
                    awaitBlockedBy(ds, pinOwner);
                    pin.commit();
                    assertThat(reserve.get(10, TimeUnit.SECONDS)).isFalse();
                    assertThat(lifecycle.recordArtifactReclaimed(key, observed(output), now.plusSeconds(61))).isFalse();
                    var other = reclaims.get(1);
                    var otherRevision = other.exactRevision().orElseThrow();
                    // A fixture-only gate pauses the real reservation transaction inside its row update,
                    // after the real physical custody lock was acquired but before it has committed.
                    try (var gate = ds.getConnection(); var sql = gate.createStatement()) {
                        sql.execute("""
                                CREATE FUNCTION pause_training_handoff() RETURNS trigger LANGUAGE plpgsql AS $$
                                BEGIN PERFORM pg_advisory_xact_lock(718204805); RETURN NEW; END $$;
                                CREATE TRIGGER test_pause_training_handoff BEFORE UPDATE ON artifact_build_outputs
                                    FOR EACH ROW WHEN (OLD.training_reclaim_reserved_at IS NULL
                                        AND NEW.training_reclaim_reserved_at IS NOT NULL)
                                    EXECUTE FUNCTION pause_training_handoff();
                                """);
                        sql.execute("SELECT pg_advisory_lock(718204805)");
                        var handoff = pool.submit(() -> lifecycle.reserveArtifactReclaim(key, other,
                                otherRevision, now.plusSeconds(61)));
                        int reclaimer = awaitBlockedBy(ds, backendPid(gate));
                        var late = pool.submit(() -> rejectLateMediaPin(ds, other, otherRevision));
                        awaitBlockedBy(ds, reclaimer);
                        sql.execute("SELECT pg_advisory_unlock(718204805)");
                        assertThat(handoff.get(10, TimeUnit.SECONDS)).isTrue();
                        assertThat(late.get(10, TimeUnit.SECONDS)).isTrue();
                        sql.execute("DROP TRIGGER test_pause_training_handoff ON artifact_build_outputs");
                        sql.execute("DROP FUNCTION pause_training_handoff()");
                    }
                    assertThat(lifecycle.reserveArtifactReclaim(key, other, otherRevision, now.plusSeconds(61)))
                            .isTrue();
                    try (var c = ds.getConnection(); var sql = c.createStatement()) {
                        assertThatThrownBy(() -> sql.executeUpdate("""
                                UPDATE artifact_build_outputs SET training_reclaim_reserved_at=NULL
                                WHERE tenant_id='training-tenant' AND object_ordinal=1
                                """)).hasMessageContaining("handoff is immutable");
                    }
                    assertThat(lifecycle.recordArtifactReclaimed(key, observed(other), now.plusSeconds(61)))
                            .isTrue();
                    assertThat(lifecycle.recordArtifactReclaimed(key, observed(other), now.plusSeconds(61)))
                            .isTrue();
                } finally {
                    pool.shutdownNow();
                }
                return;
            }
            // Simulates the exact provider's deletion/absence ACK; separate S3 SDK fixture tests the actual mutation.
            var ack = observed(output);
            assertThat(lifecycle.recordArtifactReclaimed(key, ack, now.plusSeconds(61))).isFalse();
            reserve(lifecycle, key, output, now.plusSeconds(61));
            if (!typed) {
                try (var pin = ds.getConnection()) {
                    pin.setAutoCommit(false);
                    var physical = ack.evidence().revision();
                    assertThatThrownBy(() -> addDatasetMediaOwner(pin, "legacy-export-late", physical,
                            java.net.URI.create(output.uri()).getAuthority(), true)).hasMessageContaining("held by exact cleanup");
                    pin.rollback();
                    addDatasetMediaOwner(pin, "legacy-export-distinct-bucket", physical, "other-bucket", true);
                    pin.commit();
                }
            }
            assertThat(lifecycle.recordArtifactReclaimed(key, ack, now.plusSeconds(61))).isTrue();
            var conflicting = new TrainingDatasetLifecycleStore.ArtifactReclaimCompletion(output,
                    new org.pangrova.common.file.ExactObjectReclaimEvidence(ack.evidence().revision(),
                            output.checksumSha256(), ack.evidence().observation(),
                            org.pangrova.common.enums.ExactObjectAbsenceReason.NO_SUCH_KEY));
            assertThat(lifecycle.recordArtifactReclaimed(key, conflicting, now.plusSeconds(61))).isFalse();
            try (var c = ds.getConnection(); var statement = c.createStatement()) {
                assertThatThrownBy(() -> statement.executeUpdate("""
                        UPDATE artifact_build_outputs SET training_reclaim_absence_reason='NO_SUCH_KEY'
                        WHERE tenant_id='training-tenant' AND training_reclaimed_at IS NOT NULL
                        """)).hasMessageContaining("absence receipt is immutable");
                assertThatThrownBy(() -> statement.executeUpdate("""
                        UPDATE artifact_build_outputs SET training_reclaimed_at=NULL,
                            training_reclaim_absence_reason=NULL,training_reclaim_observation=NULL
                        WHERE tenant_id='training-tenant' AND training_reclaimed_at IS NOT NULL
                        """)).hasMessageContaining("absence receipt is immutable");
            }
            assertThat(lifecycle.recordArtifactReclaimed(key, ack, now.plusSeconds(61))).isTrue();
            assertThat(lifecycle.finishRetirement(key, now.plusSeconds(61)).state()).isEqualTo(TrainingDatasetState.RETIRING);
            reserve(lifecycle, key, reclaims.get(1), now.plusSeconds(61));
            assertThat(lifecycle.recordArtifactReclaimed(key, observed(reclaims.get(1)), now.plusSeconds(61))).isTrue();
            assertThat(lifecycle.finishRetirement(key, now.plusSeconds(61)).state()).isEqualTo(TrainingDatasetState.RETIRED);
            assertThat(lifecycle.artifactReclaimCandidates(key, 10, now.plusSeconds(61), Optional.empty())).isEmpty();
        }
    }

    private static void reserve(TrainingDatasetLifecycleStore lifecycle, Key key, ArtifactReclaim receipt,
            Instant now) {
        assertThat(lifecycle.reserveArtifactReclaim(key, receipt, observed(receipt).evidence().revision(), now))
                .isTrue();
    }

    private static void retireCohort(TrainingDatasetLifecycleStore lifecycle, Key key, GenerationJob job,
            CoordinatorGenerationExecutionFixtures executions, Instant now) {
        lifecycle.retire(key, now);
        executions.ownership("publisher").release(new GenerationJobKey(job.tenantId(), job.jobId()));
        var claim = lifecycle.claimSourceReleases(key, now.plusSeconds(61)).get(0);
        lifecycle.acknowledgeSourceRelease(claim, now.plusSeconds(61));
    }

    private static void verifyHistoricalReclaim(DataSource publisher, TrainingDatasetVersion catalogVersion,
            Definition definition, DatasetSourceHold hold, Intent intent, TrainingDatasetLifecycleStore.Export export,
            GenerationManifest manifest, Instant now) throws Exception {
        var ds = historicalLifecycle("239");
        var key = definition.key();
        var expired = now.plusSeconds(61);
        GenerationAuthorityFixtures.provision(ds, key.id().tenantId(), intent.principal(), intent.authorizationScope());
        var stores = ModelAuthorityFixtures.artifacts();
        var lifecycle = DataCatalogStores.trainingDatasets(ds, stores.builds(ds), stores.authority(),
                new JdbcExecutionTransactionFence());
        lifecycle.createWithSources(catalogVersion, definition, List.of(hold), false, now);
        lifecycle.reservePublication(key, intent, now);
        lifecycle.confirmSourceHold(key, intent, hold, ignored -> {}, now);
        restorePublishedExport(publisher, ds, manifest, export);
        assertThat(lifecycle.find(key).orElseThrow().export()).contains(export);
        lifecycle.retire(key, now);
        var claims = lifecycle.claimSourceReleases(key, expired);
        assertThat(claims).hasSize(1);
        lifecycle.acknowledgeSourceRelease(claims.get(0), expired);
        restoreHistoricalName(ds);
        // At V239 an acknowledged object keeps all original metadata, including its S3 revision.
        try (var c = ds.getConnection(); var update = c.prepareStatement("""
                UPDATE artifact_build_outputs SET training_reclaimed_at=?
                WHERE tenant_id='training-tenant' AND object_ordinal=1
                """)) {
            update.setTimestamp(1, java.sql.Timestamp.from(expired));
            assertThat(update.executeUpdate()).isOne();
        }
        org.flywaydb.core.Flyway.configure().dataSource(ds).locations("classpath:db/migration").load().migrate();
        assertThatThrownBy(() -> lifecycle.artifactReclaimCandidates(key, 1, expired, Optional.empty()))
                .hasMessageContaining("needs its manifest");
        changeSecondRows(ds, 5);
        assertThatThrownBy(() -> lifecycle.artifactReclaimCandidates(key, 1, expired, Optional.of(manifest)))
                .hasMessageContaining("differs from published metadata");
        changeSecondRows(ds, 4);
        var page = lifecycle.artifactReclaimCandidates(key, 1, expired, Optional.of(manifest));
        assertThat(page).singleElement().satisfies(receipt -> assertThat(receipt.s3VersionId()).isEqualTo("version-one"));
        // Lost delete reply: reopening the database returns the same bounded page without rebuilding the seal.
        var artifacts = ModelAuthorityFixtures.artifacts();
        var restarted = DataCatalogStores.trainingDatasets(ds, artifacts.builds(ds), artifacts.authority(),
                new JdbcExecutionTransactionFence());
        assertThat(restarted.artifactReclaimCandidates(key, 1, expired, Optional.empty())).isEqualTo(page);
        assertThat(restarted.reserveArtifactReclaim(key, page.get(0), observed(page.get(0)).evidence().revision(),
                expired)).isTrue();
        assertThat(restarted.recordArtifactReclaimed(key, observed(page.get(0)), expired)).isTrue();
        assertThat(restarted.recordArtifactReclaimed(key, observed(page.get(0)), expired)).isTrue();
        assertThat(restarted.finishRetirement(key, expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
    }

    /** Restore the publisher's exact job, page report, revisions and manifest under V239 constraints. */
    private static void restorePublishedExport(DataSource publisher, DataSource historical,
            GenerationManifest manifest, TrainingDatasetLifecycleStore.Export export) throws java.sql.SQLException {
        try (var source = publisher.getConnection(); var destination = historical.getConnection()) {
            destination.setAutoCommit(false);
            for (String table : List.of("artifact_build_jobs", "artifact_execution_routes",
                    "artifact_build_dependencies", "artifact_build_dispatch_specs", "catalog_export_requests",
                    "artifact_build_pages", "artifact_build_outputs", "tabular_export_generations")) {
                try (var read = source.prepareStatement("SELECT jsonb_agg(t)::text FROM " + table
                        + " t WHERE tenant_id=? AND job_id=?");
                        var insert = destination.prepareStatement("INSERT INTO " + table
                                + " SELECT * FROM jsonb_populate_recordset(NULL::" + table + ", CAST(? AS jsonb))")) {
                    read.setString(1, manifest.tenantId());
                    read.setString(2, manifest.jobId());
                    try (var rows = read.executeQuery()) {
                        assertThat(rows.next()).isTrue();
                        insert.setString(1, rows.getString(1));
                        int expected = switch (table) {
                            case "artifact_build_dependencies", "artifact_build_outputs" -> 2;
                            default -> 1;
                        };
                        assertThat(insert.executeUpdate()).isEqualTo(expected);
                    }
                }
            }
            try (var bind = destination.prepareStatement("""
                    UPDATE training_dataset_lifecycle SET artifact_id=?,generation=?,job_id=?,storage_authority_bytes=?
                    WHERE tenant_id=? AND state='PUBLISHING' AND pin_state='PINNED' AND job_id IS NULL
                    """)) {
                bind.setString(1, export.artifactId());
                bind.setString(2, export.generation());
                bind.setString(3, export.jobId());
                bind.setBytes(4, Base64.getDecoder().decode(export.storageAuthorityBase64()));
                bind.setString(5, manifest.tenantId());
                assertThat(bind.executeUpdate()).isOne();
            }
            destination.commit();
        }
    }

    private static TrainingDatasetLifecycleStore.Version publishWithConcurrentMetadataPolls(
            DataSource source, TrainingDatasetLifecycleStore lifecycle, Key key, GenerationManifest manifest,
            Intent intent, List<GenerationOutput> expected) throws Exception {
        var before = lifecycle.find(key).orElseThrow();
        assertThat(before.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        org.pangrova.server.coordinator.http.endpoint.DatasetPublicationMetadataOracle.verify(before, manifest);
        // The old complete-output reader enforced the successful-pages barrier.
        // A consistency failure must still reject publication before admitting receipts.
        changeExpectedPages(source, 2);
        try {
            assertThatThrownBy(() -> lifecycle.markPublished(key, manifest, intent,
                    ignored -> { throw new AssertionError("An incomplete export cannot inspect receipts"); }, Instant.now()))
                    .hasMessageContaining("incomplete work pages");
            assertThat(lifecycle.find(key)).contains(before);
        } finally {
            changeExpectedPages(source, 1);
        }
        // A scope validator failure rolls back the complete index/publication transaction.
        assertThatThrownBy(() -> lifecycle.markPublished(key, manifest, intent,
                ignored -> { throw new IllegalStateException("Fixture scope rejected"); }, Instant.now()))
                .hasMessageContaining("Fixture scope rejected");
        assertThat(lifecycle.find(key)).contains(before);
        try (var connection = source.getConnection(); var query = connection.createStatement();
                var rows = query.executeQuery("SELECT count(*) FROM training_dataset_read_segments")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isZero();
        }
        int callers = 4;
        var ready = new CountDownLatch(callers);
        var start = new CountDownLatch(1);
        var validations = new AtomicInteger();
        var executor = Executors.newFixedThreadPool(callers);
        try {
            var results = new java.util.ArrayList<Future<TrainingDatasetLifecycleStore.Version>>();
            for (int i = 0; i < callers; i++) {
                results.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(30, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Concurrent publication callers did not arrive");
                    }
                    return lifecycle.markPublished(key, manifest, intent, output -> {
                        assertThat(expected).contains(output);
                        validations.incrementAndGet();
                    }, Instant.now());
                }));
            }
            assertThat(ready.await(30, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            var published = results.get(0).get(30, TimeUnit.SECONDS);
            for (var result : results) {
                assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo(published);
            }
            assertThat(validations).hasValue(expected.size());
            assertThat(lifecycle.markPublished(key, manifest, intent,
                    ignored -> { throw new AssertionError("Identical indexed replay cannot scan receipts"); },
                    Instant.now())).isEqualTo(published);
            org.pangrova.server.coordinator.http.endpoint.DatasetPublicationMetadataOracle.verify(published, manifest);
            return published;
        } finally {
            start.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void changeExpectedPages(DataSource source, int expected) throws Exception {
        try (var connection = source.getConnection(); var update = connection.prepareStatement(
                "UPDATE artifact_build_jobs SET expected_pages=? WHERE tenant_id='training-tenant'")) {
            update.setInt(1, expected);
            assertThat(update.executeUpdate()).isOne();
        }
    }

    private static void changeSecondRows(DataSource source, long rows) throws Exception {
        try (var c = source.getConnection(); var update = c.prepareStatement(
                "UPDATE artifact_build_outputs SET row_count=? WHERE tenant_id='training-tenant' AND object_ordinal=1")) {
            update.setLong(1, rows);
            assertThat(update.executeUpdate()).isEqualTo(1);
        }
    }

    private static void requireTypedConstraints(DataSource ds) throws Exception {
        try (var connection = ds.getConnection(); var mutation = connection.createStatement()) {
            assertThatThrownBy(() -> mutation.executeUpdate("UPDATE artifact_build_outputs"
                    + " SET exact_revision_version=NULL WHERE tenant_id='training-tenant'"))
                    .isInstanceOf(java.sql.SQLException.class);
            assertThatThrownBy(() -> mutation.executeUpdate("UPDATE artifact_build_outputs"
                    + " SET exact_revision_version='different' WHERE tenant_id='training-tenant'"))
                    .isInstanceOf(java.sql.SQLException.class);
        }
    }

    private static void changeRevisionScope(DataSource source, String scope) throws Exception {
        try (var connection = source.getConnection(); var update = connection.prepareStatement(
                "UPDATE artifact_build_outputs SET exact_revision_scope_sha256=?"
                        + " WHERE tenant_id='training-tenant' AND object_ordinal=1")) {
            update.setString(1, scope);
            assertThat(update.executeUpdate()).isEqualTo(1);
        }
    }

    private static ArtifactWriteBinding binding(GenerationJob job, boolean typed) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogIncarnationId("source-catalog").setCatalogRevision(1)
                .setConfigurationFingerprint(checksum(java.util.HexFormat.of().parseHex(SHA))).build();
        var output = ArtifactWriteBinding.newBuilder().setArtifactId(job.artifactId()).setArtifactType(job.artifactType())
                .setGeneration(job.stagingGeneration()).setSourceId(job.sourceId()).setSourceSnapshot(job.sourceSnapshot())
                .setStagingUri(job.stagingUri()).setStorageAuthority(ArtifactStorageAuthority.newBuilder()
                        .setCatalog(catalog).setRootUri(job.stagingUri()).setRequireS3Version(true))
                .setTabularOutputCohort(TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)
                .setTabularOutputSchema(trainingSchema())
                .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT)
                .setEmptyPartitionPolicy(ArtifactEmptyPartitionPolicy.ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS)
                .setFormat(ArtifactFormatRef.newBuilder().setFormatId(job.formatId()).setMajorVersion(job.formatMajor())
                        .setMinorVersion(job.formatMinor()).setSchemaSha256(ByteString.copyFrom(
                                java.util.HexFormat.of().parseHex(job.schemaSha256()))).setWriterBuildId(job.writerBuildId()))
                .setDependencySetChecksum(checksum(java.util.HexFormat.of().parseHex(job.dependencySet().sha256())));
        if (job.dependencySet().tabularInputs().orElseThrow().logicalTypesSha256().isPresent()) {
            output.setTabularOutputSchema(typedTrainingSchema()).addAllTabularOutputLogicalTypes(typedColumns());
        }
        if (typed) {
            output.getStorageAuthorityBuilder().setExactRevisionScopeSha256(
                    ByteString.copyFrom(java.util.HexFormat.of().parseHex(SHA)));
        }
        job.dependencySet().dependencies().forEach(dependency -> output.addDependencies(
                org.pangrova.protocol.v2.ArtifactDependency.newBuilder().setKind(dependency.kind())
                        .setId(dependency.id()).setVersion(dependency.version())));
        return output.build();
    }

    private static Checksum checksum(byte[] digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest)).build();
    }

    private static byte[] report(GenerationJob job, GenerationLease lease, GenerationExecutionOwner owner,
            List<GenerationOutput> outputs) {
        String execution = new GenerationJobKey(job.tenantId(), job.jobId()).executionId();
        boolean logical = job.dependencySet().tabularInputs().orElseThrow().logicalTypesSha256().isPresent();
        var work = ArtifactWorkReport.newBuilder().setJobId(execution).setPageId(lease.pageId())
                .setFencingToken(lease.fencingToken()).setSourceId(job.sourceId())
                .setSourceSnapshot(job.sourceSnapshot()).setStagingGeneration(job.stagingGeneration())
                .setTabularOutputSchemaSha256(ByteString.copyFrom(
                        Sha256Digests.sha256().digest((logical ? typedTrainingSchema() : trainingSchema()).toByteArray())));
        if (logical) {
            work.setTabularOutputLogicalTypesSha256(ByteString.copyFrom(java.util.HexFormat.of().parseHex(
                    job.dependencySet().tabularInputs().orElseThrow().logicalTypesSha256().orElseThrow())));
        }
        for (var output : outputs) {
            var object = ArtifactObject.newBuilder().setObjectId(output.objectId()).setOpaqueUri(output.opaqueUri())
                    .setObjectRole(output.objectRole()).setSourceObjectId(output.sourceObjectId())
                    .setOrdinal(output.ordinal()).setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT)
                    .setSizeBytes(output.sizeBytes()).setRowCount(output.rowCount())
                    .setChecksum(checksum(java.util.HexFormat.of().parseHex(output.checksumSha256())))
                    .setS3VersionId(output.s3VersionId());
            output.exactRevision().ifPresent(revision ->
                    object.setExactRevision(org.pangrova.protocol.storage.ObjectRevisionCodec.encode(revision)));
            work.addOutputs(object);
        }
        if (logical || outputs.size() == 1 && outputs.get(0).rowCount() == 0) {
            var encoded = new java.io.ByteArrayOutputStream();
            try (var channel = new org.apache.arrow.vector.ipc.WriteChannel(
                    java.nio.channels.Channels.newChannel(encoded))) {
                org.apache.arrow.vector.ipc.message.MessageSerializer.serialize(channel, logical ? typedArrowSchema() : fixtureArrowSchema());
                org.apache.arrow.vector.ipc.ArrowStreamWriter.writeEndOfStream(channel,
                        org.apache.arrow.vector.ipc.message.IpcOption.DEFAULT);
            } catch (java.io.IOException failed) {
                throw new AssertionError(failed);
            }
            work.setTabularArrowSchemaIpc(ByteString.copyFrom(encoded.toByteArray()));
            work.setTabularArrowSchemaIpcSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(encoded.toByteArray())));
        }
        long bytes = outputs.stream().mapToLong(GenerationOutput::sizeBytes).sum();
        work.setUsage(ResourceUsage.newBuilder().setSpillBytes(bytes).setObjectStoreWriteBytes(bytes));
        work.setReportChecksum(checksum(Sha256Digests.sha256().digest(work.build().toByteArray())));
        return TaskReport.newBuilder().setState(TaskState.TASK_STATE_FINISHED)
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(execution).setFencingToken(lease.fencingToken())
                        .setStageId(lease.stageId()).setPartitionId(lease.partitionId()).setAttemptId(lease.attemptId())
                        .setControlEpoch(lease.ownerEpoch()).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                                .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                                .setFencingToken(owner.fencingToken())))
                .setArtifactWork(work).build().toByteArray();
    }

    private static byte[] uncommittedVectorSchema(byte[] report) throws Exception {
        var field = new org.apache.arrow.vector.types.pojo.Field("label",
                new org.apache.arrow.vector.types.pojo.FieldType(true,
                        new org.apache.arrow.vector.types.pojo.ArrowType.Int(64, true), null,
                        Map.of("ARROW:extension:name", "pangrova.vector", "ARROW:extension:metadata", "3")),
                List.of());
        var encoded = new java.io.ByteArrayOutputStream();
        try (var channel = new org.apache.arrow.vector.ipc.WriteChannel(
                java.nio.channels.Channels.newChannel(encoded))) {
            org.apache.arrow.vector.ipc.message.MessageSerializer.serialize(channel,
                    new org.apache.arrow.vector.types.pojo.Schema(List.of(field)));
            org.apache.arrow.vector.ipc.ArrowStreamWriter.writeEndOfStream(channel,
                    org.apache.arrow.vector.ipc.message.IpcOption.DEFAULT);
        }
        var task = TaskReport.parseFrom(report).toBuilder();
        var work = task.getArtifactWork().toBuilder().clearReportChecksum()
                .setTabularArrowSchemaIpc(ByteString.copyFrom(encoded.toByteArray()))
                .setTabularArrowSchemaIpcSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(encoded.toByteArray())));
        work.setReportChecksum(checksum(Sha256Digests.sha256().digest(work.build().toByteArray())));
        return task.setArtifactWork(work).build().toByteArray();
    }

    private static org.apache.arrow.vector.types.pojo.Schema fixtureArrowSchema() {
        return new org.apache.arrow.vector.types.pojo.Schema(List.of(org.apache.arrow.vector.types.pojo.Field.nullable(
                "label", new org.apache.arrow.vector.types.pojo.ArrowType.Int(64, true))));
    }

    private static List<org.pangrova.protocol.v2.ResultColumnLogicalType> typedColumns() {
        return List.of(org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder().setColumnIndex(0)
                .setLogicalType(org.pangrova.protocol.type.VectorLogicalType.create(3)).build());
    }

    private static io.substrait.proto.NamedStruct typedTrainingSchema() {
        return io.substrait.proto.NamedStruct.newBuilder().addNames("label")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(typedColumns().get(0).getLogicalType().getSubstraitType())).build();
    }

    private static org.apache.arrow.vector.types.pojo.Schema typedArrowSchema() {
        var child = org.apache.arrow.vector.types.pojo.Field.notNullable("item",
                new org.apache.arrow.vector.types.pojo.ArrowType.FloatingPoint(
                        org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE));
        var field = new org.apache.arrow.vector.types.pojo.Field("label",
                new org.apache.arrow.vector.types.pojo.FieldType(true,
                        org.apache.arrow.vector.types.pojo.ArrowType.List.INSTANCE, null,
                        Map.of("ARROW:extension:name", "pangrova.vector", "ARROW:extension:metadata", "3")),
                List.of(child));
        return new org.apache.arrow.vector.types.pojo.Schema(List.of(field));
    }

    private static GenerationJob typedTrainingJob(TrainingDatasetId id, Instant now, int expectedPages,
            Map<String, String> snapshots) {
        var schema = typedTrainingSchema();
        String logical = java.util.HexFormat.of().formatHex(org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(
                schema, typedColumns()).toByteArray());
        return new GenerationJob(id.tenantId(), "training-export-job", "training-dataset/" + SHA,
                GenerationOutputTypeIds.TABULAR_EXPORT, "generation", "lake.raw.source", "42",
                GenerationExecutionKind.EXPORT, GenerationDependencySet.sourceSnapshotsWithTypedOutputSchema(snapshots,
                        Sha256Digests.sha256Hex(schema.toByteArray()), logical),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://warehouse/training-generation",
                "pangrova.tabular-export.arrow-stream", 1, 0, java.util.HexFormat.of().formatHex(
                        org.pangrova.protocol.capability.BuiltInCapabilityCatalog.tabularExportFormat()
                                .getSchemaSha256().toByteArray()),
                "native-build", "", "training-export-job", expectedPages, 0, GenerationJobState.QUEUED, 0, now, now, now);
    }

    private static io.substrait.proto.NamedStruct trainingSchema() {
        return io.substrait.proto.NamedStruct.newBuilder().addNames("label")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()
                                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE))))
                .build();
    }

    private static GenerationJob job(TrainingDatasetId id, Instant now, int expectedPages,
            Map<String, String> snapshots) {
        return job(id, now, expectedPages, snapshots, "s3://warehouse/training-generation");
    }

    private static GenerationJob job(TrainingDatasetId id, Instant now, int expectedPages,
            Map<String, String> snapshots, String stagingUri) {
        return new GenerationJob(id.tenantId(), "training-export-job", "training-dataset/" + SHA,
                GenerationOutputTypeIds.TABULAR_EXPORT, "generation", "lake.raw.source", "42",
                GenerationExecutionKind.EXPORT, GenerationDependencySet.sourceSnapshotsWithOutputSchema(snapshots,
                        Sha256Digests.sha256Hex(trainingSchema().toByteArray())),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, stagingUri,
                "pangrova.tabular-export.arrow-stream", 1, 0, java.util.HexFormat.of().formatHex(
                        org.pangrova.protocol.capability.BuiltInCapabilityCatalog.tabularExportFormat()
                                .getSchemaSha256().toByteArray()),
                "native-build", "", "training-export-job",
                expectedPages, 0, GenerationJobState.QUEUED, 0, now, now, now);
    }
    private static boolean rejectLateMediaPin(DataSource ds, ArtifactReclaim receipt,
            ExactObjectRevision revision) throws java.sql.SQLException {
        try (var latePin = ds.getConnection()) {
            latePin.setAutoCommit(false);
            assertThatThrownBy(() -> addDatasetMediaOwner(latePin, "foreign-late-export-media",
                    revision, java.net.URI.create(receipt.uri()).getAuthority(), true))
                    .hasMessageContaining("held by exact cleanup");
            latePin.rollback();
            return true;
        }
    }

    private static int backendPid(java.sql.Connection connection) throws java.sql.SQLException {
        try (var query = connection.createStatement(); var rows = query.executeQuery("SELECT pg_backend_pid()")) {
            assertThat(rows.next()).isTrue();
            return rows.getInt(1);
        }
    }

    private static int awaitBlockedBy(DataSource ds, int blocker) {
        var blocked = new AtomicInteger();
        org.awaitility.Awaitility.await("real PostgreSQL custody lock waiter").atMost(Duration.ofSeconds(10))
                .until(() -> {
                    try (var c = ds.getConnection(); var q = c.prepareStatement("""
                            SELECT pid FROM pg_stat_activity WHERE ?=ANY(pg_blocking_pids(pid)) LIMIT 1
                            """)) {
                        q.setInt(1, blocker);
                        try (var rows = q.executeQuery()) {
                            if (!rows.next()) return false;
                            blocked.set(rows.getInt(1));
                            return true;
                        }
                    }
                });
        return blocked.get();
    }

    private static void addDatasetMediaOwner(java.sql.Connection connection, String dataset,
            ExactObjectRevision revision, String bucket, boolean checkCustody) throws java.sql.SQLException {
        var incarnation = java.util.UUID.randomUUID();
        if (bucket != null) {
            try (var profile = connection.prepareStatement("""
                    INSERT INTO storage_profile_definitions
                        (name,incarnation_id,revision,storage_type,bucket,object_prefix,endpoint,region,options)
                    VALUES(?, ?,1,'S3',?,'','https://stage.example','us-east-1','{}')
                    """)) {
                profile.setString(1, dataset);
                profile.setObject(2, incarnation);
                profile.setString(3, bucket);
                profile.executeUpdate();
            }
        }
        if (checkCustody) {
            var identity = new JdbcObjectVersionCustodyFence.ObjectVersion(
                    revision.provider().name(), revision.objectKey(), revision.versionId());
            JdbcObjectVersionCustodyFence.requireAvailable(connection,
                    List.of(new JdbcObjectVersionCustodyFence.VersionPin(incarnation, 1, identity)));
        }
        try (var version = connection.prepareStatement("""
                INSERT INTO training_dataset_versions
                    (tenant_id,catalog_name,schema_name,dataset_name,version,owner_principal,definition_json,
                     definition_sha256,normalized_plan,normalized_plan_sha256,split_kind,split_seed,created_at)
                VALUES('media-tenant','lake','ml',?,1,'owner',
                       '{"external_media":{"members":[{}]},"source_snapshots":{"lake.raw.labels":"1"}}',repeat('d',64),
                       decode('01','hex'),repeat('e',64),'ALL',0,clock_timestamp())
                """);
                var owner = connection.prepareStatement("""
                INSERT INTO training_dataset_lifecycle
                    (tenant_id,catalog_name,schema_name,dataset_name,version,source_id,source_snapshot,source_format,
                     source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,read_strategy,
                     columns_json,output_schema_bytes,output_schema_sha256,retention_until,pin_owner,updated_at)
                VALUES('media-tenant','lake','ml',?,1,'lake.raw.labels','1','ICEBERG','source',
                    's3://dataset-table/labels','schema',repeat('c',64),'SNAPSHOT','["label"]',decode('01','hex'),
                    repeat('a',64),clock_timestamp()-interval '1 day',?,clock_timestamp())
                """)) {
            version.setString(1, dataset);
            version.executeUpdate();
            owner.setString(1, dataset);
            owner.setString(2, dataset);
            owner.executeUpdate();
        }
        enrollDatasetMember(connection, dataset);
        // Use the real commitment constraints and guards, not a physical provider mutation.
        try (var proof = connection.prepareStatement("""
                WITH receipt AS (
                    SELECT jsonb_build_array(jsonb_build_object('profileIncarnation',CAST(? AS text),
                        'profileRevision',1,'object',jsonb_build_object('provider','S3','scopeSha256',repeat('f',64),
                            'objectKey',CAST(? AS text),'versionId',CAST(? AS text)))) AS members
                ), page AS (
                    SELECT members,encode(sha256(convert_to(members::text,'UTF8')),'hex') AS digest FROM receipt
                ), root AS (
                    INSERT INTO training_dataset_external_media_roots
                        (tenant_id,catalog_name,schema_name,dataset_name,version,definition_sha256,root_sha256,
                         proof_metadata,recorded_at,page_sha256s)
                    SELECT 'media-tenant','lake','ml',?,1,repeat('d',64),repeat('f',64),'{"memberCount":1}',
                        clock_timestamp(),ARRAY[digest] FROM page RETURNING *
                )
                INSERT INTO training_dataset_external_media_pages
                    (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,members,page_sha256)
                SELECT tenant_id,catalog_name,schema_name,dataset_name,version,0,members,digest FROM root,page
                """)) {
            proof.setString(1, incarnation.toString());
            proof.setString(2, revision.objectKey());
            proof.setString(3, revision.versionId());
            proof.setString(4, dataset);
            proof.executeUpdate();
        }
    }

    private static void enrollDatasetMember(java.sql.Connection connection, String dataset) throws java.sql.SQLException {
        try (var member = connection.prepareStatement("""
                INSERT INTO dataset_source_retention_members
                    (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,source_id,source_snapshot,
                     source_format,source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,
                     source_identity,pin_owner,pin_state)
                SELECT tenant_id,catalog_name,schema_name,dataset_name,version,0,source_id,source_snapshot,
                    source_format,source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,
                    'source-identity',pin_owner,'ABSENT'
                FROM training_dataset_lifecycle WHERE dataset_name=?
                """);
                var intentMember = connection.prepareStatement("UPDATE dataset_source_retention_members "
                        + "SET pin_state='INTENDED' WHERE dataset_name=?");
                var intentOwner = connection.prepareStatement("""
                        UPDATE training_dataset_lifecycle SET state='PUBLISHING',pin_state='INTENDED',
                            publication_principal='owner',authorization_scope_bytes=decode('01','hex')
                        WHERE dataset_name=?
                        """);
                var pinMember = connection.prepareStatement("UPDATE dataset_source_retention_members "
                        + "SET pin_state='PINNED' WHERE dataset_name=?");
                var pinOwner = connection.prepareStatement("UPDATE training_dataset_lifecycle "
                        + "SET pin_state='PINNED' WHERE dataset_name=?")) {
            for (var action : java.util.List.of(member, intentMember, intentOwner, pinMember, pinOwner)) {
                action.setString(1, dataset);
                assertThat(action.executeUpdate()).isOne();
            }
        }
    }
}
