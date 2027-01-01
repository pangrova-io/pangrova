package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.server.coordinator.http.endpoint.FileCustodyPeerAuthority;
import com.google.protobuf.ByteString;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurablePartitionRequest;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.protocol.v2.ResourceUsage;
import org.pangrova.protocol.v2.TabularOutputCohort;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Metadata fencing fixture. Worker enrollment is live. Page reports are captured at the protocol boundary. */
public abstract class MetaDatasetExportFixture extends MetaDatasetAuthorityFixture {
    private org.pangrova.testfixtures.iceberg.DatasetIcebergSnapshot sourceTable;
    private org.pangrova.testfixtures.iceberg.DatasetIcebergSnapshot tagsTable;
    boolean includeSecondTable() { return false; }
    org.pangrova.testfixtures.iceberg.DatasetIcebergSnapshot sourceTable() { return sourceTable; }
    org.pangrova.testfixtures.iceberg.DatasetIcebergSnapshot tagsTable() { return java.util.Objects.requireNonNull(tagsTable); }
    String originalSnapshot() { return sourceTable.snapshot(); }

    static final String WORKER = "worker-alpha";
    static final WorkerExecutionIdentity IDENTITY = WorkerExecutionIdentity.newBuilder()
            .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
            .setIncarnationId("00000000-0000-0000-0000-000000000011").build();

    @Override MetaFileFixture deployment(java.nio.file.Path work) throws Exception {
        sourceTable = new org.pangrova.testfixtures.iceberg.DatasetIcebergSnapshot();
        var manifest = java.nio.file.Files.createTempFile(work, "retained-source", ".bin");
        sourceTable.publish(manifest);
        java.nio.file.Path tags = null;
        if (includeSecondTable()) {
            tagsTable=new org.pangrova.testfixtures.iceberg.DatasetIcebergSnapshot("tags");
            tags=java.nio.file.Files.createTempFile(work,"retained-tags",".bin");
            tagsTable.publish(tags);
        }
        var authority = tags==null ? MetaFileFixture.datasetExport(work, manifest) : MetaFileFixture.datasetExport(work,manifest,tags);
        authority.installManagedLake();
        return authority;
    }

    @Override @org.junit.jupiter.api.AfterEach
    void close() throws Exception {
        try {
            super.close();
        } finally {
            try { if (sourceTable != null) sourceTable.close(); }
            finally { if(tagsTable!=null) tagsTable.close(); }
        }
    }

    record Selection(Key key, Intent intent, Definition definition, TrainingDatasetVersion logical,
            DatasetSourceHold hold) {}

    Selection declare(String name, TrainingDatasetReadStrategy strategy, Instant retention) {
        return declare(name, strategy, retention, false);
    }

    private Selection declare(String name, TrainingDatasetReadStrategy strategy, Instant retention, boolean typed) {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), 1);
        var source = new Source("lake.raw.source", sourceTable.snapshot(), "ICEBERG", sourceTable.uuid(),
                sourceTable.location(), "schema-fingerprint");
        var schema = (typed ? typedTrainingSchema() : trainingSchema()).toByteArray();
        var definition = new Definition(key, source, List.of("label"), Base64.getEncoder().encodeToString(schema),
                Sha256Digests.sha256Hex(schema), retention, mediaDefinition(key, source).pinOwner(), strategy, SHA);
        var hold = new DatasetSourceHold(source, SHA, "exact-source-binding", definition.pinOwner());
        var initial = catalogVersion(key.id(), key.version());
        var document = org.pangrova.common.json.CanonicalJsonMapper.readValueUnchecked(
                initial.definitionJson(), com.fasterxml.jackson.databind.node.ObjectNode.class);
        document.put("retention_until_epoch_ms", retention.toEpochMilli()).put("read_strategy", strategy.name());
        document.withObject("/source_snapshots").put(source.id(), source.snapshot());
        if (typed) {
            document.put("private_typed_materialized_inventory_sha256", SHA);
            document.withObject("/schema").put("label", "VECTOR(3)");
            document.put("source_query", "SELECT ARRAY[CAST(1 AS REAL), CAST(2 AS REAL), CAST(3 AS REAL)] AS label FROM lake.raw.source");
        }
        var json = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(document);
        var sourcePlan = datasetPlan(source.id(), typed);
        var logical = new TrainingDatasetVersion(initial.id(), initial.version(), initial.ownerPrincipal(),
                Map.of(source.id(), source.snapshot()), initial.featureVersions(), initial.labelColumn(),
                sourcePlan, Sha256Digests.sha256Hex(sourcePlan), initial.splitKind(), initial.splitSeed(),
                initial.splitSpecJson(), typed ? "{\"label\":\"VECTOR(3)\"}" : initial.schemaJson(),
                initial.lineageJson(), json, Sha256Digests.sha256Hex(json), now);
        var intent = new Intent("owner", protectedScope("label", name));
        var lifecycle = store();
        lifecycle.createWithSources(logical, definition, List.of(hold), false, now);
        lifecycle.reservePublication(key, intent, now);
        lifecycle.confirmSourceHold(key, intent, hold, selected -> assertThat(selected).isEqualTo(hold), now);
        return new Selection(key, intent, definition, logical, hold);
    }

    record Exported(Selection selection, GenerationJob job, GenerationManifest manifest,
            List<GenerationOutput> outputs, GenerationPageCompletion winner) {}

    final void bind(Selection selected, GenerationJob job, ArtifactWriteBinding binding, long budget) {
        var id = selected.key().id();
        var stage = exportStage(job, selected.logical().normalizedPlan(), binding, budget);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                GenerationGraphPurpose.RELATIONAL_EXPORT, List.of(stage), List.of(), List.of());
        var dispatch = GenerationDispatchSpecFactory.create(job.jobId(), graph, id.tenantId(), "owner",
                selected.intent().authorizationScope(),
                new GenerationDispatchSpec.ResourceGrant(budget, 1, budget, 60_000));
        var request = new CatalogExportRequest(id.tenantId(), CatalogExportKind.TRAINING_DATASET, id.catalogName(),
                id.schemaName(), id.datasetName(), 1, job.stagingGeneration(), job.artifactId(), job.jobId(),
                job.dependencySet().sha256(), "owner", now);
        var pages = java.util.stream.IntStream.range(0,job.expectedPages()).mapToObj(rank ->
                new GenerationPage(job.jobId(), "terminal-"+rank, 0, rank, rank, GenerationPageKind.RELATIONAL_PARTITION,
                        List.of(), List.of(), rank==0 ? 3 : 1)).toList();
        String storage = Base64.getEncoder().encodeToString(binding.getStorageAuthority().toByteArray());
        var lifecycle = store();
        var enrolled = lifecycle.bindExport(selected.key(), request, job, dispatch, pages, storage, now);
        assertThat(enrolled.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(lifecycle.bindExport(selected.key(), request, job, dispatch, pages, storage, now))
                .isEqualTo(enrolled);
    }

    Exported export(Selection selected, boolean exact, int count, boolean empty) throws Exception {
        var id = selected.key().id();
        var job = org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.inventory(selected.logical()).isPresent()
                ? typedTrainingJob(id, now, 1, selected.logical().sourceSnapshots())
                : job(id, now, 1, selected.logical().sourceSnapshots());
        var binding = binding(job, exact);
        bind(selected, job, binding, 4096);
        var jobs = new MetaGenerationJobs(meta::runtime);
        var execution = new GenerationJobKey(id.tenantId(), job.jobId()).executionId();
        var anchors = meta.anchors();
        var anchor = anchors.tryAcquire(execution, MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                Duration.ofSeconds(60)).orElseThrow();
        try {
            var lease = jobs.claimNextPage(id.tenantId(), job.jobId(), anchor, meta.epoch(),
                    Duration.ofSeconds(30), Instant.now()).orElseThrow();
            var attempt = dispatch(jobs, lease);
            var outputs = java.util.stream.IntStream.range(0, count).mapToObj(i -> {
                var output = new GenerationOutput("ordered-%04d".formatted(i), job.stagingUri() + "/ordered-" + i,
                        "TABULAR_DATA", lease.pageId(), i, GenerationOutputScope.WORK_UNIT,
                        count > 2 ? 1 : 7 + 2 * i, empty ? 0 : count > 2 ? 1 : 3 + i, SHA, "", "version-" + i);
                return exact ? output.withExactRevision(new ExactObjectRevision(StorageType.S3, SHA,
                        java.net.URI.create(output.opaqueUri()).getRawPath().substring(1),
                        output.s3VersionId(), output.sizeBytes())) : output;
            }).toList();
            byte[] original = report(job, lease, attempt, outputs);
            var wire = TaskReport.parseFrom(original);
            var wrong = wire.getArtifactWork().toBuilder().clearReportChecksum()
                    .setTabularOutputSchemaSha256(ByteString.copyFrom(new byte[32]));
            wrong.setReportChecksum(checksum(Sha256Digests.sha256().digest(wrong.build().toByteArray())));
            byte[] foreign = wire.toBuilder().setArtifactWork(wrong).build().toByteArray();
            assertThatThrownBy(() -> jobs.completePage(completion(lease, foreign, outputs)))
                    .isInstanceOf(IllegalArgumentException.class);
            if (empty) {
                byte[] uncommitted = uncommittedVectorSchema(original);
                assertThatThrownBy(() -> jobs.completePage(completion(lease, uncommitted, outputs)))
                        .hasMessageContaining("VECTOR");
            }
            assertThatThrownBy(() -> jobs.completePage(completion(lease, original, outputs.subList(1, outputs.size()))))
                    .hasMessageContaining("ordered output projection");
            assertThat(jobs.findJob(id.tenantId(), job.jobId()).orElseThrow().completedPages()).isZero();
            assertThat(jobs.published(id.tenantId(), job.jobId())).isEmpty();
            var winner = completion(lease, original, outputs);
            assertThat(jobs.completePage(winner)).isTrue();
            assertThat(jobs.completePage(winner)).isTrue();
            var accepted = jobs.published(id.tenantId(), job.jobId()).orElseThrow();
            assertThat(accepted.reports()).singleElement().satisfies(receipt ->
                    assertThat(receipt.reportBytes()).isEqualTo(original));
            assertThat(accepted.outputs()).containsExactlyElementsOf(outputs);
            return new Exported(selected, job, accepted.manifest(), outputs, winner);
        } finally {
            assertThat(anchors.release(anchor)).isTrue();
        }
    }

    static void verifyCancelledOriginals(java.nio.file.Path directory) throws Exception {
        MetaDatasetExportFixture fixture = new MetaDatasetExportFixture() {};
        try {
            fixture.start(directory);
            fixture.terminalOriginals(false);
        } finally {
            fixture.close();
        }
    }

    static void verifyFailedOriginals(java.nio.file.Path directory) throws Exception {
        MetaDatasetExportFixture fixture = new MetaDatasetExportFixture() {};
        try {
            fixture.start(directory);
            fixture.terminalOriginals(true);
        } finally {
            fixture.close();
        }
    }

    private void terminalOriginals(boolean failSecond) throws Exception {
        var retention = now.plusSeconds(120);
        var version = declare(failSecond ? "failed_training" : "cancelled_training", TrainingDatasetReadStrategy.MATERIALIZED, retention);
        var key = version.key();
        var job = job(key.id(),now,failSecond ? 2 : 1,version.logical().sourceSnapshots());
        bind(version, job, binding(job, true), 4096);
        var runtime = meta.runtime();
        var jobs = new MetaGenerationJobs(meta::runtime);
        var id = new GenerationJobKey(job.tenantId(),job.jobId());
        var anchors = meta.anchors();
        var anchor = anchors.tryAcquire(id.executionId(), MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                Duration.ofSeconds(60)).orElseThrow();
        var outputs = new java.util.ArrayList<GenerationOutput>();
        try {
            var lease = jobs.claimNextPage(id.tenantId(),id.jobId(),anchor,meta.epoch(),Duration.ofSeconds(30), Instant.now()).orElseThrow();
            for (int i = 0; i < 2; i++) {
                var object = "part-" + i;
                var output = new GenerationOutput(object,job.stagingUri()+"/"+object,"TABULAR_DATA",lease.pageId(),i,
                        GenerationOutputScope.WORK_UNIT,7+2*i,3+i,SHA,"","version-"+i);
                outputs.add(output.withExactRevision(new ExactObjectRevision(StorageType.S3,SHA,
                        "training-generation/"+object,output.s3VersionId(),output.sizeBytes())));
            }
            var report = report(job, lease, dispatch(jobs, lease), outputs);
            var budget = Duration.ofSeconds(10);
            var deadline = org.pangrova.metastore.client.MetaCallDeadline.absoluteAfter(budget);
            var wf = org.pangrova.metastore.client.MetaCallDeadline.start(deadline,budget);
            var client = runtime.generationJobs();
            var work = client.work(id.tenantId(),id.jobId(),deadline,wf).orElseThrow();
            client.complete(work,MetaQueryOwner.from(runtime).requireOwner(anchor,id.executionId(),deadline),
                    lease.ownerEpoch(),0,lease.fencingToken(),report,deadline,wf);
            List<GenerationPageCompletion> survived;
            if (failSecond) {
                var running=jobs.findJob(id.tenantId(),id.jobId()).orElseThrow();
                assertThat(running.completedPages()).isOne();
                assertThat(running.state()).isEqualTo(GenerationJobState.RUNNING);
                // No pre-send failure may retire a page already issued to Native.
                assertThatThrownBy(()->jobs.failPage(lease,"cannot replace a sent command",Instant.now()))
                        .isInstanceOf(RuntimeException.class);
                var missing=jobs.claimNextPage(id.tenantId(),id.jobId(),anchor,meta.epoch(),Duration.ofSeconds(30),Instant.now())
                        .orElseThrow();
                assertThat(missing.pageId()).isEqualTo("terminal-1");
                // Real dispatcher entry: the confirmed original second page allows exactly one attempt.
                assertThat(jobs.retryPage(missing,Instant.now().plusSeconds(5),"pre-send failure",Instant.now())).isTrue();
                var failed=client.work(id.tenantId(),id.jobId(),deadline,wf).orElseThrow();
                assertThat(failed.cancelled()).isEmpty();
                assertThat(failed.publication()).isEmpty();
                assertThat(failed.failed()).get().satisfies(f->{
                    assertThat(f.rank()).isOne();
                    assertThat(f.fence()).isEqualTo(missing.fencingToken());
                    assertThat(f.reported()).isOne();
                    assertThat(f.reason().toByteArray()).isEqualTo(Sha256Digests.sha256().digest(
                            "pre-send failure".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                });
                assertThat(client.completion(failed,1,deadline,wf)).isEmpty();
                assertThat(jobs.findJob(id.tenantId(),id.jobId()).orElseThrow().state()).isEqualTo(GenerationJobState.FAILED);
                survived=jobs.failedReceipts(id.tenantId(),id.jobId());
            } else {
                assertThat(jobs.findJob(id.tenantId(),id.jobId()).orElseThrow().state()).isEqualTo(GenerationJobState.READY_TO_PUBLISH);
                assertThat(jobs.cancelJob(id.tenantId(),id.jobId(),"cancel pending publish",Instant.now())).isTrue();
                assertThat(jobs.findJob(id.tenantId(),id.jobId()).orElseThrow().state()).isEqualTo(GenerationJobState.CANCELLED);
                survived=jobs.cancelledReceipts(id.tenantId(),id.jobId(),1);
            }
            assertThat(jobs.published(id.tenantId(),id.jobId())).isEmpty();
            assertThat(survived).singleElement().satisfies(r -> {
                assertThat(r.reportBytes()).isEqualTo(report);
                assertThat(r.outputs()).containsExactlyElementsOf(outputs);
            });
            store().retire(key,now);
            var open=store().operation().require(key);
            assertThat(open.failedReceiptCount()).isEmpty();
            assertThat(open.cancelledReceiptCount()).isEmpty();
            assertThat(store().claimSourceReleases(key,retention.plusSeconds(1))).isEmpty();
            assertThat(store().artifactReclaimCandidates(key,2,retention.plusSeconds(1),Optional.empty())).isEmpty();
        } finally {
            assertThat(anchors.release(anchor)).isTrue();
        }
        var expired=retention.plusSeconds(1);
        var lifecycle=store();
        lifecycle.retire(key,now);
        var retired=store().operation().require(key);
        assertThat(failSecond?retired.failedReceiptCount():retired.cancelledReceiptCount()).hasValue(1);
        var holds=lifecycle.claimSourceReleases(key,expired);
        assertThat(holds).singleElement().satisfies(h->lifecycle.acknowledgeSourceRelease(h,expired));
        for (var original:outputs) {
            var receipts=store().artifactReclaimCandidates(key,1,expired,Optional.empty());
            assertThat(receipts).hasSize(1);
            var receipt=receipts.get(0);
            assertThat(receipt.exactRevision()).isEqualTo(original.exactRevision());
            assertThat(receipt.objectId()).isEqualTo(original.objectId());
            if(failSecond){
                var rev=original.exactRevision().orElseThrow();
                var foreign=new ExactObjectRevision(StorageType.S3,"b".repeat(64),rev.objectKey(),rev.versionId(),rev.sizeBytes());
                assertThatThrownBy(()->lifecycle.reserveArtifactReclaim(key,receipt,foreign,expired))
                        .isInstanceOf(RuntimeException.class);
            }
            assertThat(lifecycle.reserveArtifactReclaim(key,receipt,original.exactRevision().orElseThrow(),expired)).isTrue();
            assertThat(store().recordArtifactReclaimed(key,DatasetRetentionPollOracle.observed(receipt),expired)).isTrue();
        }
        var terminal = failSecond ? TrainingDatasetState.RETIRING : TrainingDatasetState.RETIRED;
        assertThat(store().finishRetirement(key,expired).state()).isEqualTo(terminal);
        assertThat(store().finishRetirement(key,expired.plusSeconds(1)).state()).isEqualTo(terminal);
        assertThat(jobs.published(id.tenantId(),id.jobId())).isEmpty();
    }

    static void verifyPrivateTypedLease(java.nio.file.Path directory) throws Exception {
        MetaDatasetExportFixture fixture = new MetaDatasetExportFixture() {};
        try {
            fixture.start(directory);
            fixture.privateTypedLease();
        } finally {
            fixture.close();
        }
    }

    private void privateTypedLease() throws Exception {
        var selected = declare("private_typed_training", TrainingDatasetReadStrategy.MATERIALIZED, now.plusSeconds(120), true);
        var saved = export(selected, true, 2, false);
        var lifecycle = store();
        lifecycle.markPublished(selected.key(), saved.manifest(), selected.intent(),
                output -> assertThat(saved.outputs()).contains(output), Instant.now());
        var anchors = meta.anchors();
        var owner = anchors.tryAcquire("typed-private-read", MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                Duration.ofMinutes(1)).orElseThrow();
        try {
            var read = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest(selected.key(),
                    saved.manifest().manifestSha256(), "owner", owner.executionId(), 0, 2, List.of("label"), WORKER,
                    IDENTITY.getIncarnationId(), owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), Instant.now().plusSeconds(30));
            assertThatThrownBy(() -> lifecycle.prepareRead(read, selected.intent(), Instant.now()))
                    .isInstanceOf(IllegalStateException.class);
            var original = lifecycle.prepareMaterializedQualificationRead(read, selected.intent(), Instant.now());
            assertThat(original.state()).isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.PREPARING);
            // A CAS attempting to erase the qualification restriction changes the immutable admission identity.
            var op = store().operation();
            var observation = op.require(selected.key());
            var altered = DatasetLedger.decode(observation.row());
            var allowed = altered.reads.get(read.readId());
            assertThat(allowed.purpose()).isEqualTo(DatasetLedger.Admission.PRIVATE);
            altered.reads.put(read.readId(), DatasetLedger.Admission.from(original));
            assertThatThrownBy(() -> op.apply(Optional.of(observation),
                    observation.row().withControl(altered.encode(observation.row())))).isInstanceOf(RuntimeException.class);
            assertThat(lifecycle.activateRead(read, Instant.now())).isTrue();
            assertThat(store().findReadByExecution(read.readId()).orElseThrow().state())
                    .isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetReadState.ACTIVE);
            var reopened = store().operation().require(selected.key());
            assertThat(DatasetLedger.decode(reopened.row()).reads.get(read.readId()).purpose()).isEqualTo(DatasetLedger.Admission.PRIVATE);
        } finally {
            anchors.release(owner);
        }
    }

    /** Reopen after the real report commit but before the separate publication transaction. */
    static void verifyOssReportedCandidate(java.nio.file.Path directory) throws Exception {
        MetaDatasetExportFixture fixture = new MetaDatasetExportFixture() {};
        try {
            fixture.start(directory);
            fixture.ossReportedCandidate();
        } finally {
            fixture.close();
        }
    }

    private void ossReportedCandidate() throws Exception {
        var selected = declare("training_dataset", TrainingDatasetReadStrategy.MATERIALIZED, now.plusSeconds(180));
        var key = selected.key().id();
        var job = job(key, now, 1, selected.logical().sourceSnapshots(), "oss://warehouse/training-generation",
                "oss-training-export", "generation");
        var outputBinding = binding(job, true).toBuilder();
        outputBinding.getStorageAuthorityBuilder().setRequireS3Version(false)
                .setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        bind(selected, job, outputBinding.build(), 4096);
        var runtime = meta.runtime();
        var jobs = new MetaGenerationJobs(meta::runtime);
        var execution = new GenerationJobKey(key.tenantId(), job.jobId()).executionId();
        var anchors = meta.anchors();
        var anchor = anchors.tryAcquire(execution, MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                Duration.ofSeconds(60)).orElseThrow();
        try {
            var lease = jobs.claimNextPage(key.tenantId(), job.jobId(), anchor, meta.epoch(),
                    Duration.ofSeconds(30), Instant.now()).orElseThrow();
            var exact = new ExactObjectRevision(StorageType.OSS, SHA, "training-generation/terminal-0", "oss-v1", 7);
            var output = new GenerationOutput("oss-object", job.stagingUri() + "/terminal-0", "TABULAR_DATA",
                    lease.pageId(), 0, GenerationOutputScope.WORK_UNIT, 7, 3, SHA, "", "", Optional.of(exact));
            var issued = dispatch(jobs, lease);
            byte[] report = report(job, lease, issued, List.of(output));
            byte[] attempt = issued.toByteArray();
            var budget = Duration.ofSeconds(10);
            var deadline = org.pangrova.metastore.client.MetaCallDeadline.absoluteAfter(budget);
            var wf = org.pangrova.metastore.client.MetaCallDeadline.start(deadline, budget);
            var client = runtime.generationJobs();
            var original = client.work(key.tenantId(), job.jobId(), deadline, wf).orElseThrow();
            assertThat(original.reported()).isEmpty();
            client.complete(original, MetaQueryOwner.from(runtime).requireOwner(anchor, execution, deadline),
                    lease.ownerEpoch(), 0, lease.fencingToken(), report, deadline, wf);
            var reopened = new MetaGenerationJobs(meta::runtime);
            var candidate = client.work(key.tenantId(), job.jobId(), deadline, wf).orElseThrow();
            var saved = client.completion(candidate, 0, deadline, wf).orElseThrow();
            assertThat(saved.report().toByteArray()).isEqualTo(report);
            assertThat(saved.attempt().toByteArray()).isEqualTo(attempt);
            var progress = candidate.reported().orElseThrow();
            assertThat(progress.completed()).isOne();
            assertThat(progress.expected()).isOne();
            assertThat(progress.lastCompletedAt()).isEqualTo(saved.at());
            assertThat(candidate.publication()).isEmpty();
            var restored = reopened.findJob(key.tenantId(), job.jobId()).orElseThrow();
            assertThat(restored.state()).isEqualTo(GenerationJobState.READY_TO_PUBLISH);
            assertThat(restored.completedPages()).isOne();
            assertThat(restored.publicationFencingToken()).isZero();
            assertThat(restored.updatedAt()).isEqualTo(saved.at());
            assertThat(reopened.published(key.tenantId(), job.jobId())).isEmpty();
            var recovered = MetaGenerationReceipts.read(client, candidate, Instant.EPOCH, deadline, wf).orElseThrow();
            assertThat(recovered.selected().outputs()).containsExactly(output);
            assertThat(reopened.completePage(completion(lease, report, List.of(output)))).isTrue();
            var published = reopened.published(key.tenantId(), job.jobId()).orElseThrow();
            assertThat(published.outputs()).containsExactly(output);
            assertThat(published.manifest().manifestSha256()).isEqualTo(recovered.selected().manifest().manifestSha256());
        } finally {
            assertThat(anchors.release(anchor)).isTrue();
        }
    }

    static GenerationPageCompletion completion(GenerationLease lease, byte[] report,
            List<GenerationOutput> outputs) {
        return new GenerationPageCompletion(lease.tenantId(), lease.jobId(), lease.pageId(), lease.fencingToken(),
                lease.ownerEpoch(), report, Sha256Digests.sha256Hex(report), outputs, Instant.now(),
                GenerationExecutionOwner.from(lease.executionAnchor()));
    }

    static DeferredAuthorizationScope protectedScope(String column, String target) {
        return new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of(column), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), Map.of(column, Optional.empty()))),
                new TablePermission(new QualifiedTableName("lake", "ml", target), Set.of(), Privilege.ALTER,
                        AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
    }

    static ArtifactWriteBinding binding(GenerationJob job, boolean typed) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogIncarnationId("iceberg-inc").setCatalogRevision(1)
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
                                java.util.HexFormat.of().parseHex(job.schemaSha256()))).setWriterBuildId(job.writerBuildId()));
        if (job.dependencySet().tabularInputs().orElseThrow().logicalTypesSha256().isPresent()) {
            output.setTabularOutputSchema(typedTrainingSchema()).addAllTabularOutputLogicalTypes(typedColumns());
        }
        if (typed) {
            output.getStorageAuthorityBuilder().setExactRevisionScopeSha256(
                    ByteString.copyFrom(java.util.HexFormat.of().parseHex(SHA)));
        }
        return withDependencies(job, output);
    }

    static ArtifactWriteBinding withDependencies(GenerationJob job, ArtifactWriteBinding.Builder output) {
        output.setDependencySetChecksum(checksum(java.util.HexFormat.of().parseHex(job.dependencySet().sha256())));
        job.dependencySet().dependencies().forEach(dependency -> output.addDependencies(
                org.pangrova.protocol.v2.ArtifactDependency.newBuilder().setKind(dependency.kind())
                        .setId(dependency.id()).setVersion(dependency.version())));
        return output.build();
    }

    private static Checksum checksum(byte[] digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest)).build();
    }

    /** The source file has a BIGINT label. The private vector case produces its
     * three-component output in a projection, without relabelling the source. */
    static byte[] datasetPlan(String source, boolean typed) {
        var input = io.substrait.proto.Rel.newBuilder().setRead(io.substrait.proto.ReadRel.newBuilder()
                .setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder().addAllNames(List.of(source.split("\\."))))
                .setBaseSchema(trainingSchema())).build();
        if (typed) {
            var vector = io.substrait.proto.Expression.Literal.newBuilder().setNullable(true);
            for (int i = 1; i <= 3; i++) {
                vector.getListBuilder().addValues(io.substrait.proto.Expression.Literal.newBuilder().setFp32(i));
            }
            var projection = io.substrait.proto.ProjectRel.newBuilder().setInput(input)
                    .addExpressions(io.substrait.proto.Expression.newBuilder().setLiteral(vector));
            projection.getCommonBuilder().getEmitBuilder().addOutputMapping(1);
            input = io.substrait.proto.Rel.newBuilder().setProject(projection).build();
        }
        return io.substrait.proto.Plan.newBuilder().addRelations(io.substrait.proto.PlanRel.newBuilder()
                .setRoot(io.substrait.proto.RelRoot.newBuilder().setInput(input).addNames("label"))).build().toByteArray();
    }

    static GenerationStageGraph.StagePlan exportStage(GenerationJob job, byte[] source,
            ArtifactWriteBinding binding, long budget) {
        var types = binding.getTabularOutputLogicalTypesList();
        var terminal = TabularExportPlanBuilder.build(source, types);
        var operator = OperatorBinding.newBuilder().setOutputArtifact(binding)
                .setPlanNodeId(terminal.planNodeId()).setCapability(terminal.capability())
                .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreReadBytes(budget)
                        .setObjectStoreWriteBytes(budget));
        var bindings = OperatorBindingSet.newBuilder().addBindings(operator).build();
        var template = GenerationStageTemplate.of(bindings.toByteArray(),
                types.stream().map(com.google.protobuf.MessageLite::toByteArray).toList(), List.of());
        return GenerationStageGraph.StagePlan.of(0, job.expectedPages(), GenerationPageKind.RELATIONAL_PARTITION,
                terminal.planBytes(), template, List.of(job.sourceId()), List.of("label"), true);
    }

    static TaskAttemptId dispatch(MetaGenerationJobs jobs, GenerationLease lease) {
        var prepared = jobs.prepareLeasedPartition(lease, Instant.now(), partition -> partition);
        return dispatch(jobs, prepared);
    }

    private static TaskAttemptId dispatch(MetaGenerationJobs jobs, GenerationStageExecutionStore.PreparedPartition partition) {
        var lease = partition.lease();
        var seal = CanonicalTaskAdmissionSeals.create(boundTask(partition));
        assertThat(seal.getDeadlineEpochMs()).isLessThanOrEqualTo(lease.expiresAt().toEpochMilli());
        jobs.recordDispatch(lease, WORKER, WORKER + ".worker.example", 8090, seal.toByteArray());
        return seal.getAttempt();
    }

    private static TaskRequest boundTask(GenerationStageExecutionStore.PreparedPartition partition) {
        var lease = partition.lease();
        var exchange = new DurablePartitionRequest.ExchangeAccess(lease.executionAnchor().fencingToken(),
                List.of(), null, null, null);
        var submission = DurablePartitionRequest.prepare(partition, exchange, Instant.now(),
                new OtelExecutionTraceContextFactory().capture());
        var request = submission.taskRequest();
        assertThat(request.getOperatorBindings(0).getOutputArtifact().getWorkUnitId()).isEqualTo(lease.pageId());
        var identity = request.getAttempt().toBuilder().setWorkerExecutionIdentity(IDENTITY);
        return submission.withBoundTask(request.toBuilder().setAttempt(identity).build()).taskRequest();
    }

    static byte[] report(GenerationJob job, GenerationLease lease, TaskAttemptId attempt,
            List<GenerationOutput> outputs) {
        String execution = new GenerationJobKey(job.tenantId(), job.jobId()).executionId();
        boolean logical = job.dependencySet().tabularInputs().flatMap(GenerationDependencySet.TabularInputs::logicalTypesSha256).isPresent();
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
        {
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
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setAttempt(attempt)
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

    static org.apache.arrow.vector.types.pojo.Schema fixtureArrowSchema() {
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
                GenerationOutputTypeIds.TABULAR_EXPORT, "generation", "lake.raw.source", snapshots.get("lake.raw.source"),
                GenerationExecutionKind.EXPORT, GenerationDependencySet.sourceSnapshotsWithTypedOutputSchema(snapshots,
                        Sha256Digests.sha256Hex(schema.toByteArray()), logical),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://warehouse/training-generation",
                "pangrova.tabular-export.arrow-stream", 1, 0, java.util.HexFormat.of().formatHex(
                        org.pangrova.protocol.capability.BuiltInCapabilityCatalog.tabularExportFormat()
                                .getSchemaSha256().toByteArray()),
                "native-build", "", "training-export-job", expectedPages, 0, GenerationJobState.QUEUED, 0, now, now, now);
    }

    static io.substrait.proto.NamedStruct trainingSchema() {
        return io.substrait.proto.NamedStruct.newBuilder().addNames("label")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()
                                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE))))
                .build();
    }

    static GenerationJob job(TrainingDatasetId id, Instant now, int expectedPages,
            Map<String, String> snapshots) {
        return job(id, now, expectedPages, snapshots, "s3://warehouse/training-generation",
                "training-export-job", "generation");
    }

    static GenerationJob job(TrainingDatasetId id, Instant now, int expectedPages,
            Map<String, String> snapshots, String stagingUri, String idempotency, String generation) {
        return new GenerationJob(id.tenantId(), idempotency, "training-dataset/" + SHA,
                GenerationOutputTypeIds.TABULAR_EXPORT, generation, "lake.raw.source", snapshots.get("lake.raw.source"),
                GenerationExecutionKind.EXPORT, GenerationDependencySet.sourceSnapshotsWithOutputSchema(snapshots,
                        Sha256Digests.sha256Hex(trainingSchema().toByteArray())),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, stagingUri,
                "pangrova.tabular-export.arrow-stream", 1, 0, java.util.HexFormat.of().formatHex(
                        org.pangrova.protocol.capability.BuiltInCapabilityCatalog.tabularExportFormat()
                                .getSchemaSha256().toByteArray()),
                "native-build", "", idempotency,
                expectedPages, 0, GenerationJobState.QUEUED, 0, now, now, now);
    }

    /** Open one original, leased and issued terminal attempt for the multipart receipt tests. */
    public static Multipart multipart(java.nio.file.Path scratch) throws Exception {
        var selected = new Multipart();
        try {
            selected.start(scratch);
            selected.issue();
            return selected;
        } catch (Exception | Error failure) {
            try {
                selected.close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    public static final class Multipart extends MetaDatasetExportFixture implements AutoCloseable {
        private GenerationStageExecutionStore.PreparedPartition prepared;
        private TaskAttemptId attempt;
        private ExecutionAnchor anchor;
        private final MetaGenerationJobs jobs = new MetaGenerationJobs(() -> meta.runtime());

        private Multipart() {}

        private void issue() {
            var selected = declare("multipart_training", TrainingDatasetReadStrategy.MATERIALIZED, now.plusSeconds(600));
            var target = job(selected.key().id(), now, 1, selected.logical().sourceSnapshots(),
                    "oss://test-bucket/native", "multipart-job", "g1");
            var output = binding(target, false).toBuilder();
            output.getStorageAuthorityBuilder().clearRequireS3Version()
                    .setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                    .setExactRevisionScopeSha256(ByteString.copyFrom(java.util.HexFormat.of().parseHex("c".repeat(64))));
            output.getVerifiedMultipartBuilder().setEncryption("AES256");
            bind(selected, target, output.build(), 64L * 1024 * 1024);
            var key = new GenerationJobKey(target.tenantId(), target.jobId());
            anchor = meta.anchors().tryAcquire(key.executionId(), MetaFileFixture.OWNER, MetaFileFixture.INCARNATION,
                    Duration.ofSeconds(60)).orElseThrow();
            var lease = jobs.claimNextPage(target.tenantId(), target.jobId(), anchor, meta.epoch(),
                    Duration.ofSeconds(45), Instant.now()).orElseThrow();
            prepared = jobs.prepareLeasedPartition(lease, Instant.now(), value -> value);
            attempt = MetaDatasetExportFixture.dispatch(jobs, prepared);
        }

        public GenerationJobKey key() {
            return new GenerationJobKey(prepared.job().tenantId(), prepared.job().jobId());
        }

        public GenerationStageExecutionStore.PreparedPartition prepared() { return prepared; }
        public TaskAttemptId attempt() { return attempt; }
        public GenerationMultipartJournal journal() { return new MetaGenerationMultipart(meta::runtime); }
        public WorkerRegistrationIdentity worker() {
            return new WorkerRegistrationIdentity(WORKER, IDENTITY.getAdmissionDomainId(), IDENTITY.getIncarnationId());
        }
        public FileCustodyPeerAuthority registry() { return meta.runtime().workerRegistry(); }
        public javax.net.ssl.SSLContext workerTls() { return meta.workerTls(); }
        public javax.net.ssl.SSLContext coordinatorTls() { return meta.coordinatorTls(); }
        public java.security.cert.X509Certificate workerCertificate() throws Exception {
            return meta.workerCertificate();
        }
        public int acceptedPages() {
            return jobs.findJob(key().tenantId(), key().jobId()).orElseThrow().completedPages();
        }

        @Override public void close() throws Exception {
            try {
                if (anchor != null) meta.anchors().yield(anchor);
            } finally {
                super.close();
            }
        }
    }
}
