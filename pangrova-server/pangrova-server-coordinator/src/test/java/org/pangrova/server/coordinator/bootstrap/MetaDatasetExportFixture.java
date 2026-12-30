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
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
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
    static final String WORKER = "worker-alpha";
    static final WorkerExecutionIdentity IDENTITY = WorkerExecutionIdentity.newBuilder()
            .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
            .setIncarnationId("00000000-0000-0000-0000-000000000011").build();

    @Override MetaFileFixture deployment(java.nio.file.Path work) throws Exception {
        sourceTable = new org.pangrova.testfixtures.iceberg.DatasetIcebergSnapshot();
        var manifest = java.nio.file.Files.createTempFile(work, "retained-source", ".bin");
        sourceTable.publish(manifest);
        var authority = MetaFileFixture.datasetExport(work, manifest);
        authority.installManagedLake();
        return authority;
    }

    @Override @org.junit.jupiter.api.AfterEach
    void close() throws Exception {
        try {
            super.close();
        } finally {
            if (sourceTable != null) sourceTable.close();
        }
    }

    record Selection(Key key, Intent intent, Definition definition, TrainingDatasetVersion logical,
            DatasetSourceHold hold) {}

    Selection declare(String name, TrainingDatasetReadStrategy strategy, Instant retention) {
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), 1);
        var source = new Source("lake.raw.source", sourceTable.snapshot(), "ICEBERG", sourceTable.uuid(),
                sourceTable.location(), "schema-fingerprint");
        var schema = trainingSchema().toByteArray();
        var definition = new Definition(key, source, List.of("label"), Base64.getEncoder().encodeToString(schema),
                Sha256Digests.sha256Hex(schema), retention, mediaDefinition(key, source).pinOwner(), strategy, SHA);
        var hold = new DatasetSourceHold(source, SHA, "exact-source-binding", definition.pinOwner());
        var initial = catalogVersion(key.id(), key.version());
        var document = org.pangrova.common.json.CanonicalJsonMapper.readValueUnchecked(
                initial.definitionJson(), com.fasterxml.jackson.databind.node.ObjectNode.class);
        document.put("retention_until_epoch_ms", retention.toEpochMilli()).put("read_strategy", strategy.name());
        document.withObject("/source_snapshots").put(source.id(), source.snapshot());
        var logical = mediaLogical(new TrainingDatasetVersion(initial.id(), initial.version(), initial.ownerPrincipal(),
                Map.of(source.id(), source.snapshot()), initial.featureVersions(), initial.labelColumn(),
                initial.normalizedPlan(), initial.normalizedPlanSha256(), initial.splitKind(), initial.splitSeed(),
                initial.splitSpecJson(), initial.schemaJson(), initial.lineageJson(), initial.definitionJson(),
                initial.definitionSha256(), initial.createdAt()), document);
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
        var operator = OperatorBinding.newBuilder().setOutputArtifact(binding)
                .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreReadBytes(budget)
                        .setObjectStoreWriteBytes(budget));
        var bindings = OperatorBindingSet.newBuilder().addBindings(operator).build();
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                selected.logical().normalizedPlan(), GenerationStageTemplate.of(bindings.toByteArray(), List.of(), List.of()),
                List.of(), List.of(), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                GenerationGraphPurpose.RELATIONAL_EXPORT, List.of(stage), List.of(), List.of());
        var dispatch = GenerationDispatchSpecFactory.create(job.jobId(), graph, id.tenantId(), "owner",
                selected.intent().authorizationScope(),
                new GenerationDispatchSpec.ResourceGrant(budget, 1, budget, 60_000));
        var request = new CatalogExportRequest(id.tenantId(), CatalogExportKind.TRAINING_DATASET, id.catalogName(),
                id.schemaName(), id.datasetName(), 1, job.stagingGeneration(), job.artifactId(), job.jobId(),
                job.dependencySet().sha256(), "owner", now);
        var page = new GenerationPage(job.jobId(), "terminal-0", 0, 0, 0, GenerationPageKind.RELATIONAL_PARTITION,
                List.of(), List.of(), 3);
        String storage = Base64.getEncoder().encodeToString(binding.getStorageAuthority().toByteArray());
        var lifecycle = store();
        var enrolled = lifecycle.bindExport(selected.key(), request, job, dispatch, List.of(page), storage, now);
        assertThat(enrolled.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(lifecycle.bindExport(selected.key(), request, job, dispatch, List.of(page), storage, now))
                .isEqualTo(enrolled);
    }

    Exported export(Selection selected, boolean exact, int count, boolean empty) throws Exception {
        var id = selected.key().id();
        var job = job(id, now, 1, selected.logical().sourceSnapshots());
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
            var owner = GenerationExecutionOwner.from(anchor);
            var outputs = java.util.stream.IntStream.range(0, count).mapToObj(i -> {
                var output = new GenerationOutput("ordered-%04d".formatted(i), job.stagingUri() + "/ordered-" + i,
                        "TABULAR_DATA", lease.pageId(), i, GenerationOutputScope.WORK_UNIT,
                        count > 2 ? 1 : 7 + 2 * i, empty ? 0 : count > 2 ? 1 : 3 + i, SHA, "", "version-" + i);
                return exact ? output.withExactRevision(new ExactObjectRevision(StorageType.S3, SHA,
                        java.net.URI.create(output.opaqueUri()).getRawPath().substring(1),
                        output.s3VersionId(), output.sizeBytes())) : output;
            }).toList();
            byte[] original = report(job, lease, owner, outputs);
            var wire = TaskReport.parseFrom(original);
            jobs.recordDispatch(lease, WORKER, WORKER + ".worker.example", 8090, wire.getAttempt().toByteArray());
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

    private static GenerationPageCompletion completion(GenerationLease lease, byte[] report,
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

    private static ArtifactWriteBinding binding(GenerationJob job, boolean typed) {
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

    private static TaskAttemptId attempt(String execution, GenerationLease lease, GenerationExecutionOwner owner) {
        return TaskAttemptId.newBuilder().setTaskId(lease.pageId())
                        .setPlanEpoch(owner.fencingToken()).setWorkerExecutionIdentity(IDENTITY)
                        .setQueryOrJobId(execution).setFencingToken(lease.fencingToken())
                        .setStageId(lease.stageId()).setPartitionId(lease.partitionId()).setAttemptId(lease.attemptId())
                        .setControlEpoch(lease.ownerEpoch()).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                                .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                                .setFencingToken(owner.fencingToken())).build();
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
                .setAttempt(attempt(execution, lease, owner))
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
        return job(id, now, expectedPages, snapshots, "s3://warehouse/training-generation",
                "training-export-job", "generation");
    }

    private static GenerationJob job(TrainingDatasetId id, Instant now, int expectedPages,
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
            attempt = MetaDatasetExportFixture.attempt(key.executionId(), lease, GenerationExecutionOwner.from(anchor));
            jobs.recordDispatch(lease, WORKER, WORKER + ".worker.example", 8090, attempt.toByteArray());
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
