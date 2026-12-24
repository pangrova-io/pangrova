package org.pangrova.coordinator.generation;

import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;

import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;

import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;

import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;

import org.junit.jupiter.api.BeforeEach;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver;
import org.pangrova.common.crypto.Sha256Digests;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.ai.embedding.DurableGeneratedValueBuildService;
import org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator;
import org.pangrova.coordinator.ai.embedding.GeneratedValueCleanupRecoveryFixture;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactoryContext;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmissionStore;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.planner.generation.GeneratedValueGenerationPlanBuilder;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.AllColumns;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.ShowBackfillStatusStatement;
import org.pangrova.parser.api.ast.statement.CancelBackfillStatement;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.task.GeneratedValueBackfillTasks;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors.SnapshotConnector;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors.SnapshotTableHandle;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors.FixedCatalogRegistry;
import org.pangrova.coordinator.generation.GeneratedBuildTestWorkers.InventoryWorkerSelector;

import static org.pangrova.coordinator.generation.GeneratedBuildTestWorkers.worker;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
class DurableGeneratedValueBuildServiceTest extends org.pangrova.testing.testkit.ContainerTestBase {

    private org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures executions;

    @org.junit.jupiter.api.AfterEach
    void closeExecutionProcesses() {
        if (executions != null) executions.close();
    }
    private static final String SNAPSHOT = "41";
    private static final String TENANT = "tenant-a";
    private static final QualifiedTableName TABLE =
            new QualifiedTableName("lake", "sales", "documents");

    private PostgresGenerationJobStore store;
    private SnapshotGenerationSplitPlanner splitPlanner;
    private GeneratedValueBuildSubmissionStore submissions;
    private CatalogHandle catalogHandle;
    private javax.sql.DataSource dataSource;
    private org.pangrova.persistence.query.api.commit.WriteCommitJournal writeJournal;

    @BeforeEach
    void setUp() throws Exception {
        setUp(SharedPostgresContainer.migratedDataSource("durable_generated_values"));
    }

    private void setUp(javax.sql.DataSource db) throws Exception {
        dataSource = db;
        store = ModelAuthorityFixtures.artifacts().builds(dataSource);
        writeJournal = new org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal(dataSource);
        executions = new org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures(dataSource);
        submissions = ModelAuthorityFixtures.artifacts().generatedSubmissions(dataSource);

        var connector = new SnapshotConnector(
                GeneratedColumnMetadataCodec.encode(definitions()));
        catalogHandle = new ConnectorCatalogHandle(
                new CatalogDescriptor(
                        "lake", CatalogType.CONNECTOR, "test", CatalogState.ACTIVE,
                        Map.of(), "", Set.of()),
                connector);
        splitPlanner = new SnapshotGenerationSplitPlanner(new FixedCatalogRegistry(catalogHandle));
        GeneratedAuthorityTestFixtures.provisionModel(dataSource);
        org.pangrova.metadata.testinfra.GenerationAuthorityFixtures.provision(
                dataSource, TENANT, "alice", authorizationScope());
    }

    @Test
    void persistsReplayablePlanExactModelOutputArtifactAndSourcePages() throws Exception {
        WorkerInfo worker = worker(true);
        var service = new DurableGeneratedValueBuildService(
                store, submissions, splitPlanner,
                new InventoryWorkerSelector(worker),
                "file:///warehouse/system", new FixedCatalogRegistry(catalogHandle), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());

        bindCompiler(service);
        String fingerprint = GeneratedAuthorityTestFixtures.recordCommit(writeJournal, authorizationScope());
        var write = writeJournal.findByFingerprint(fingerprint).orElseThrow();
        List<String> jobIds = service.submitCommitted(write, definitions(), TABLE, SNAPSHOT, session());
        List<String> replayedJobIds = service.submitCommitted(write, definitions(), TABLE, SNAPSHOT, session());
        assertThat(writeJournal.isDeferredWorkAcknowledged(fingerprint)).isTrue();

        assertThat(jobIds).hasSize(1);
        assertThat(replayedJobIds).isEqualTo(jobIds);
        String jobId = jobIds.get(0);
        assertThat(store.findJob(TENANT, jobId)).hasValueSatisfying(job -> {
            assertThat(job.artifactType())
                    .isEqualTo(GenerationOutputTypeIds.GENERATED_COLUMN_VALUES);
            assertThat(job.sourceSnapshot()).isEqualTo(SNAPSHOT);
            assertThat(job.expectedPages()).isEqualTo(2);
            assertThat(job.state()).isEqualTo(GenerationJobState.QUEUED);
            assertThat(job.formatId())
                    .isEqualTo(BuiltInCapabilityIdentifiers.GENERATED_VALUES_ARTIFACT_FORMAT_ID);
        });

        var dispatch = store.findDispatchSpec(TENANT, jobId).orElseThrow();
        assertThat(dispatch.tenantId()).isEqualTo(TENANT);
        assertThat(dispatch.principal()).isEqualTo("alice");
        OperatorBindingSet bindings = OperatorBindingSet.parseFrom(
                dispatch.stageGraph().requireStage(0).bindingSetBytes());
        assertThat(bindings.getBindingsList()).hasSize(2);
        OperatorBinding model = bindings.getBindings(0);
        assertThat(model.getPlanNodeId())
                .isEqualTo(GeneratedValueGenerationPlanBuilder.MODEL_INVOCATION_ID);
        assertThat(model.getModel().getModel().getVersion()).isEqualTo("model-v7");
        assertThat(model.hasExecutionPolicy()).isFalse();
        OperatorBinding sink = bindings.getBindings(1);
        // The original Native sink rejects even a nonempty local object when the frozen grant is zero.
        assertThat(sink.getResources().getObjectStoreWriteBytes()).isEqualTo(dispatch.maxSpillBytes());
        assertThat(sink.getOutputArtifact().getArtifactType())
                .isEqualTo(GenerationOutputTypeIds.GENERATED_COLUMN_VALUES);
        assertThat(sink.getOutputArtifact().getPropertiesList())
                .anySatisfy(property -> {
                    assertThat(property.getName()).isEqualTo("vector_dimension");
                    assertThat(property.getValue().getInt64Value()).isEqualTo(768);
                })
                .anySatisfy(property -> {
                    assertThat(property.getName()).isEqualTo("output_type");
                    assertThat(property.getValue().getStringValue()).isEqualTo("VECTOR(768)");
                });

        var pin = store.loadAuthorizedGeneratedValueSnapshotPin(TENANT, jobId).orElseThrow();
        assertThat(pin.state()).isEqualTo(org.pangrova.persistence.generation.api.enums.SnapshotPinState.PINNED);
        assertThat(pin.reservation().source().commitFingerprint()).isEqualTo(fingerprint);
        assertThat(pin.reservation().sourceSnapshot()).isEqualTo(SNAPSHOT);
        assertFirstPinnedPage(jobId);
    }

    @Test
    void remoteGeneratedOutputRequiresIndependentEnrollmentAndPersistsExactOriginalGrant() throws Exception {
        String root = "s3://warehouse/system";
        var modelWorker = worker(true);
        var enrolledWorker = new WorkerInfo(modelWorker.workerId(), modelWorker.host(), modelWorker.httpPort(),
                modelWorker.transportPort(), modelWorker.resultServerPort(), modelWorker.healthState(),
                modelWorker.memoryPressure(), modelWorker.cpuUtilization(), modelWorker.inFlightTaskCount(),
                modelWorker.availableMemoryBytes(), modelWorker.lastHeartbeat(), modelWorker.performanceScore(),
                modelWorker.resourcePoolId(), modelWorker.protocolVersion(), modelWorker.rackId(),
                modelWorker.dataLocality(), modelWorker.cacheSummary(), modelWorker.capabilityInventory(), 8443,
                modelWorker.workerExecutionIdentity());
        var selector = new InventoryWorkerSelector(enrolledWorker);
        var catalog = new FixedCatalogRegistry(catalogHandle);
        var traces = new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory();
        var unsigned = new DurableGeneratedValueBuildService(store, submissions, splitPlanner, selector,
                root, catalog, traces);
        bindCompiler(unsigned);
        String fingerprint = GeneratedAuthorityTestFixtures.recordCommit(writeJournal, authorizationScope());
        var write = writeJournal.findByFingerprint(fingerprint).orElseThrow();
        assertThatThrownBy(() -> unsigned.submitCommitted(write, definitions(), TABLE, SNAPSHOT, session()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("independent signed output");
        assertThat(store.listRunnableJobs(10, Long.MAX_VALUE, Instant.now())).isEmpty();
        assertThat(writeJournal.isDeferredWorkAcknowledged(fingerprint)).isFalse();

        // Real persisted graph, fixture-only provider qualification. No SDK object PUT or actual release signature.
        var configured = new DurableGeneratedValueBuildService(store, submissions, splitPlanner, selector,
                root, catalog, traces);
        var storageCatalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName("generated-output").setConnectorProvider("lance")
                .setCatalogIncarnationId("original-output").setCatalogRevision(1)
                .setConfigurationFingerprint(org.pangrova.protocol.v2.Checksum.newBuilder()
                        .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(new byte[32]))).build();
        String scope = org.pangrova.common.crypto.Sha256Digests.sha256Hex(TENANT).substring(0, 32);
        configured.installVersionedOutput(
                new org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement.Enrollment(
                        TENANT, enrolledWorker.workerId(), enrolledWorker.workerExecutionIdentity(),
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                                enrolledWorker.capabilityInventory().toByteArray()), 2048,
                        (artifactId, generation) -> org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder()
                                .setCatalog(storageCatalog).setRequireS3Version(true)
                                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(new byte[32]))
                                .setRootUri(root + "/v2/tenants/" + scope + "/artifacts/" + artifactId
                                        + "/generation-" + generation).build()));
        bindCompiler(configured);
        var jobs = configured.submitCommitted(write, definitions(), TABLE, SNAPSHOT, session());
        assertThat(jobs).hasSize(1);
        var dispatch = store.findDispatchSpec(TENANT, jobs.get(0)).orElseThrow();
        var sink = OperatorBindingSet.parseFrom(dispatch.stageGraph().requireStage(0).bindingSetBytes())
                .getBindingsList().stream().filter(OperatorBinding::hasOutputArtifact).findFirst().orElseThrow();
        assertThat(sink.getOutputArtifact().getStorageAuthority().getRequireS3Version()).isTrue();
        assertThat(sink.getOutputArtifact().getStorageAuthority().getRootUri())
                .isEqualTo(sink.getOutputArtifact().getStagingUri());
        assertThat(sink.getOutputArtifact().getStorageAuthority().getCatalog()).isEqualTo(storageCatalog);
        assertThat(sink.getResources().getObjectStoreWriteBytes()).isEqualTo(2048);
        assertThat(writeJournal.isDeferredWorkAcknowledged(fingerprint)).isTrue();
        verifyRemotePublishedDurableInput(jobs.get(0), sink.getOutputArtifact().getStorageAuthority(), enrolledWorker);
    }

    static void verifyRemoteDurablePublication(javax.sql.DataSource db) throws Exception {
        var fixture = new DurableGeneratedValueBuildServiceTest();
        try {
            fixture.setUp(db);
            fixture.remoteGeneratedOutputRequiresIndependentEnrollmentAndPersistsExactOriginalGrant();
        } finally {
            fixture.closeExecutionProcesses();
        }
    }

    /** Real PG original writer receipt, publication and durable read claim; canonical fixture reports only. */
    private void verifyRemotePublishedDurableInput(String jobId,
            org.pangrova.protocol.v2.ArtifactStorageAuthority authority, WorkerInfo worker) throws Exception {
        var job = store.findJob(TENANT, jobId).orElseThrow();
        var registry = new FixedCatalogRegistry(catalogHandle);
        var publications = ModelAuthorityFixtures.artifacts().generatedPublications(dataSource);
        var splits = new java.util.ArrayList<org.pangrova.protocol.v2.DataSplit>();
        try (var compilation = new org.pangrova.coordinator.task.ConnectorMetadataCompilation()) {
            var accessors = new org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver(registry);
            var validator = new org.pangrova.coordinator.indexing.ddl.ArtifactSnapshotPinValidator(
                    store, registry, session -> accessors.forSession(session).resolveSnapshotPinProvider(), compilation);
            var anchor = executions.takeOwnership(TENANT, jobId, "versioned-generated-owner", 3);
            for (int i = 0; i < job.expectedPages(); i++) {
                var now = Instant.now();
                var page = store.claimNextPage(TENANT, jobId, anchor, 3, Duration.ofMinutes(1), now).orElseThrow();
                var split = org.pangrova.protocol.v2.DataSplit.parseFrom(page.splits().get(0).canonicalSplitBytes());
                splits.add(split.toBuilder().setCatalog(org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory
                        .from(catalogHandle.getDescriptor())).build());
                var outputs = List.of(remoteOutput(job, page, authority, split.getDataObjectId(),
                        "GENERATED_VALUES", 0, 1024, "a".repeat(64)),
                        remoteOutput(job, page, authority, split.getDataObjectId(),
                                "ROW_LOCATORS", 1, 128, "b".repeat(64)));
                if (i == 0) {
                    var value = outputs.get(0);
                    var revision = value.exactRevision().orElseThrow();
                    var forged = new org.pangrova.common.file.ExactObjectRevision(revision.provider(), "f".repeat(64),
                            revision.objectKey(), revision.versionId(), revision.sizeBytes());
                    var changed = new org.pangrova.generation.api.output.GenerationOutput(value.objectId(),
                            value.opaqueUri(), value.objectRole(), value.sourceObjectId(), value.ordinal(), value.scope(),
                            value.sizeBytes(), value.rowCount(), value.checksumSha256(), "", value.s3VersionId(),
                            Optional.of(forged));
                    assertThatThrownBy(() -> store.completePage(generatedCompletion(job, page,
                            List.of(changed, outputs.get(1))))).isInstanceOf(IllegalArgumentException.class);
                    assertThat(store.findJob(TENANT, jobId).orElseThrow().completedPages()).isZero();
                }
                assertThat(store.completePage(generatedCompletion(job, page, outputs))).isTrue();
            }
            var claim = store.claimReadyForPublication(TENANT, jobId, anchor, 3,
                    Duration.ofMinutes(1), Instant.now()).orElseThrow();
            validator.validate(claim);
            setRemoteOutputScope(job, "f".repeat(64));
            assertThatThrownBy(() -> publications.publishClaimed(claim, "versioned-generated-owner", 3, Instant.now()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(store.findPublishedGeneration(TENANT, job.artifactId(), job.stagingGeneration(), job.sourceSnapshot()))
                    .isEmpty();
            setRemoteOutputScope(job, java.util.HexFormat.of().formatHex(authority.getExactRevisionScopeSha256().toByteArray()));
            publications.publishClaimed(claim, "versioned-generated-owner", 3, Instant.now());
            var metadata = catalogHandle.getMetadata(session());
            var selected = metadata.bindRead(session(), metadata.getTableHandle(session(),
                    new org.pangrova.connector.api.metadata.table.SchemaTableName("sales", "documents"))
                    .withTimeTravelSnapshot(SNAPSHOT));
            var reader = new org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment(
                    TENANT, worker.workerId(), worker.workerExecutionIdentity(),
                    Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()), 65536,
                    (artifact, generation) -> authority);
            var absent = new GeneratedValueGenerationBindingResolver(publications, store, validator::validate);
            var prior = absent.prepareDurableTemplate(TENANT, job.sourceId(), "embedding", SNAPSHOT, splits, selected)
                    .orElseThrow();
            assertThatThrownBy(() -> absent.requireDurableOutput(TENANT, prior, splits))
                    .hasMessageContaining("independently enrolled remote reader");
            var resolver = new GeneratedValueGenerationBindingResolver(publications, store, validator::validate,
                    Optional.of(reader));
            var prepared = resolver.prepareDurableTemplate(TENANT, job.sourceId(), "embedding", SNAPSHOT, splits, selected)
                    .orElseThrow();
            resolver.requireDurableOutput(TENANT, prepared, splits);
            assertThat(prepared.artifact().getOriginalGeneratedValuesStorage()).isEqualTo(authority);
            grantGeneratedMaintenance(dataSource);
            org.pangrova.coordinator.feature.GeneratedExportTemplateFixture.verifyVersionedClaim(
                    dataSource, TABLE, TENANT, "embedding", splits, prepared, reader, worker);
        }
    }

    private void setRemoteOutputScope(org.pangrova.generation.api.job.GenerationJob job, String scope) throws Exception {
        try (var connection = dataSource.getConnection(); var update = connection.prepareStatement("""
                UPDATE artifact_build_outputs SET exact_revision_scope_sha256=? WHERE tenant_id=? AND job_id=?
                """)) {
            update.setString(1, scope);
            update.setString(2, job.tenantId());
            update.setString(3, job.jobId());
            assertThat(update.executeUpdate()).isEqualTo(2 * job.expectedPages());
        }
    }

    /** Canonical protocol fixture only, projects its exact supplied metadata, including provider versions. */
    private static org.pangrova.generation.api.page.GenerationPageCompletion generatedCompletion(
            org.pangrova.generation.api.job.GenerationJob job, org.pangrova.generation.api.page.GenerationLease page,
            List<org.pangrova.generation.api.output.GenerationOutput> outputs) throws Exception {
        var unsigned = outputs.stream().map(value -> new org.pangrova.generation.api.output.GenerationOutput(
                value.objectId(), value.opaqueUri(), value.objectRole(), value.sourceObjectId(), value.ordinal(),
                value.scope(), value.sizeBytes(), value.rowCount(), value.checksumSha256(), "")).toList();
        var report = org.pangrova.protocol.v2.TaskReport.parseFrom(
                org.pangrova.metadata.testinfra.GenerationArtifactReportFixture.report(job, page, unsigned)).toBuilder();
        var work = report.getArtifactWork().toBuilder().clearOutputs().clearReportChecksum();
        outputs.stream().map(org.pangrova.generation.codec.format.GenerationOutputWireCodec::encode)
                .forEach(work::addOutputs);
        work.setReportChecksum(org.pangrova.protocol.v2.Checksum.newBuilder()
                .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(com.google.protobuf.ByteString.copyFrom(Sha256Digests.sha256().digest(work.build().toByteArray()))));
        byte[] bytes = report.setArtifactWork(work).build().toByteArray();
        return new org.pangrova.generation.api.page.GenerationPageCompletion(job.tenantId(), job.jobId(), page.pageId(),
                page.fencingToken(), page.ownerEpoch(), bytes, Sha256Digests.sha256Hex(bytes), outputs, Instant.now(),
                org.pangrova.generation.api.execution.GenerationExecutionOwner.from(page.executionAnchor()));
    }

    private static org.pangrova.generation.api.output.GenerationOutput remoteOutput(
            org.pangrova.generation.api.job.GenerationJob job, org.pangrova.generation.api.page.GenerationLease page,
            org.pangrova.protocol.v2.ArtifactStorageAuthority authority, String source, String role, int ordinal,
            long size, String digest) {
        String uri = job.stagingUri() + "/attempt-" + Sha256Digests.sha256Hex(page.pageId() + ":" + page.fencingToken())
                + "/" + role + "-" + digest + ".bin";
        String objectKey = java.net.URI.create(uri).getRawPath().substring(1);
        var revision = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                java.util.HexFormat.of().formatHex(authority.getExactRevisionScopeSha256().toByteArray()),
                objectKey, "provider-version-" + source + "-" + ordinal, size);
        return new org.pangrova.generation.api.output.GenerationOutput(source + ":" + role, uri, role, source, ordinal,
                org.pangrova.generation.api.enums.GenerationOutputScope.SOURCE_OBJECT, size, 2, digest, "",
                revision.versionId(), Optional.of(revision));
    }

    @Test
    void oneCommittedWriteSchedulesEachGeneratedColumnWithItsOriginalProjection() throws Exception {
        verifyMultiColumnBuilds(SharedPostgresContainer.migratedDataSource("generated_multicolumn"));
    }

    @Test
    void recoversAnOriginalSourceReleaseAfterConnectorCompletionWithoutLedgerAck() throws Exception {
        verifyMultiColumnBuilds(SharedPostgresContainer.migratedDataSource("generated_cleanup_recovery"), true);
    }

    static void verifyMultiColumnBuilds(javax.sql.DataSource db) throws Exception {
        verifyMultiColumnBuilds(db, false);
    }

    static void verifyMultiColumnBuilds(javax.sql.DataSource db, boolean interruptedRelease) throws Exception {
        verifyMultiColumnBuilds(db, interruptedRelease, false);
    }

    static void verifyDurableGeneratedExportTemplate(javax.sql.DataSource db) throws Exception {
        verifyMultiColumnBuilds(db, false, true);
    }

    private static void verifyMultiColumnBuilds(javax.sql.DataSource db, boolean interruptedRelease,
            boolean vectorFixture) throws Exception {
        var original = definitions().getDefinitions(0);
        var generated = GeneratedColumnSet.newBuilder().setSchemaVersion(1)
                .addDefinitions(original.toBuilder().clearSourceColumns().addSourceColumns("title"))
                .addDefinitions(original.toBuilder().setTargetColumn("body_embedding")
                        .clearSourceColumns().addSourceColumns("body")).build();
        var fields = new java.util.ArrayList<>(GeneratedBuildTestConnectors.sdkColumns());
        if (vectorFixture) {
            var type = new org.pangrova.types.VectorType(768, org.pangrova.types.enums.VectorElementType.FLOAT);
            fields.set(2, new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column("embedding",
                    org.pangrova.types.enums.PangrovaType.VECTOR, java.util.OptionalInt.of(3), type));
            fields.add(new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column("body_embedding",
                    org.pangrova.types.enums.PangrovaType.VECTOR, java.util.OptionalInt.of(4), type));
        } else {
            fields.add(new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column("body_embedding",
                    org.pangrova.types.enums.PangrovaType.VARBINARY));
        }
        var connector = new SnapshotConnector(GeneratedColumnMetadataCodec.encode(generated), SNAPSHOT,
                () -> {}, fields, vectorFixture ? "ICEBERG" : "fixture", vectorFixture ? "iceberg" : "test");
        var handle = new ConnectorCatalogHandle(new CatalogDescriptor("lake", CatalogType.CONNECTOR,
                vectorFixture ? "iceberg" : "test", CatalogState.ACTIVE,
                vectorFixture ? Map.of("warehouse", "file:///warehouse") : Map.of(), "", Set.of()), connector);
        var registry = new FixedCatalogRegistry(handle);
        var jobs = ModelAuthorityFixtures.artifacts().builds(db);
        var journal = new JdbcWriteCommitJournal(db);
        GeneratedAuthorityTestFixtures.provisionModel(db);
        var scope = GeneratedAuthorityTestFixtures.scope(db, TABLE,
                handle.getMetadata(session()).getTableMetadata(session(), new SnapshotTableHandle("")), generated);
        org.pangrova.metadata.testinfra.GenerationAuthorityFixtures.provision(db, TENANT, "alice", scope);
        var buildService = new DurableGeneratedValueBuildService(jobs,
                ModelAuthorityFixtures.artifacts().generatedSubmissions(db), new SnapshotGenerationSplitPlanner(registry),
                new InventoryWorkerSelector(worker(true)), "file:///warehouse/system", registry,
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        buildService.bindSourceCompiler(selectedCompiler((sql, actor) -> {
            var columns = sql.startsWith("SELECT \"title\"") ? List.of("title") : List.of("body");
            return GeneratedProtectedInputFixtures.compiled(columns, fields, columns);
        }));
        var coordinator = new GeneratedValueMaterializationCoordinator(registry, buildService, db, journal,
                ModelAuthorityFixtures.models(),
                new org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority(),
                org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate::lockPublication,
                TableWriteAuthorityFixture.create());
        coordinator.bindCommitSubscription("lake"::equals);
        String fingerprint = GeneratedAuthorityTestFixtures.recordCommit(journal, scope);
        String later = GeneratedAuthorityTestFixtures.recordCommit(journal, scope, "second-generated-write");
        var event = new CommitEvent(TENANT, "lake", "sales", "documents", List.of(), List.of(), Instant.now(),
                SNAPSHOT, CommitEventType.APPEND, fingerprint);
        // The original committed declaration is still exactly available, even though a
        // legal later current schema now exposes an additional column.
        var evolved = new java.util.ArrayList<>(fields);
        evolved.add(new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column("later",
                org.pangrova.types.enums.PangrovaType.VARCHAR, java.util.OptionalInt.of(fields.size() + 1)));
        connector.evolveCurrentDeclaration(evolved);
        coordinator.onCommit(event);
        var first = jobs.listRunnableJobs(10, Long.MAX_VALUE, Instant.now()).stream()
                .map(GenerationJobStore.RunnableJob::key).toList();
        assertThat(first).hasSize(2);
        var actual = new java.util.HashMap<String, String>();
        for (var key : first) {
            var job = jobs.findJob(TENANT, key.jobId()).orElseThrow();
            assertThat(job.sourceSnapshot()).isEqualTo(SNAPSHOT);
            assertThat(job.expectedPages()).isEqualTo(2);
            var dispatch = jobs.findDispatchSpec(TENANT, key.jobId()).orElseThrow();
            assertThat(dispatch.authorizationScope()).isEqualTo(scope);
            var bindings = OperatorBindingSet.parseFrom(dispatch.stageGraph().requireStage(0).bindingSetBytes());
            assertThat(bindings.getBindingsCount()).isEqualTo(2);
            assertThat(bindings.getBindings(0).getModel().getModel().getVersion()).isEqualTo("model-v7");
            var values = bindings.getBindings(1).getOutputArtifact().getPropertiesList().stream()
                    .filter(property -> property.getName().equals("target_column")
                            || property.getName().equals("source_column.0"))
                    .collect(java.util.stream.Collectors.toMap(org.pangrova.protocol.v2.NamedValue::getName,
                            property -> property.getValue().getStringValue()));
            actual.put(values.get("target_column"), values.get("source_column.0"));
        }
        assertThat(actual).containsExactlyInAnyOrderEntriesOf(Map.of("embedding", "title", "body_embedding", "body"));
        assertThat(journal.isDeferredWorkAcknowledged(fingerprint)).isTrue();
        coordinator.onCommit(event);
        assertThat(jobs.listRunnableJobs(10, Long.MAX_VALUE, Instant.now()))
                .extracting(GenerationJobStore.RunnableJob::key).containsExactlyInAnyOrderElementsOf(first);
        // A second independently COMMITTED write with the same source generation acknowledges
        // only its own redo anchor; the original pin owner and first write remain immutable.
        coordinator.onCommit(new CommitEvent(TENANT, "lake", "sales", "documents", List.of(), List.of(),
                Instant.now(), SNAPSHOT, CommitEventType.APPEND, later));
        assertThat(journal.isDeferredWorkAcknowledged(later)).isTrue();
        assertThat(jobs.listRunnableJobs(10, Long.MAX_VALUE, Instant.now()))
                .extracting(GenerationJobStore.RunnableJob::key).containsExactlyInAnyOrderElementsOf(first);
        for (var key : first) {
            var held = jobs.loadAuthorizedGeneratedValueSnapshotPin(TENANT, key.jobId()).orElseThrow();
            assertThat(held.reservation().source().commitFingerprint()).isEqualTo(fingerprint);
            assertThat(held.state()).isEqualTo(org.pangrova.persistence.generation.api.enums.SnapshotPinState.PINNED);
            assertThat(jobs.findSnapshotPinForJob(TENANT, key.jobId())).isEmpty();
        }
        var index = jobs.reserveSnapshotPin(new org.pangrova.persistence.generation.api.job.SnapshotPinReservation(
                TENANT, "independent-index-fixture", 1, "original-attempt", TABLE.toString(), SNAPSHOT,
                new org.pangrova.generation.api.job.GenerationSubmissionAuthority(TENANT, "alice", scope),
                Instant.now()));
        assertThat(index.state()).isEqualTo(org.pangrova.persistence.generation.api.enums.SnapshotPinState.INTENDED);
        assertThat(jobs.findSnapshotPin(TENANT, index.pinOwner())).isPresent();
        verifyRetainedReadAndCleanup(db, jobs, registry, buildService, first, interruptedRelease, vectorFixture,
                () -> connector.evolveCurrentDeclaration(connector.getMetadata(session())
                        .getTableMetadata(session(), new SnapshotTableHandle(SNAPSHOT)).typedColumns()),
                () -> connector.evolveCurrentDeclaration(evolved));
    }

    /** Ordinary real PG publication/retention and drain fixture, not actual Native object IO. */
    private static void verifyRetainedReadAndCleanup(javax.sql.DataSource db, PostgresGenerationJobStore jobs,
            FixedCatalogRegistry registry, DurableGeneratedValueBuildService service,
            List<GenerationJobKey> keys, boolean interruptedRelease, boolean vectorFixture,
            Runnable alignFeatureSchema, Runnable restoreEvolvedSchema) throws Exception {
        var selectedJob = jobs.findJob(TENANT, keys.get(0).jobId()).orElseThrow();
        var other = keys.stream().filter(key -> !key.jobId().equals(selectedJob.jobId())).findFirst().orElseThrow();
        var otherJob = jobs.findJob(TENANT, other.jobId()).orElseThrow();
        var saved = new java.util.ArrayList<org.pangrova.protocol.v2.DataSplit>();
        var publications = ModelAuthorityFixtures.artifacts().generatedPublications(db);
        try (var execution = new org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures(db);
                var compilation = new org.pangrova.coordinator.task.ConnectorMetadataCompilation()) {
            var accessors = new org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver(registry);
            var validator = new org.pangrova.coordinator.indexing.ddl.ArtifactSnapshotPinValidator(
                    jobs, registry, session -> accessors.forSession(session).resolveSnapshotPinProvider(), compilation);
            validator.validate(selectedJob);
            for (int ordinal = 0; ordinal < selectedJob.expectedPages(); ordinal++) {
                var now = Instant.now();
                var page = jobs.claimNextPage(TENANT, selectedJob.jobId(),
                        execution.takeOwnership(TENANT, selectedJob.jobId(), "generated-coordinator", 7), 7,
                        Duration.ofMinutes(1), now).orElseThrow();
                var split = org.pangrova.protocol.v2.DataSplit.parseFrom(page.splits().get(0).canonicalSplitBytes());
                saved.add(split);
                var object = split.getDataObjectId();
                var values = new org.pangrova.generation.api.output.GenerationOutput("values-" + ordinal,
                        selectedJob.stagingUri() + "/values-" + ordinal, "GENERATED_VALUES", object, 0,
                        org.pangrova.generation.api.enums.GenerationOutputScope.SOURCE_OBJECT, 1024, 2,
                        "a".repeat(64), "");
                var locators = new org.pangrova.generation.api.output.GenerationOutput("locators-" + ordinal,
                        selectedJob.stagingUri() + "/locators-" + ordinal, "ROW_LOCATORS", object, 1,
                        org.pangrova.generation.api.enums.GenerationOutputScope.SOURCE_OBJECT, 128, 2,
                        "b".repeat(64), "");
                if (vectorFixture && ordinal == 0) {
                    // An original local writer must never acquire an S3 role from a Worker receipt.
                    var revision = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                            "a".repeat(64), "not-original-storage", "forged-version", values.sizeBytes());
                    var forged = new org.pangrova.generation.api.output.GenerationOutput(values.objectId(),
                            "s3://foreign-bucket/not-original-storage", values.objectRole(), values.sourceObjectId(),
                            values.ordinal(), values.scope(), values.sizeBytes(), values.rowCount(), values.checksumSha256(),
                            "", revision.versionId(),
                            Optional.of(revision));
                    assertThatThrownBy(() -> jobs.completePage(generatedCompletion(selectedJob, page,
                            List.of(forged, locators)))).hasMessageContaining("cannot acquire provider authority");
                    assertThat(jobs.findJob(TENANT, selectedJob.jobId()).orElseThrow().completedPages()).isZero();
                }
                assertThat(jobs.completePage(org.pangrova.metadata.testinfra.GenerationArtifactReportFixture.completion(
                        selectedJob, page, List.of(values, locators), now))).isTrue();
            }
            var now = Instant.now();
            var claim = jobs.claimReadyForPublication(TENANT, selectedJob.jobId(),
                    execution.takeOwnership(TENANT, selectedJob.jobId(), "generated-coordinator", 7), 7,
                    Duration.ofMinutes(1), now).orElseThrow();
            validator.validate(claim);
            publications.publishClaimed(claim, "generated-coordinator", 7, now);

            var catalog = registry.getCatalog("lake");
            var metadata = catalog.getMetadata(session());
            var selected = metadata.bindRead(session(), metadata.getTableHandle(
                    session(), new org.pangrova.connector.api.metadata.table.SchemaTableName("sales", "documents"))
                    .withTimeTravelSnapshot(SNAPSHOT));
            var catalogWire = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(
                    catalog.getDescriptor());
            var actualSplits = saved.stream().map(split -> split.toBuilder().setCatalog(catalogWire).build()).toList();
            var bindings = OperatorBindingSet.parseFrom(jobs.findDispatchSpec(TENANT, selectedJob.jobId())
                    .orElseThrow().stageGraph().requireStage(0).bindingSetBytes());
            String column = bindings.getBindings(1).getOutputArtifact().getPropertiesList().stream()
                    .filter(property -> property.getName().equals("target_column")).findFirst().orElseThrow()
                    .getValue().getStringValue();
            var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
            var read = anchors.tryAcquireQuery("generated-held-read", "generated-coordinator", "read-process",
                    Duration.ofMinutes(1), TENANT).orElseThrow().anchor();
            var resolver = new org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver(
                    publications, jobs, validator::validate);
            if (vectorFixture) grantGeneratedMaintenance(db);
            verifyUnsignedDurableTemplate(db, resolver, selectedJob, column, actualSplits, selected,
                    read.executionId(), catalogWire, vectorFixture, registry, alignFeatureSchema, restoreEvolvedSchema);
            assertThat(resolver.resolveRetainedTemplate(TENANT, selectedJob.sourceId(), column, SNAPSHOT,
                    actualSplits, selected, read.executionId())).isPresent();
            assertThat(readReferences(db, read.executionId())).isEqualTo(1);
            assertThat(anchors.releaseLocallyDrainedQuery(read)).isTrue();
            assertThat(readReferences(db, read.executionId())).isZero();
        }
        if (!vectorFixture) grantGeneratedMaintenance(db);
        var target = new GeneratedValueMaintenanceTarget(TENANT, "alice", TABLE.catalog(), TABLE.schema(),
                TABLE.table());
        assertThat(jobs.listOwnedGeneratedValueBuilds(target)).hasSize(2)
                .extracting(org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildStatus::state)
                .containsExactlyInAnyOrder(GenerationJobState.PUBLISHED, GenerationJobState.QUEUED);
        // Preserve the original grace-period fixture while using the actual owned cancellation transaction.
        assertThat(jobs.cancelOwnedGeneratedValueBuilds(target, otherJob.artifactId(),
                Instant.now().minus(Duration.ofHours(2)))).isEqualTo(1);
        assertThat(jobs.cancelOwnedGeneratedValueBuilds(target, otherJob.artifactId(), Instant.now())).isZero();
        assertThat(jobs.resumeOwnedGeneratedValueBuild(target, selectedJob.artifactId(), Instant.now())).isZero();
        var otherActor = new GeneratedValueMaintenanceTarget(TENANT, "bob", TABLE.catalog(), TABLE.schema(),
                TABLE.table());
        assertThatThrownBy(() -> jobs.resumeOwnedGeneratedValueBuild(otherActor, otherJob.artifactId(), Instant.now()))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(jobs.resumeOwnedGeneratedValueBuild(target, otherJob.artifactId(), Instant.now())).isOne();
        assertThat(jobs.resumeOwnedGeneratedValueBuild(target, otherJob.artifactId(), Instant.now())).isZero();
        assertThat(jobs.cancelOwnedGeneratedValueBuilds(target, otherJob.artifactId(),
                Instant.now().minus(Duration.ofHours(2)))).isOne();
        if (interruptedRelease) {
            recoverInterruptedSourceRelease(db, registry, jobs, otherJob.jobId());
        } else {
            service.cleanupDrainedSnapshotPins(() -> true);
        }
        assertThat(jobs.loadAuthorizedGeneratedValueSnapshotPin(TENANT, otherJob.jobId()).orElseThrow().state())
                .isEqualTo(SnapshotPinState.RELEASED);
        assertThatThrownBy(() -> jobs.resumeOwnedGeneratedValueBuild(target, otherJob.artifactId(), Instant.now()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("original snapshot");
        var published = jobs.loadAuthorizedGeneratedValueSnapshotPin(TENANT, selectedJob.jobId()).orElseThrow();
        assertThat(published.state()).isEqualTo(SnapshotPinState.PINNED);
        var owner = SnapshotPinOwner.forGeneratedValueGeneration(published.reservation().ownerDigest());
        assertThat(fixtureSourcePins(registry)
                .getSnapshotPinsForIndex(TABLE.catalog(), TABLE.schema(), TABLE.table(), owner.indexId())).hasSize(1);
        assertThat(jobs.findPublishedGeneration(TENANT, selectedJob.artifactId(),
                selectedJob.stagingGeneration(), selectedJob.sourceSnapshot())).isPresent();
    }

    private static org.pangrova.connector.api.metadata.SnapshotPinProvider fixtureSourcePins(FixedCatalogRegistry registry) {
        return registry.getCatalog("lake").getMetadata(session()).getGeneratedValueSnapshotPinProvider(session())
                .orElseThrow();
    }

    private static void recoverInterruptedSourceRelease(javax.sql.DataSource db, FixedCatalogRegistry registry,
            PostgresGenerationJobStore jobs, String jobId) {
        var held = jobs.loadAuthorizedGeneratedValueSnapshotPin(TENANT, jobId).orElseThrow();
        var original = held.reservation();
        var owner = SnapshotPinOwner.forGeneratedValueGeneration(original.ownerDigest());
        Instant claimedAt = Instant.now();
        Instant cutoff = claimedAt.minus(Duration.ofHours(1));
        var claim = jobs.claimGeneratedValueSnapshotPinCleanup(TENANT, original.pinOwner(), cutoff, claimedAt)
                .orElseThrow();
        assertThat(claim.state()).isEqualTo(SnapshotPinState.RELEASING);
        assertThat(claim.reservation()).isEqualTo(original);

        var pins = fixtureSourcePins(registry);
        assertThat(pins.getSnapshotPinsForIndex(TABLE.catalog(), TABLE.schema(), TABLE.table(), owner.indexId()))
                .hasSize(1);
        // The first maintenance pass completed the exact connector effect but stopped before ledger finalization.
        GeneratedValueCleanupRecoveryFixture.releaseBeforeFinalization(original, registry);
        assertThat(pins.getSnapshotPinsForIndex(TABLE.catalog(), TABLE.schema(), TABLE.table(), owner.indexId()))
                .isEmpty();
        assertThat(jobs.listGeneratedValueSnapshotPinCleanup(10, cutoff, claimedAt.plusSeconds(1))).isEmpty();
        assertThat(jobs.loadAuthorizedGeneratedValueSnapshotPin(TENANT, jobId)).hasValueSatisfying(unsettled -> {
            assertThat(unsettled.state()).isEqualTo(SnapshotPinState.RELEASING);
            assertThat(unsettled.reservation()).isEqualTo(original);
        });

        var reopened = ModelAuthorityFixtures.artifacts().builds(db);
        // Use the original durable operation's explicit clock: no sleeps, clock changes, or raw state updates.
        assertThat(reopened.claimGeneratedValueSnapshotPinCleanup(TENANT, original.pinOwner(), cutoff,
                claimedAt.plus(Duration.ofMinutes(14)))).isEmpty();
        Instant successorAt = claimedAt.plus(Duration.ofMinutes(16));
        assertThat(reopened.listGeneratedValueSnapshotPinCleanup(10, cutoff, successorAt))
                .containsExactly(claim);
        var resumed = reopened.claimGeneratedValueSnapshotPinCleanup(TENANT, original.pinOwner(), cutoff,
                successorAt).orElseThrow();
        assertThat(resumed.state()).isEqualTo(SnapshotPinState.RELEASING);
        assertThat(resumed.reservation()).isEqualTo(original);
        GeneratedValueCleanupRecoveryFixture.releaseBeforeFinalization(resumed.reservation(), registry);
        assertThat(pins.getSnapshotPinsForIndex(TABLE.catalog(), TABLE.schema(), TABLE.table(), owner.indexId()))
                .isEmpty();
        assertThat(reopened.markGeneratedValueSnapshotPinReleased(TENANT, original.pinOwner(), successorAt)).isTrue();
        var released = reopened.loadAuthorizedGeneratedValueSnapshotPin(TENANT, jobId).orElseThrow();
        assertThat(released.state()).isEqualTo(SnapshotPinState.RELEASED);
        assertThat(released.reservation()).isEqualTo(original);
        assertThat(reopened.findJob(TENANT, jobId)).hasValueSatisfying(job ->
                assertThat(job.state()).isEqualTo(GenerationJobState.CANCELLED));
        assertThat(reopened.listGeneratedValueSnapshotPinCleanup(10, cutoff, successorAt)).isEmpty();
    }

    private static int readReferences(javax.sql.DataSource db, String execution) throws java.sql.SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT COUNT(*) FROM artifact_snapshot_pin_references WHERE execution_id=?")) {
            statement.setString(1, execution);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new AssertionError("Missing original reference count");
                return rows.getInt(1);
            }
        }
    }

    @Test
    void zeroPageEmptyGenerationHasNoPretendPhysicalHold() throws Exception {
        verifyEmpty(SharedPostgresContainer.migratedDataSource("generated_empty_retained"));
    }

    static void verifyEmpty(javax.sql.DataSource db) {
        String empty = SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT;
        var connector = new SnapshotConnector(GeneratedColumnMetadataCodec.encode(definitions()), empty,
                () -> { throw new AssertionError("Exact EMPTY must not enumerate physical source splits"); });
        var handle = new ConnectorCatalogHandle(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()), connector);
        var registry = new FixedCatalogRegistry(handle);
        var jobs = ModelAuthorityFixtures.artifacts().builds(db);
        var journal = new JdbcWriteCommitJournal(db);
        GeneratedAuthorityTestFixtures.provisionModel(db);
        var scope = GeneratedAuthorityTestFixtures.scope(db, TABLE,
                handle.getMetadata(session()).getTableMetadata(session(), new SnapshotTableHandle("")), definitions());
        org.pangrova.metadata.testinfra.GenerationAuthorityFixtures.provision(db, TENANT, "alice", scope);
        var service = new DurableGeneratedValueBuildService(jobs,
                ModelAuthorityFixtures.artifacts().generatedSubmissions(db), new SnapshotGenerationSplitPlanner(registry),
                new InventoryWorkerSelector(worker(true)), "file:///warehouse/system", registry,
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        bindCompiler(service);
        String fingerprint = GeneratedAuthorityTestFixtures.recordCommit(journal, scope);
        var write = journal.findByFingerprint(fingerprint).orElseThrow();
        var jobId = service.submitCommitted(write, definitions(), TABLE, empty, session()).get(0);
        var job = jobs.findJob(TENANT, jobId).orElseThrow();
        assertThat(job.expectedPages()).isZero();
        assertThat(job.state()).isEqualTo(GenerationJobState.READY_TO_PUBLISH);
        assertThat(job.dependencySet().nativeSourceIdentity(TABLE.toString(), empty)).isPresent();
        assertThat(jobs.loadAuthorizedGeneratedValueSnapshotPin(TENANT, jobId)).isEmpty();
        assertThat(journal.isDeferredWorkAcknowledged(fingerprint)).isTrue();
        verifyOwnedBackfillSql(db, registry, service, journal);
        assertThat(jobs.cancelJob(TENANT, jobId, "model authority revoked", Instant.now())).isTrue();
        var target = new GeneratedValueMaintenanceTarget(TENANT, "alice", TABLE.catalog(), TABLE.schema(),
                TABLE.table());
        assertThatThrownBy(() -> jobs.resumeOwnedGeneratedValueBuild(target, job.artifactId(), Instant.now()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("explicitly cancelled");
        assertThat(jobs.findJob(TENANT, jobId).orElseThrow().state()).isEqualTo(GenerationJobState.CANCELLED);
    }

    private static void verifyUnsignedDurableTemplate(javax.sql.DataSource db,
            org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver resolver,
            org.pangrova.generation.api.job.GenerationJob selectedJob, String column,
            List<org.pangrova.protocol.v2.DataSplit> actualSplits,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected, String executionId,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalogWire, boolean vectorFixture,
            org.pangrova.metadata.catalog.registry.CatalogRegistry registry,
            Runnable alignFeatureSchema, Runnable restoreEvolvedSchema) throws Exception {
        var durable = resolver.prepareDurableTemplate(TENANT, selectedJob.sourceId(), column, SNAPSHOT,
                actualSplits, selected).orElseThrow();
        assertThat(durable.artifact().getArtifactId()).isEqualTo(selectedJob.artifactId());
        assertThat(durable.artifact().getSplitObjectsCount()).isZero();
        assertThat(durable.artifact().hasBindingChecksum()).isFalse();
        assertThat(durable.definitionSnapshot()).isPresent();
        assertThat(readReferences(db, executionId)).isZero();
        if (vectorFixture) {
            org.pangrova.coordinator.feature.GeneratedExportTemplateFixture.verify(
                    db, resolver, selected, actualSplits, TENANT, selectedJob.sourceId(), column, durable,
                    registry, session(), alignFeatureSchema, restoreEvolvedSchema);
            assertThat(readReferences(db, executionId)).isZero();
        }
        assertThatThrownBy(() -> resolver.prepareDurableTemplate(TENANT, selectedJob.sourceId(), column,
                SNAPSHOT, actualSplits.subList(0, 1), selected))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exactly cover");
        var wrongDeployment = actualSplits.stream().map(split -> split.toBuilder().setCatalog(
                catalogWire.toBuilder().setCatalogRevision(catalogWire.getCatalogRevision() + 1)).build()).toList();
        assertThatThrownBy(() -> resolver.prepareDurableTemplate(TENANT, selectedJob.sourceId(), column,
                SNAPSHOT, wrongDeployment, selected)).isInstanceOf(IllegalStateException.class);
    }

    private static void grantGeneratedMaintenance(javax.sql.DataSource db) {
        new JdbcGrantStore(db).addGrant(PrivilegeGrant.of("artifact_builder", Privilege.ALTER, "TABLE",
                TABLE.catalog(), TABLE.schema(), TABLE.table(), null));
    }

    /** Actual existing AST tasks, original subject/permissions and durable zero-page job. */
    private static void verifyOwnedBackfillSql(javax.sql.DataSource db, FixedCatalogRegistry registry,
            DurableGeneratedValueBuildService service, JdbcWriteCommitJournal journal) {
        grantGeneratedMaintenance(db);
        var owner = new GeneratedValueMaterializationCoordinator(registry, service, db, journal,
                ModelAuthorityFixtures.models(),
                new org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority(),
                org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate::lockPublication,
                TableWriteAuthorityFixture.create());
        var access = new DynamicRbacAccessControl(new JdbcGrantStore(db), new JdbcRoleStore(db),
                new RowLevelSecurityFilter(new JdbcRowPolicyStore(db)),
                new ColumnMaskingProcessor(new JdbcColumnMaskStore(db)));
        var tasks = new java.util.HashMap<Class<? extends Statement>, MetadataTask<?>>();
        GeneratedValueBackfillTasks.register(tasks, owner, access);
        var factory = new MetadataExecutionFactory(tasks);
        var query = new QuerySession("generated-backfill-control", Map.of(),
                new UserIdentity("alice", Set.of(), Map.of("tenant_id", TENANT), Instant.EPOCH),
                TENANT, Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var context = new StatementExecutionContext(null, query.queryId(), query);
        var table = Identifier.of(TABLE.catalog(), TABLE.schema(), TABLE.table());
        var show = new ShowBackfillStatusStatement(table);
        assertThat(factory.execute(show, context).rows()).singleElement().satisfies(row -> {
            assertThat(row.getString("state")).isEqualTo("READY_TO_PUBLISH");
            assertThat(row.getInt("expected_pages")).isZero();
        });
        var cancel = new CancelBackfillStatement(table, definitions().getDefinitions(0).getTargetColumn());
        assertThat(factory.execute(cancel, context).rows()).singleElement().satisfies(row ->
                assertThat(row.getInt("cancelled_jobs")).isOne());
        assertThat(factory.execute(cancel, context).rows()).singleElement().satisfies(row ->
                assertThat(row.getInt("cancelled_jobs")).isZero());
        assertThat(factory.execute(show, context).rows()).singleElement().satisfies(row ->
                assertThat(row.getString("state")).isEqualTo("CANCELLED"));
        assertThat(org.pangrova.query.statement.StatementClassifier.requiresLeaderRouting(cancel)).isTrue();
        assertThat(org.pangrova.query.statement.StatementClassifier.requiresDdlAudit(cancel)).isTrue();
        var resume = new org.pangrova.parser.api.ast.statement.BackfillColumnStatement(
                table, cancel.columnName(), Optional.empty(), java.util.OptionalInt.empty(), java.util.OptionalInt.empty());
        assertThat(org.pangrova.query.statement.StatementClassifier.requiresLeaderRouting(resume)).isTrue();
        assertThat(org.pangrova.query.statement.StatementClassifier.requiresDdlAudit(resume)).isTrue();
        assertThat(factory.execute(resume, context).rows()).singleElement().satisfies(row ->
                assertThat(row.getInt("resumed_jobs")).isOne());
        assertThat(factory.execute(resume, context).rows()).singleElement().satisfies(row ->
                assertThat(row.getInt("resumed_jobs")).isZero());
        assertThat(factory.execute(show, context).rows()).singleElement().satisfies(row ->
                assertThat(row.getString("state")).isEqualTo("READY_TO_PUBLISH"));
    }

    private void assertFirstPinnedPage(String jobId) {
        var firstPage = store.claimNextPage(
                TENANT, jobId, executions.takeOwnership(TENANT, jobId, "coordinator-a", 3), 3,
                Duration.ofMinutes(1), Instant.now())
                .orElseThrow();
        assertThat(firstPage.sourceObjectIds()).containsExactly("object-0");
        assertThat(firstPage.splits()).singleElement().satisfies(split ->
                assertThat(split.canonicalSplitBytes()).isNotEmpty());
    }

    @Test
    void missingNativeMaterializerFailsBeforeDurableJobCreation() {
        var service = new DurableGeneratedValueBuildService(
                store, submissions, splitPlanner,
                new InventoryWorkerSelector(worker(false)),
                "file:///warehouse/system", new FixedCatalogRegistry(catalogHandle), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());

        bindCompiler(service);
        String fingerprint = GeneratedAuthorityTestFixtures.recordCommit(writeJournal, authorizationScope());
        assertThatThrownBy(() -> service.submitCommitted(writeJournal.findByFingerprint(fingerprint).orElseThrow(),
                definitions(), TABLE, SNAPSHOT, session()))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("jointly advertises");
        assertThat(store.listRunnableJobs(10, Long.MAX_VALUE, Instant.now())).isEmpty();
        assertThat(writeJournal.isDeferredWorkAcknowledged(fingerprint)).isFalse();
    }

    @Test
    void productionCommitBridgeAdmitsAsyncAndPersistsExactSnapshotWork() {
        var service = new DurableGeneratedValueBuildService(
                store, submissions, splitPlanner,
                new InventoryWorkerSelector(worker(true)),
                "file:///warehouse/system", new FixedCatalogRegistry(catalogHandle), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        var coordinator = new GeneratedValueMaterializationCoordinator(
                new FixedCatalogRegistry(catalogHandle), service, dataSource, writeJournal,
                        ModelAuthorityFixtures.models(),
                new org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority(),
                org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate::lockPublication, TableWriteAuthorityFixture.create());
        coordinator.bindCommitSubscription("lake"::equals);
        bindCompiler(service);

        coordinator.requireWriteAdmission(
                TABLE, definitions(),
                new UserIdentity(
                        "alice", Set.of(), Map.of("tenant_id", TENANT), Instant.EPOCH),
                "INSERT");
        String fingerprint = GeneratedAuthorityTestFixtures.recordCommit(writeJournal, authorizationScope());
        coordinator.onCommit(new CommitEvent(
                TENANT, "lake", "sales", "documents",
                List.of("s3://bucket/object-0.parquet"), List.of(), Instant.now(),
                SNAPSHOT, CommitEventType.APPEND, fingerprint));

        assertThat(store.listRunnableJobs(10, Long.MAX_VALUE, Instant.now()))
                .extracting(GenerationJobStore.RunnableJob::key)
                .singleElement()
                .satisfies(key -> {
                    assertThat(key).isEqualTo(new GenerationJobKey(
                            TENANT, key.jobId()));
                    assertThat(store.findJob(key.tenantId(), key.jobId()).orElseThrow()
                            .sourceSnapshot()).isEqualTo(SNAPSHOT);
                });
    }

    @Test
    void descriptorFailureRollsBackEveryJobAndAcknowledgementThenAllowsExactRetry() throws Exception {
        var service = new DurableGeneratedValueBuildService(store, submissions, splitPlanner,
                new InventoryWorkerSelector(worker(true)), "file:///warehouse/system",
                new FixedCatalogRegistry(catalogHandle), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        bindCompiler(service);
        String fingerprint = GeneratedAuthorityTestFixtures.recordCommit(writeJournal, authorizationScope());
        var write = writeJournal.findByFingerprint(fingerprint).orElseThrow();
        sql("CREATE FUNCTION reject_generated_descriptor() RETURNS trigger LANGUAGE plpgsql "
                + "AS $$ BEGIN RAISE EXCEPTION 'descriptor failure'; END $$");
        sql("CREATE TRIGGER reject_generated_descriptor BEFORE INSERT ON generated_value_artifacts "
                + "FOR EACH ROW EXECUTE FUNCTION reject_generated_descriptor()");
        assertThatThrownBy(() -> service.submitCommitted(write, definitions(), TABLE, SNAPSHOT, session()))
                .isInstanceOf(org.pangrova.persistence.catalog.api.exception.MetastoreException.class);
        assertThat(store.listRunnableJobs(10, Long.MAX_VALUE, Instant.now())).isEmpty();
        assertThat(writeJournal.isDeferredWorkAcknowledged(fingerprint)).isFalse();
        sql("DROP TRIGGER reject_generated_descriptor ON generated_value_artifacts");
        assertThat(service.submitCommitted(write, definitions(), TABLE, SNAPSHOT, session())).hasSize(1);
        assertThat(writeJournal.isDeferredWorkAcknowledged(fingerprint)).isTrue();
    }

    @Test
    void alreadyAcknowledgedCommitDoesNotRecompileOrReauthorizeAfterRevocation() throws Exception {
        var service = new DurableGeneratedValueBuildService(store, submissions, splitPlanner,
                new InventoryWorkerSelector(worker(true)), "file:///warehouse/system",
                new FixedCatalogRegistry(catalogHandle), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        var coordinator = new GeneratedValueMaterializationCoordinator(
                new FixedCatalogRegistry(catalogHandle), service, dataSource, writeJournal,
                        ModelAuthorityFixtures.models(),
                new org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority(),
                org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate::lockPublication, TableWriteAuthorityFixture.create());
        coordinator.bindCommitSubscription("lake"::equals);
        var compilations = new AtomicInteger();
        service.bindSourceCompiler(selectedCompiler((sql, actor) -> {
            compilations.incrementAndGet();
            return GeneratedProtectedInputFixtures.compiled();
        }));
        String fingerprint = GeneratedAuthorityTestFixtures.recordCommit(writeJournal, authorizationScope());
        var event = new CommitEvent(TENANT, "lake", "sales", "documents", List.of(), List.of(),
                Instant.now(), SNAPSHOT, CommitEventType.APPEND, fingerprint);
        coordinator.onCommit(event);
        int beforeReplay = compilations.get();
        sql("DELETE FROM security_grants");
        coordinator.onCommit(event);
        assertThat(compilations).hasValue(beforeReplay);
        assertThat(writeJournal.isDeferredWorkAcknowledged(fingerprint)).isTrue();
        assertThat(store.listRunnableJobs(10, Long.MAX_VALUE, Instant.now())).hasSize(1);
    }

    private void sql(String statement) throws java.sql.SQLException {
        try (var connection = dataSource.getConnection(); var command = connection.createStatement()) {
            command.execute(statement);
        }
    }

    @Test
    void generatedInsertUsesAuthenticatedUserAndResolvedTenantBeforeNativeDispatch() {
        var selector = new InventoryWorkerSelector(worker(true));
        var service = new DurableGeneratedValueBuildService(
                store, submissions, splitPlanner, selector,
                "file:///warehouse/system", new FixedCatalogRegistry(catalogHandle), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        var registry = new FixedCatalogRegistry(catalogHandle);
        var coordinator = new GeneratedValueMaterializationCoordinator(registry, service, dataSource, writeJournal,
                ModelAuthorityFixtures.models(),
                new org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority(),
                org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate::lockPublication, TableWriteAuthorityFixture.create());
        coordinator.bindCommitSubscription("lake"::equals);
        AtomicInteger dispatches = new AtomicInteger();
        var factory = new PlanExecutionFactory(new PlanExecutionFactoryContext(
                (state, session, statement) -> {
                    dispatches.incrementAndGet();
                    return java.util.concurrent.CompletableFuture.completedFuture(new DispatchResult("worker.invalid", "task-1",
                            new ResultEndpoint("worker.invalid", 1, "ticket", "grpc")));
                }, null, (sql, session) -> sql, registry, coordinator));
        var statement = new InsertSelectStatement(
                Identifier.of("lake", "sales", "documents"), Optional.empty(),
                false, new SetQuery(List.of(new Query(false,
                        List.of(new AllColumns()),
                        List.of(new TableRef(Identifier.of("lake", "sales", "documents"))), List.of(),
                        Optional.empty(), List.of(), Optional.empty(), Optional.empty(), List.of(), List.of(),
                        Optional.empty(),
                        Optional.empty(), Optional.empty()))));
        Instant authenticatedAt = Instant.parse("2026-01-01T00:00:00Z");
        var user = new UserIdentity("alice", Set.of("model-users"),
                Map.of("tenant_id", "untrusted-tenant", "department", "search"),
                authenticatedAt);
        var session = new QuerySession(
                "generated-insert", Map.of(), user, TENANT, java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());

        factory.execute(statement, new StatementExecutionContext(
                new QueryStateMachine(), session.queryId(), session));

        assertThat(dispatches).hasValue(1);
        assertThat(selector.resolvedUser).isNotNull();
        assertThat(selector.resolvedUser.principal()).isEqualTo("alice");
        assertThat(selector.resolvedUser.groups()).containsExactly("model-users");
        assertThat(selector.resolvedUser.attributes())
                .containsEntry("tenant_id", TENANT)
                .containsEntry("department", "search");
        assertThat(selector.resolvedUser.authenticatedAt()).isEqualTo(authenticatedAt);

        var unauthenticated = new QuerySession(
                "generated-denied", Map.of(), null, TENANT, java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        assertThatThrownBy(() -> factory.execute(statement, new StatementExecutionContext(
                new QueryStateMachine(), unauthenticated.queryId(),
                unauthenticated)))
                .hasMessageContaining("authenticated user and resolved tenant");
        assertThat(dispatches).hasValue(1);
    }

    @Test
    void syncGeneratedWriteRequiresSameAtomicNativeWriteRelation() {
        var service = new DurableGeneratedValueBuildService(
                store, submissions, splitPlanner,
                new InventoryWorkerSelector(worker(true)),
                "file:///warehouse/system", new FixedCatalogRegistry(catalogHandle), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        var coordinator = new GeneratedValueMaterializationCoordinator(
                new FixedCatalogRegistry(catalogHandle), service, dataSource, writeJournal,
                        ModelAuthorityFixtures.models(),
                new org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority(),
                org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate::lockPublication, TableWriteAuthorityFixture.create());
        coordinator.bindCommitSubscription("lake"::equals);
        GeneratedColumnSet sync = definitions().toBuilder()
                .setDefinitions(0, definitions().getDefinitions(0).toBuilder()
                        .setExecutionMode(ExecutionMode.EXECUTION_MODE_SYNC))
                .build();

        assertThatThrownBy(() -> coordinator.requireWriteAdmission(
                TABLE, sync, null, "UPDATE"))
                .hasMessageContaining("same atomic commit");
    }

    @Test
    void writeAdmissionFailsClosedWhenCatalogCommitDeliveryIsNotWired() {
        var service = new DurableGeneratedValueBuildService(
                store, submissions, splitPlanner,
                new InventoryWorkerSelector(worker(true)),
                "file:///warehouse/system", new FixedCatalogRegistry(catalogHandle), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        var coordinator = new GeneratedValueMaterializationCoordinator(
                new FixedCatalogRegistry(catalogHandle), service, dataSource, writeJournal,
                        ModelAuthorityFixtures.models(),
                new org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority(),
                org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate::lockPublication, TableWriteAuthorityFixture.create());

        assertThatThrownBy(() -> coordinator.requireWriteAdmission(
                TABLE, definitions(), null, "MERGE"))
                .hasMessageContaining("no durable connector commit listener")
                .hasMessageContaining("lake");
    }

    private org.pangrova.security.api.authorization.DeferredAuthorizationScope authorizationScope() {
        return GeneratedAuthorityTestFixtures.scope(dataSource, TABLE,
                catalogHandle.getMetadata(session()).getTableMetadata(session(), new SnapshotTableHandle("")), definitions());
    }

    private static void bindCompiler(DurableGeneratedValueBuildService service) {
        service.bindSourceCompiler(selectedCompiler((sql, actor) -> GeneratedProtectedInputFixtures.compiled()));
    }

    private static org.pangrova.coordinator.ai.embedding.GeneratedSourceCompiler selectedCompiler(
            org.pangrova.coordinator.ai.embedding.GeneratedSourceCompiler original) {
        return new org.pangrova.coordinator.ai.embedding.GeneratedSourceCompiler() {
            @Override
            public org.pangrova.planner.analysis.AuthorizedRelation compile(String sql, QuerySession actor) {
                return original.compile(sql, actor);
            }

            @Override
            public org.pangrova.planner.analysis.AuthorizedRelation compileSelected(String sql, QuerySession actor,
                    QualifiedTableName table,
                    org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected) {
                var snapshots = actor.sourceSnapshots();
                var session = SessionContextConverter.toConnectorSession(actor);
                var bound = PlanningSnapshotSelectors.bindExactSources(
                        session, snapshots, Map.of(table, selected), Map.of());
                assertThat(PlanningSnapshotSelectors.hasExactSourceScope(bound)).isTrue();
                var wrong = Map.of(PlanningSnapshotSelectors.tableKey(table.catalog(), table.schema(), table.table()),
                        selected.snapshotId().orElse(0) + 1);
                assertThatThrownBy(() -> PlanningSnapshotSelectors.bindExactSources(
                        session, wrong, Map.of(table, selected), Map.of()))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("mismatched exact selected source");
                if (selected.snapshotId().isPresent()) {
                    assertThat(snapshots).containsExactlyEntriesOf(
                            Map.of(table.toString(), selected.snapshotId().getAsLong()));
                } else {
                    assertThat(snapshots).isEmpty();
                }
                var compiled = original.compile(sql, actor);
                return GeneratedProtectedInputFixtures.compiled(compiled.outputNames(),
                        selected.declaration().metadata().typedColumns(), compiled.sources().get(0).tableColumns(),
                        Optional.of(selected));
            }
        };
    }

    private static GeneratedColumnSet definitions() {
        return GeneratedColumnSet.newBuilder()
                .setSchemaVersion(1)
                .addDefinitions(GeneratedColumnDefinition.newBuilder()
                        .setTargetColumn("embedding")
                        .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                        .setLogicalModelName("catalog.embed")
                        .addSourceColumns("title")
                        .addSourceColumns("body")
                        .setExecutionMode(ExecutionMode.EXECUTION_MODE_ASYNC)
                        .setOutputType(VectorLogicalType.create(768)))
                .build();
    }

    private static ConnectorSession session() {
        return new ConnectorSession() {
            @Override
            public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return java.util.Optional.empty();
            }

            @Override
            public String getUser() {
                return "alice";
            }

            @Override
            public Optional<String> getCatalog() {
                return Optional.of("lake");
            }

            @Override
            public Optional<String> getSchema() {
                return Optional.of("sales");
            }

            @Override
            public Map<String, String> getProperties() {
                return Map.of("tenant_id", TENANT);
            }
        };
    }

}
