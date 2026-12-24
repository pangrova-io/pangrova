package org.pangrova.coordinator.generation;

import org.pangrova.metadata.testinfra.GenerationArtifactReportFixture;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildMetadataStore.Declaration;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;
import org.pangrova.types.VectorType;

import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.generation.publication.enums.GenerationSourceCoverage;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.graph.GenerationStageGraph;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildDescriptor;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.persistence.generation.postgresql.publication.JdbcGeneratedValuePublicationStore;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;

import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedValuePublicationIntegrationTest {

    private org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures executions;

    @org.junit.jupiter.api.AfterEach
    void closeExecutionProcesses() {
        if (executions != null) executions.close();
    }

    private Instant start;
    private static final String SOURCE_ID = "lake.sales.documents";
    private static final String SNAPSHOT = "branch/main@snapshot-41";
    private static final String ARTIFACT_ID = "generated-values-test";
    private static final String GENERATION = "generation-a";
    private static final String JOB_ID = "generated-values-job-a";
    private static final String CHECKSUM = "42".repeat(32);
    private static final String TENANT = "tenant-a";

    @Test
    void atomicallyPublishesSidecarAndBindsOnlyTheTaskSourceObject() throws Exception {
        var dataSource = SharedPostgresContainer.migratedDataSource(
                "generated_value_publication");
        start = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        PostgresGenerationJobStore buildStore = ModelAuthorityFixtures.artifacts().builds(dataSource);
        executions = new org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures(dataSource);
        org.pangrova.metadata.testinfra.GenerationAuthorityFixtures.provision(
                dataSource, TENANT, "alice", dispatch().authorizationScope());
        JdbcGeneratedValuePublicationStore publicationStore =
                ModelAuthorityFixtures.artifacts().generatedPublications(dataSource);
        publicationStore.register(new GeneratedValueBuildDescriptor(
                TENANT, ARTIFACT_ID, SOURCE_ID,
                "lake", "sales", "documents", "embedding",
                "12".repeat(32), GENERATION, SNAPSHOT, start));

        DataSplit split = firstSplit(SNAPSHOT);
        publishBuild(buildStore, publicationStore, split);
        assertPublication(buildStore, publicationStore);
        assertTaskBinding(buildStore, publicationStore, split);
        assertWindowMaterialization(dataSource, buildStore, publicationStore, split);
        assertReadLocksShareAndStillWaitForWriters(dataSource, buildStore);
        assertClaimConnectionEvidence(dataSource, buildStore, publicationStore, split);
    }

    @Test
    void lostCommittedReplyReturnsTheExactGenerationAndReleasesItsOriginalOwner() throws Exception {
        verifyLostCommittedReply(SharedPostgresContainer.migratedDataSource("generated_committed_reply"));
    }

    void verifyLostCommittedReply(DataSource dataSource) throws Exception {
        start = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        var job = job();
        var buildStore = prepareNormalPublication(dataSource, job);
        var anchor = executions.takeOwnership(TENANT, job.jobId(), "publisher-a", 9);
        var originals = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(dataSource);
        assertThat(originals.current(anchor.executionId())).contains(anchor);
        var publicationStore = ModelAuthorityFixtures.artifacts().generatedPublications(
                loseCommitReply(dataSource, java.sql.Connection::commit));
        var receipts = new java.util.ArrayList<org.pangrova.generation.api.publication.GenerationManifest>();
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        try (var publisher = new DurableGenerationPublisher(buildStore, (claim, owner, epoch, now) -> {
            calls.incrementAndGet();
            var receipt = publicationStore.publishClaimed(claim, owner, epoch, now);
            receipts.add(receipt);
            return receipt;
        }, executions.ownership("publisher-a"), ignored -> { },
                new DurableGenerationPublisher.PollSettings(Duration.ofSeconds(30), Duration.ofSeconds(15),
                        Duration.ofSeconds(1), 8, java.time.Clock.fixed(start.plusSeconds(2), java.time.ZoneOffset.UTC)),
                Executors.newSingleThreadScheduledExecutor())) {
            publisher.publishAvailable();
            publisher.publishAvailable();
        }
        assertThat(calls).hasValue(1);
        assertThat(originals.current(anchor.executionId())).isEmpty();
        assertThat(buildStore.listReadyForPublication(8, start.plusSeconds(60))).isEmpty();
        assertThat(receipts).singleElement().isEqualTo(buildStore.findPublishedGeneration(
                TENANT, job.artifactId(), job.stagingGeneration(), job.sourceSnapshot()).orElseThrow());
        assertThat(publicationCount(dataSource, job)).isOne();
    }

    @Test
    void failureWithoutACommittedReceiptPreservesTheOriginalPublicationError() throws Exception {
        var dataSource = SharedPostgresContainer.migratedDataSource("generated_uncommitted_reply");
        start = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        var job = job();
        var buildStore = prepareNormalPublication(dataSource, job);
        var anchor = executions.takeOwnership(TENANT, job.jobId(), "publisher-a", 9);
        Instant now = start.plusSeconds(2);
        var claim = buildStore.claimReadyForPublication(
                TENANT, job.jobId(), anchor, anchor.fencingToken(), Duration.ofMinutes(1), now).orElseThrow();
        var publicationStore = ModelAuthorityFixtures.artifacts().generatedPublications(
                loseCommitReply(dataSource, connection -> { }));
        assertThatThrownBy(() -> publicationStore.publishClaimed(claim, anchor.ownerId(), anchor.fencingToken(), now))
                .hasMessageContaining("Atomic generated-value publication failed")
                .hasRootCauseMessage("Lost original generated publication commit reply");
        assertThat(buildStore.findJob(TENANT, job.jobId()).orElseThrow().state())
                .isEqualTo(GenerationJobState.READY_TO_PUBLISH);
        assertThat(buildStore.findPublishedGeneration(
                TENANT, job.artifactId(), job.stagingGeneration(), job.sourceSnapshot())).isEmpty();
        assertThat(publicationCount(dataSource, job)).isZero();
    }

    @Test
    void matchingManifestUnderASuccessorFenceDoesNotConfirmTheFailedOriginal() throws Exception {
        var dataSource = SharedPostgresContainer.migratedDataSource("generated_successor_reply");
        start = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        var job = job();
        var buildStore = prepareNormalPublication(dataSource, job);
        var original = executions.takeOwnership(TENANT, job.jobId(), "publisher-a", 9);
        var now = start.plusSeconds(2);
        var claim = buildStore.claimReadyForPublication(
                TENANT, job.jobId(), original, original.fencingToken(), Duration.ofMinutes(1), now).orElseThrow();
        var stores = ModelAuthorityFixtures.artifacts();
        var successorReceipts = new java.util.ArrayList<org.pangrova.generation.api.publication.GenerationManifest>();
        var uncertain = stores.generatedPublications(loseCommitReply(dataSource, connection -> {
            connection.rollback();
            var successor = executions.takeOwnership(TENANT, job.jobId(), "publisher-b", 10);
            var recovered = buildStore.claimReadyForPublication(
                    TENANT, job.jobId(), successor, successor.fencingToken(), Duration.ofMinutes(1), now).orElseThrow();
            assertThat(recovered.publicationFencingToken()).isGreaterThan(claim.publicationFencingToken());
            successorReceipts.add(stores.generatedPublications(dataSource)
                    .publishClaimed(recovered, successor.ownerId(), successor.fencingToken(), now));
        }));
        assertThatThrownBy(() -> uncertain.publishClaimed(claim, original.ownerId(), original.fencingToken(), now))
                .hasMessageContaining("Atomic generated-value publication failed")
                .hasRootCauseMessage("Lost original generated publication commit reply");
        assertThat(successorReceipts).singleElement().isEqualTo(buildStore.findPublishedGeneration(
                TENANT, job.artifactId(), job.stagingGeneration(), job.sourceSnapshot()).orElseThrow());
        assertThat(publicationCount(dataSource, job)).isOne();
    }

    private PostgresGenerationJobStore prepareNormalPublication(DataSource dataSource, GenerationJob job) {
        var buildStore = ModelAuthorityFixtures.artifacts().builds(dataSource);
        var publicationStore = ModelAuthorityFixtures.artifacts().generatedPublications(dataSource);
        executions = new org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures(dataSource);
        org.pangrova.metadata.testinfra.GenerationAuthorityFixtures.provision(dataSource, TENANT, "alice", rawScope());
        registerTarget(publicationStore, job, start);
        prepareBuild(buildStore, job, firstSplit(job.sourceSnapshot()));
        return buildStore;
    }

    private static long publicationCount(DataSource dataSource, GenerationJob job) throws java.sql.SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT COUNT(*) FROM generated_value_generation_manifests WHERE tenant_id=? AND artifact_id=? AND generation=?
                """)) {
            statement.setString(1, job.tenantId());
            statement.setString(2, job.artifactId());
            statement.setString(3, job.stagingGeneration());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getLong(1);
            }
        }
    }

    private interface CommitInterruption {
        void beforeReply(java.sql.Connection connection) throws java.sql.SQLException;
    }

    private static DataSource loseCommitReply(DataSource original, CommitInterruption interruption) {
        var lost = new java.util.concurrent.atomic.AtomicBoolean();
        return (DataSource) java.lang.reflect.Proxy.newProxyInstance(
                DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class}, (proxy, method, args) -> {
                    var opened = invoke(original, method, args);
                    if (!(opened instanceof java.sql.Connection connection)) return opened;
                    return java.lang.reflect.Proxy.newProxyInstance(java.sql.Connection.class.getClassLoader(),
                            new Class<?>[]{java.sql.Connection.class}, (ignored, operation, parameters) -> {
                                if (operation.getName().equals("commit") && lost.compareAndSet(false, true)) {
                                    interruption.beforeReply(connection);
                                    throw new java.sql.SQLTransientConnectionException(
                                            "Lost original generated publication commit reply", "08006");
                                }
                                return invoke(connection, operation, parameters);
                            });
                });
    }

    private static Object invoke(Object original, java.lang.reflect.Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(original, arguments);
        } catch (java.lang.reflect.InvocationTargetException wrapped) {
            throw wrapped.getCause();
        }
    }

    @Test
    void sameSnapshotReadsItsExactDeclarationBeforeConsideringActiveAndPublicationEpoch() throws Exception {
        var dataSource = SharedPostgresContainer.migratedDataSource("generated_value_late_publication");
        start = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        var buildStore = ModelAuthorityFixtures.artifacts().builds(dataSource);
        var publicationStore = ModelAuthorityFixtures.artifacts().generatedPublications(dataSource);
        executions = new org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures(dataSource);
        GeneratedAuthorityTestFixtures.provisionModel(dataSource);
        var priorScope = declarationScope(dataSource, "title");
        var currentScope = declarationScope(dataSource, "body");
        org.pangrova.metadata.testinfra.GenerationAuthorityFixtures.provision(dataSource, TENANT, "alice", priorScope);

        var historical = job("historical-job", "historical-generation", SNAPSHOT);
        var superseded = job("slow-job", "superseded-generation", SNAPSHOT);
        var current = job("current-job", "current-generation", SNAPSHOT);
        registerTarget(publicationStore, historical, start);
        prepareBuild(buildStore, historical, firstSplit(SNAPSHOT), priorScope);
        publishPrepared(buildStore, publicationStore, historical, start.plusSeconds(2));
        registerTarget(publicationStore, superseded, start.plusSeconds(3));
        prepareBuild(buildStore, superseded, firstSplit(SNAPSHOT), currentScope);
        registerTarget(publicationStore, current, start.plusSeconds(4));
        prepareBuild(buildStore, current, firstSplit(SNAPSHOT), currentScope);
        publishPrepared(buildStore, publicationStore, current, start.plusSeconds(5));
        publishPrepared(buildStore, publicationStore, superseded, start.plusSeconds(7));

        assertSelectedRead(publicationStore, buildStore, historical, priorScope);
        assertSelectedRead(publicationStore, buildStore, current, currentScope);
        assertThat(buildStore.findPublishedGeneration(TENANT, ARTIFACT_ID, superseded.stagingGeneration(), SNAPSHOT))
                .hasValueSatisfying(old -> assertThat(old.jobId()).isEqualTo(superseded.jobId()));
        assertThat(buildStore.loadPublishedOutputs(TENANT, superseded.jobId(), Set.of("object-a")))
                .extracting(GenerationOutput::objectRole).containsExactly("GENERATED_VALUES", "ROW_LOCATORS");

        var unpublished = lookupDeclaration(declarationScope(dataSource, "summary"));
        assertThatThrownBy(() -> publicationStore.findGenerationForDeclaration(
                TENANT, SOURCE_ID, "embedding", SNAPSHOT, unpublished))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("differs from the exact published declaration");
        assertThat(publicationStore.findGenerationForDeclaration(
                TENANT, SOURCE_ID, "embedding", "other-snapshot", unpublished)).isEmpty();
    }

    private static void assertSelectedRead(JdbcGeneratedValuePublicationStore publicationStore,
            PostgresGenerationJobStore buildStore, GenerationJob expected, DeferredAuthorizationScope scope) {
        var reference = publicationStore.findGenerationForDeclaration(TENANT, SOURCE_ID, "embedding",
                expected.sourceSnapshot(), lookupDeclaration(scope)).orElseThrow();
        assertThat(reference.generation()).isEqualTo(expected.stagingGeneration());
        var split = firstSplit(expected.sourceSnapshot());
        var resolver = new PublishedGenerationBindingResolver(buildStore);
        var intent = new PublishedGenerationBindingResolver.GenerationResolutionIntent(
                TENANT, reference.artifactId(), GenerationOutputTypeIds.GENERATED_COLUMN_VALUES,
                reference.generation(), SOURCE_ID, expected.sourceSnapshot(),
                GenerationSourceCoverage.QUERY_SOURCE_SUBSET, Optional.empty());
        var resolved = resolver.resolveTemplate(intent, List.of(split)).orElseThrow();
        assertThat(resolved.definitionSnapshot()).isEqualTo(scope.definitionSnapshot());
        var read = new GeneratedValueGenerationBindingResolver.ResolvedRead(
                resolved.binding(), org.pangrova.protocol.v2.OperatorResourceRequirement.getDefaultInstance(),
                resolved.definitionSnapshot());
        var binding = resolver.materializeForTasks(TENANT, List.of(read.bind("retained-read")), List.of(List.of(split)))
                .get(0).get(0).getArtifacts(0);
        PublishedGenerationBindingChecksum.verify(binding);
        assertThat(binding.getGeneration()).isEqualTo(expected.stagingGeneration());
        assertThat(binding.getSplitObjectsList()).extracting(object -> object.getObjectRole())
                .containsExactly("GENERATED_VALUES", "ROW_LOCATORS");
    }

    private static Declaration lookupDeclaration(DeferredAuthorizationScope scope) {
        var original = scope.definitionSnapshot().orElseThrow().declaration();
        var table = original.table();
        return new Declaration(table.catalog(), table.schema(), table.table(),
                original.schemaSha256(), original.generatedColumnsSha256());
    }

    private static DeferredAuthorizationScope declarationScope(DataSource dataSource, String input) throws Exception {
        var table = new QualifiedTableName("lake", "sales", "documents");
        var definitions = GeneratedColumnSet.newBuilder().setSchemaVersion(GeneratedColumnMetadataCodec.SCHEMA_VERSION)
                .addDefinitions(GeneratedColumnDefinition.newBuilder().setTargetColumn("embedding")
                        .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef()).setLogicalModelName("catalog.embed")
                        .addSourceColumns(input).setExecutionMode(ExecutionMode.EXECUTION_MODE_ASYNC)
                        .setOutputType(VectorLogicalType.create(768)))
                .build();
        var metadata = new ConnectorTableMetadata(new SchemaTableName(table.schema(), table.table()),
                List.of("title", "body", "summary", "embedding"),
                List.of(new ConnectorTableMetadata.Column("title", PangrovaType.VARCHAR),
                        new ConnectorTableMetadata.Column("body", PangrovaType.VARCHAR),
                        new ConnectorTableMetadata.Column("summary", PangrovaType.VARCHAR),
                        new ConnectorTableMetadata.Column("embedding", PangrovaType.VECTOR,
                                java.util.OptionalInt.of(4), new VectorType(768, VectorElementType.FLOAT))),
                GeneratedColumnMetadataCodec.encode(definitions));
        var declaration = WriteDeclarationSnapshot.capture(table, metadata, definitions.toByteArray(), true);
        var read = new DeferredAuthorizationScope.TablePermission(table, Set.of("title", "body", "summary"),
                Privilege.SELECT, AuthorizedReadMode.RAW_READ, DeferredAuthorizationScope.PolicySnapshot.empty());
        var write = new DeferredAuthorizationScope.TablePermission(table, Set.of(),
                Privilege.INSERT, AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            var models = ModelAuthorityFixtures.models().observe(connection, "alice", Set.of("catalog.embed"));
            connection.commit();
            return new DeferredAuthorizationScope(List.of(read, write),
                    Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, models)));
        }
    }

    private static void registerTarget(JdbcGeneratedValuePublicationStore store, GenerationJob job, Instant now) {
        store.register(new GeneratedValueBuildDescriptor(TENANT, ARTIFACT_ID, SOURCE_ID,
                "lake", "sales", "documents", "embedding", "12".repeat(32),
                job.stagingGeneration(), job.sourceSnapshot(), now));
    }

    private static DataSplit firstSplit(String snapshot) {
        String location = "s3://warehouse/object-a.parquet";
        return DataSplit.newBuilder().setSplitId(org.pangrova.protocol.source.DataSplitProtoCodec.stableSplitId(
                        "iceberg", SOURCE_ID, snapshot, "object-a", location, 0, 0))
                .setConnectorId("iceberg").setSourceId(SOURCE_ID).setSourceSnapshot(snapshot)
                .setDataObjectId("object-a").setOpaqueLocation(location).build();
    }

    private static void assertReadLocksShareAndStillWaitForWriters(DataSource dataSource,
            PostgresGenerationJobStore store) throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        try (var holder = dataSource.getConnection()) {
            holder.setAutoCommit(false);
            lockPublishedJob(holder, false);
            try {
                var reader = executor.submit(() -> store.loadPublishedOutputs(TENANT, JOB_ID, Set.of("object-a")));
                assertThat(reader.get(5, TimeUnit.SECONDS)).hasSize(2);
            } finally {
                holder.rollback();
            }

            int writer = lockPublishedJob(holder, true);
            var reader = executor.submit(() -> store.loadPublishedSourceSplits(TENANT, JOB_ID, Set.of("object-a")));
            try {
                assertWaitsForWriter(dataSource, writer, reader);
            } finally {
                holder.rollback();
            }
            assertThat(reader.get(5, TimeUnit.SECONDS)).containsOnlyKeys("object-a");
        } finally {
            executor.shutdownNow();
        }
    }

    private static int lockPublishedJob(java.sql.Connection connection, boolean writer) throws Exception {
        String sql = "SELECT pg_backend_pid() FROM artifact_build_jobs WHERE tenant_id=? AND job_id=?"
                + (writer ? " FOR UPDATE" : " FOR SHARE");
        try (var statement = connection.prepareStatement(sql)) {
            statement.setString(1, TENANT);
            statement.setString(2, JOB_ID);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getInt(1);
            }
        }
    }

    private static void assertWaitsForWriter(DataSource dataSource, int writer,
            java.util.concurrent.Future<?> reader) throws Exception {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).pollInterval(Duration.ofMillis(10))
                .until(() -> reader.isDone() || readerWaitsFor(dataSource, writer));
        assertThat(readerWaitsFor(dataSource, writer)).isTrue();
        assertThat(reader.isDone()).isFalse();
    }

    private static boolean readerWaitsFor(DataSource dataSource, int writer) throws Exception {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE ? = ANY(pg_blocking_pids(pid))
                  AND wait_event_type = 'Lock' AND query LIKE 'SELECT%FROM artifact_build_jobs%')
                """)) {
            statement.setInt(1, writer);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getBoolean(1);
            }
        }
    }

    private static void assertWindowMaterialization(javax.sql.DataSource dataSource, PostgresGenerationJobStore store,
            JdbcGeneratedValuePublicationStore publicationStore, DataSplit split) throws Exception {
        var second = secondSplit(split);
        var resolution = new GeneratedValueGenerationBindingResolver(publicationStore, store)
                .resolveTemplate(TENANT, SOURCE_ID, "embedding", SNAPSHOT, List.of(split, second)).orElseThrow();
        var bindings = List.of(resolution.bind("scan-a"), resolution.bind("scan-b"));
        var resolver = new PublishedGenerationBindingResolver(store);
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public");
        }
        for (int trial = 0; trial < 3; trial++) {
            long before = materializationReads(dataSource);
            var partitions = List.of(List.of(split), List.of(second));
            var window = resolver.materializeForTasks(TENANT, bindings, partitions);
            assertThat(window).hasSize(2);
            for (int partition = 0; partition < window.size(); partition++) {
                var actual = partitions.get(partition).get(0);
                var results = window.get(partition);
                assertThat(results).extracting(OperatorBinding::getPlanNodeId).containsExactly("scan-a", "scan-b");
                for (var binding : results) {
                    var artifact = binding.getArtifacts(0);
                    PublishedGenerationBindingChecksum.verify(artifact);
                    assertThat(artifact.getSplitObjectsList()).hasSize(2)
                            .extracting(object -> object.getSourceObjectId()).containsOnly(actual.getDataObjectId());
                }
            }
            long delta = materializationReads(dataSource) - before;
            assertThat(delta).as("publication SELECTs per bounded window").isEqualTo(5);
        }
    }

    private static DataSplit secondSplit(DataSplit split) {
        return split.toBuilder()
                .setSplitId(org.pangrova.protocol.source.DataSplitProtoCodec.stableSplitId(
                        "iceberg", SOURCE_ID, split.getSourceSnapshot(), "object-b", "s3://warehouse/object-b.parquet",
                        0, 0))
                .setDataObjectId("object-b").setOpaqueLocation("s3://warehouse/object-b.parquet").build();
    }

    private static long materializationReads(javax.sql.DataSource dataSource) throws Exception {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT COALESCE(SUM(calls), 0)
                FROM public.pg_stat_statements
                WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND query LIKE 'SELECT%'
                  AND (query LIKE '%FROM artifact_build_jobs%'
                    OR query LIKE '%FROM artifact_build_dependencies%'
                    OR query LIKE '%FROM artifact_build_outputs%')
                  AND query NOT LIKE '%pg_stat_statements%'
                """); var rows = statement.executeQuery()) {
            assertThat(rows.next()).isTrue();
            return rows.getLong(1);
        }
    }

    private void assertClaimConnectionEvidence(javax.sql.DataSource dataSource, PostgresGenerationJobStore store,
            JdbcGeneratedValuePublicationStore publicationStore, DataSplit split) throws Exception {
        var partitions = List.of(split, secondSplit(split));
        var read = new GeneratedValueGenerationBindingResolver(publicationStore, store).resolveTemplate(
                TENANT, SOURCE_ID, "embedding", SNAPSHOT, partitions).orElseThrow().bind("scan-claim");
        var original = dispatch();
        var sink = OperatorBindingSet.parseFrom(original.stageGraph().requireStage(0).bindingSetBytes())
                .getBindings(0);
        var output = sink.getOutputArtifact().toBuilder().setArtifactId("consumer-artifact")
                .setGeneration("consumer-generation").setStagingUri("s3://warehouse/consumer-generation").build();
        byte[] plan = original.stageGraph().requireStage(0).planBytes();
        var template = GenerationStageTemplateCodec.freeze(new BoundExecutionPlan(plan,
                List.of(read, sink.toBuilder().setOutputArtifact(output).build())), List.of());
        var stage = GenerationStageGraph.StagePlan.of(0, partitions.size(), GenerationPageKind.SOURCE_MAP,
                plan, template, List.of(SOURCE_ID), List.of("embedding"), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.ARTIFACT_GENERATION,
                List.of(stage), List.of(), List.of());
        String consumerJob = "same-connection-consumer";
        var spec = GenerationDispatchSpecFactory.create(consumerJob, graph, TENANT, "alice", original.authorizationScope(),
                new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
        var inputSplits = partitions.stream()
                .map(value -> GenerationSplit.of(value.getDataObjectId(), value.toByteArray())).toList();
        store.createJob(consumerJob(consumerJob), spec, java.util.stream.IntStream.range(0, partitions.size())
                .mapToObj(i -> new GenerationPage(consumerJob, "consumer-page-" + i,
                        0, i, i, GenerationPageKind.SOURCE_MAP, List.of(inputSplits.get(i)), List.of(), 3)).toList());
        var owner = executions.takeOwnership(TENANT, consumerJob, "consumer-owner", 10);
        try (var pool = new com.zaxxer.hikari.HikariDataSource()) {
            pool.setDataSource(dataSource);
            pool.setMaximumPoolSize(1);
            pool.setMinimumIdle(0);
            pool.setConnectionTimeout(500);
            var key = new org.pangrova.generation.api.identity.GenerationJobKey(TENANT, consumerJob);
            var claims = java.util.stream.IntStream.range(0, partitions.size())
                    .mapToObj(i -> new GenerationStageExecutionStore.PartitionClaim(key, owner,
                            0, i, i, 10, Duration.ofSeconds(30), start)).toList();
            var stages = ModelAuthorityFixtures.artifacts().stages(pool);
            replaceConsumerSplit(dataSource, consumerJob, GenerationSplit.of("object-b", new byte[]{1}));
            assertThatThrownBy(() -> stages.preparePartitions(claims, prepared -> {
                throw new AssertionError("Corrupt publication inputs must block the whole cohort");
            })).isInstanceOf(IllegalStateException.class).hasMessageContaining("source allocation differs");
            replaceConsumerSplit(dataSource, consumerJob, inputSplits.get(1));

            long guardBefore = publicationSelects(dataSource, "SELECT state FROM artifact_build_jobs%FOR SHARE");
            String manifestSql = "SELECT * FROM artifact_build_jobs%staging_generation=%FOR SHARE";
            String sourceOutputSql = "SELECT object_id%FROM artifact_build_outputs%source_object_id IN (%";
            String generationOutputSql = "SELECT object_id%FROM artifact_build_outputs%ORDER BY object_ordinal,object_id";
            String checksumSql = "SELECT source_object_id,split_sha256 FROM artifact_build_page_sources%";
            long manifestBefore = publicationSelects(dataSource, manifestSql);
            long sourceOutputBefore = publicationSelects(dataSource, sourceOutputSql);
            long generationOutputBefore = publicationSelects(dataSource, generationOutputSql);
            long checksumBefore = publicationSelects(dataSource, checksumSql);
            var executor = Executors.newSingleThreadExecutor();
            try (var holder = dataSource.getConnection()) {
                holder.setAutoCommit(false);
                int writer = lockPublishedJob(holder, true);
                var readClaim = executor.submit(() -> stages.preparePartitions(claims, prepared -> {
                    assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isEqualTo(1);
                    int partition = prepared.lease().partitionId();
                    var taskSplit = partitions.get(partition);
                    assertThat(prepared.lease().splits()).containsExactly(inputSplits.get(partition));
                    var result = PublishedGenerationBindingResolver.materializePrepared(
                            List.of(read), List.of(taskSplit), prepared.publications());
                    var artifact = result.get(0).getArtifacts(0);
                    PublishedGenerationBindingChecksum.verify(artifact);
                    assertThat(artifact.getSplitObjectsList()).hasSize(2)
                            .extracting(object -> object.getSourceObjectId()).containsOnly(taskSplit.getDataObjectId());
                    assertThat(prepared.publications()).hasSize(1);
                    assertThat(prepared.dependencyOutputs()).isEmpty();
                    return prepared.lease();
                }));
                try {
                    assertWaitsForWriter(dataSource, writer, readClaim);
                } finally {
                    holder.rollback();
                }
                assertThat(readClaim.get(5, TimeUnit.SECONDS)).hasSize(partitions.size())
                        .allSatisfy(lease -> assertThat(lease.attemptId()).isZero());
            } finally {
                executor.shutdownNow();
            }
            assertThat(publicationSelects(dataSource, "SELECT state FROM artifact_build_jobs%FOR SHARE") - guardBefore)
                    .as("separate publication guard queries in the claim transaction").isZero();
            assertThat(publicationSelects(dataSource, manifestSql) - manifestBefore)
                    .as("locked published manifest queries in the claim transaction").isOne();
            assertThat(publicationSelects(dataSource, sourceOutputSql) - sourceOutputBefore).isOne();
            assertThat(publicationSelects(dataSource, generationOutputSql) - generationOutputBefore).isOne();
            assertThat(publicationSelects(dataSource, checksumSql) - checksumBefore).isOne();
            assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isZero();
        }
    }

    private static void replaceConsumerSplit(DataSource source, String jobId, GenerationSplit split) throws Exception {
        try (var connection = source.getConnection(); var update = connection.prepareStatement("""
                UPDATE artifact_build_page_sources SET split_bytes=?, split_sha256=?
                WHERE tenant_id=? AND job_id=? AND page_id='consumer-page-1' AND source_object_id='object-b'
                """)) {
            update.setBytes(1, split.canonicalSplitBytes());
            update.setString(2, split.splitSha256());
            update.setString(3, TENANT);
            update.setString(4, jobId);
            assertThat(update.executeUpdate()).isOne();
        }
    }

    private static long publicationSelects(DataSource dataSource, String pattern) throws Exception {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT COALESCE(SUM(calls), 0)
                FROM public.pg_stat_statements
                WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND query LIKE ?
                """)) {
            statement.setString(1, pattern);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getLong(1);
            }
        }
    }

    private GenerationJob consumerJob(String id) {
        var original = job();
        return new GenerationJob(TENANT, id, "consumer-artifact", original.artifactType(), "consumer-generation",
                SOURCE_ID, SNAPSHOT, original.executionKind(), original.dependencySet(), original.emptyPartitionPolicy(),
                "s3://warehouse/consumer-generation", original.formatId(), original.formatMajor(), original.formatMinor(),
                original.schemaSha256(), original.writerBuildId(), "", id, 2, 0, GenerationJobState.QUEUED,
                0, start, start, start);
    }

    private void publishBuild(PostgresGenerationJobStore buildStore,
                              JdbcGeneratedValuePublicationStore publicationStore, DataSplit split)
            throws Exception {
        GenerationJob job = job();
        prepareBuild(buildStore, job, split);
        assertThatThrownBy(() -> buildStore.claimReadyForPublication(
                "tenant-b", JOB_ID, executions.takeOwnership("tenant-b", JOB_ID, "publisher-b", 9), 9,
                Duration.ofMinutes(1), start.plusSeconds(2)))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class)
                .hasMessageContaining("no scoped dispatch specification");
        publishPrepared(buildStore, publicationStore, job, start.plusSeconds(2));
    }

    private void prepareBuild(PostgresGenerationJobStore buildStore, GenerationJob job, DataSplit split) {
        prepareBuild(buildStore, job, split, rawScope());
    }

    private void prepareBuild(PostgresGenerationJobStore buildStore, GenerationJob job, DataSplit split,
            DeferredAuthorizationScope scope) {
        GenerationSplit buildSplit = GenerationSplit.of(split.getDataObjectId(), split.toByteArray());
        DataSplit second = secondSplit(split);
        String jobId = job.jobId();
        buildStore.createJob(job, dispatch(jobId, job.stagingGeneration(), job.sourceSnapshot(), scope), List.of(
                new GenerationPage(jobId, "page-a", 0, 0, 0, GenerationPageKind.SOURCE_MAP,
                        List.of(buildSplit), List.of(), 5),
                new GenerationPage(jobId, "page-b", 0, 1, 1, GenerationPageKind.SOURCE_MAP,
                        List.of(GenerationSplit.of(second.getDataObjectId(), second.toByteArray())), List.of(), 5)));
        for (String suffix : List.of("a", "b")) completeSourcePage(buildStore, jobId, suffix);
    }

    private void publishPrepared(PostgresGenerationJobStore buildStore,
            JdbcGeneratedValuePublicationStore publicationStore, GenerationJob job, Instant now) {
        String jobId = job.jobId();
        GenerationJob claim = buildStore.claimReadyForPublication(
                TENANT, jobId, executions.takeOwnership(TENANT, jobId, "publisher-a", 9), 9,
                Duration.ofMinutes(1), now).orElseThrow();
        publicationStore.publishClaimed(claim, "publisher-a", 9, now.plusSeconds(1));
    }

    private void completeSourcePage(PostgresGenerationJobStore buildStore, String jobId, String suffix) {
        var page = buildStore.claimNextPage(
                TENANT, jobId, executions.takeOwnership(TENANT, jobId, "coordinator-a", 7), 7,
                Duration.ofMinutes(1), start)
                .orElseThrow();
        assertThat(page.pageId()).isEqualTo("page-" + suffix);
        assertThat(buildStore.completePage(GenerationArtifactReportFixture.completion(
                buildStore.findJob(TENANT, page.jobId()).orElseThrow(), page,
                outputs(suffix), start.plusSeconds(1)))).isTrue();
    }

    private void assertPublication(PostgresGenerationJobStore buildStore,
                                           JdbcGeneratedValuePublicationStore publicationStore) {
        assertThat(buildStore.findJob(TENANT, JOB_ID).orElseThrow().state())
                .isEqualTo(GenerationJobState.PUBLISHED);
        assertThat(publicationStore.findGeneration(
                TENANT, SOURCE_ID, "embedding", SNAPSHOT))
                .hasValueSatisfying(reference -> {
                    assertThat(reference.artifactId()).isEqualTo(ARTIFACT_ID);
                    assertThat(reference.generation()).isEqualTo(GENERATION);
                });
        publicationStore.register(new GeneratedValueBuildDescriptor(
                "tenant-b", ARTIFACT_ID, SOURCE_ID,
                "lake", "sales", "documents", "embedding",
                "12".repeat(32), GENERATION, SNAPSHOT, start));
        assertThat(publicationStore.findGeneration(
                "tenant-b", SOURCE_ID, "embedding", SNAPSHOT)).isEmpty();
    }

    private static void assertTaskBinding(PostgresGenerationJobStore buildStore,
                                          JdbcGeneratedValuePublicationStore publicationStore, DataSplit split) {
        GeneratedValueGenerationBindingResolver resolver =
                new GeneratedValueGenerationBindingResolver(publicationStore, buildStore);
        var resolved = resolver.resolveTemplate(
                TENANT, SOURCE_ID, "embedding",
                SNAPSHOT, List.of(split))
                .orElseThrow();
        assertThat(resolved.definitionSnapshot()).isEqualTo(dispatch().authorizationScope().definitionSnapshot());
        OperatorBinding template = resolved.bind("scan-a");
        assertThat(resolved.bind("scan-b")).isEqualTo(template.toBuilder().setPlanNodeId("scan-b").build());
        assertThat(template.getCapability().getCapabilityId())
                .isEqualTo(BuiltInCapabilityIdentifiers.GENERATED_VALUES_OVERLAY_ID);
        assertThat(template.getArtifacts(0).getSplitObjectsCount()).isZero();
        var manifest = buildStore.findPublishedGeneration(TENANT, ARTIFACT_ID, GENERATION, SNAPSHOT).orElseThrow();
        assertThat(manifest.objectCount()).isEqualTo(4);
        assertThat(template.getResources().getFillKeys()).isEqualTo(manifest.rowCount());
        assertThat(template.getResources().getObjectStoreReadBytes()).isEqualTo(manifest.totalBytes());
        assertThat(template.getExecutionPolicy().getCoveragePolicy()).isEqualTo(
                org.pangrova.protocol.v2.CoveragePolicy.COVERAGE_POLICY_REQUIRE_COMPLETE);
        assertThat(template.getExecutionPolicy().getFallbackPolicy()).isEqualTo(
                org.pangrova.protocol.v2.FallbackPolicy.FALLBACK_POLICY_FORBID);

        OperatorBinding taskBinding = new PublishedGenerationBindingResolver(buildStore).materializeForTasks(
                TENANT, List.of(template),
                List.of(List.of(split))).get(0).get(0);
        assertThat(taskBinding.getArtifacts(0).getSplitObjectsList())
                .extracting(object -> object.getObjectRole())
                .containsExactly("GENERATED_VALUES", "ROW_LOCATORS");
        PublishedGenerationBindingChecksum.verify(taskBinding.getArtifacts(0));
        assertThat(taskBinding.getArtifacts(0).getSplitObjectsList())
                .extracting(object -> object.getSourceObjectId()).containsOnly("object-a");
        assertThat(new PublishedGenerationBindingResolver(buildStore).resolveTemplate(
                new PublishedGenerationBindingResolver.GenerationResolutionIntent(TENANT, ARTIFACT_ID,
                        GenerationOutputTypeIds.GENERATED_COLUMN_VALUES, GENERATION, SOURCE_ID, SNAPSHOT,
                        GenerationSourceCoverage.COMPLETE_GENERATION, Optional.empty()),
                List.of(split))).isEmpty();
        DataSplit changedSource = split.toBuilder()
                .setOpaqueLocation("s3://warehouse/replaced-object.parquet")
                .setSplitId(org.pangrova.protocol.source.DataSplitProtoCodec.stableSplitId(
                        "iceberg", SOURCE_ID, SNAPSHOT, "object-a",
                        "s3://warehouse/replaced-object.parquet", 0, 0))
                .build();
        assertThatThrownBy(() -> resolver.resolveTemplate(
                TENANT, SOURCE_ID, "embedding", SNAPSHOT, List.of(changedSource)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exactly cover");
    }

    private GenerationJob job() {
        return job(JOB_ID, GENERATION, SNAPSHOT);
    }

    private GenerationJob job(String jobId, String generation, String snapshot) {
        var format = BuiltInCapabilityCatalog.generatedValuesArtifactFormat();
        return new GenerationJob(
                TENANT, jobId, ARTIFACT_ID,
                GenerationOutputTypeIds.GENERATED_COLUMN_VALUES,
                generation, SOURCE_ID, snapshot,
                org.pangrova.generation.api.enums.GenerationExecutionKind.BUILD,
                org.pangrova.generation.api.dependency.GenerationDependencySet.sourceSnapshot(
                        SOURCE_ID, snapshot),
                org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy.FORBID,
                "s3://warehouse/system/generated-values-test", format.getFormatId(),
                format.getMajorVersion(), format.getMinorVersion(),
                HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()),
                format.getWriterBuildId(), "", jobId, 2, 0,
                GenerationJobState.QUEUED, 0, start, start, start);
    }

    private static GenerationDispatchSpec dispatch() {
        return dispatch(JOB_ID, GENERATION, SNAPSHOT, rawScope());
    }

    private static DeferredAuthorizationScope rawScope() {
        var table = new QualifiedTableName("lake", "sales", "documents");
        return DeferredAuthorizationScope.raw(table, Set.of("text"), table);
    }

    private static GenerationDispatchSpec dispatch(String jobId, String generation, String snapshot,
            DeferredAuthorizationScope scope) {
        ArtifactWriteBinding output = ArtifactWriteBinding.newBuilder()
                .setArtifactId(ARTIFACT_ID)
                .setArtifactType(GenerationOutputTypeIds.GENERATED_COLUMN_VALUES)
                .setGeneration(generation)
                .setSourceId(SOURCE_ID)
                .setSourceSnapshot(snapshot)
                .setStagingUri("s3://warehouse/system/generated-values-test")
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setExecutionKind(org.pangrova.protocol.v2.ArtifactExecutionKind
                        .ARTIFACT_EXECUTION_KIND_BUILD)
                .addDependencies(org.pangrova.protocol.v2.ArtifactDependency.newBuilder()
                        .setKind("SOURCE_SNAPSHOT").setId(SOURCE_ID).setVersion(snapshot))
                .setDependencySetChecksum(org.pangrova.protocol.v2.Checksum.newBuilder()
                        .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(
                                HexFormat.of().parseHex(
                                        org.pangrova.generation.api.dependency.GenerationDependencySet
                                                .sourceSnapshot(SOURCE_ID, snapshot).sha256()))))
                .setEmptyPartitionPolicy(org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                        .ARTIFACT_EMPTY_PARTITION_POLICY_FORBID)
                .build();
        OperatorBinding sink = OperatorBinding.newBuilder()
                .setPlanNodeId("generated-values-sink")
                .setCapability(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef())
                .setOutputArtifact(output)
                .build();
        return GenerationDispatchSpecFactory.create(
                jobId, new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                        GenerationGraphPurpose.ARTIFACT_GENERATION,
                        List.of(GenerationStageGraph.StagePlan.of(
                                0, 2, GenerationPageKind.SOURCE_MAP, new byte[] {1},
                                GenerationStageTemplate.of(OperatorBindingSet.newBuilder().addBindings(sink).build().toByteArray(), List.of(), List.of()), List.of(), List.of(), true)), List.of(), List.of()),
                TENANT, "alice",
                scope,
                new GenerationDispatchSpec.ResourceGrant(1024, 1, 1024, 10_000));
    }

    private static List<GenerationOutput> outputs(String suffix) {
        return List.of(
                new GenerationOutput(
                        "values-" + suffix, "s3://warehouse/values-" + suffix, "GENERATED_VALUES",
                        "object-" + suffix, 0, GenerationOutputScope.SOURCE_OBJECT,
                        1024, 10, CHECKSUM, ""),
                new GenerationOutput(
                        "locators-" + suffix, "s3://warehouse/locators-" + suffix, "ROW_LOCATORS",
                        "object-" + suffix, 1, GenerationOutputScope.SOURCE_OBJECT,
                        256, 10, CHECKSUM, ""));
    }
}
