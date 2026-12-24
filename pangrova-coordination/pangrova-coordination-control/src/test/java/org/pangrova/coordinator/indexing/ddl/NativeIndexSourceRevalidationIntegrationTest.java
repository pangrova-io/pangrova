package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.task.ConnectorMetadataCompilation;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.generation.submission.GenerationStageGraphFactory;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.GenerationExecutionFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.generation.api.job.SnapshotPinReservation;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.planner.generation.Bm25GenerationPlanBuilder;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Real selected historical Iceberg sources, exact durable pins and nonterminal PG queue deferral. */
class NativeIndexSourceRevalidationIntegrationTest {
    private static final String TENANT = "native-source-revalidation";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");

    @TempDir Path directory;

    @Test
    void unqualifiedPendingNativeJobDefersWithoutConsumingAttemptOrRetiringPin() throws Exception {
        exerciseSourceDeferral(false);
    }

    @Test
    void unqualifiedExpiredLeaseMovesQueueOrderWithoutMutatingLease() throws Exception {
        exerciseSourceDeferral(true);
    }

    @Test
    void qualifiedPaimonTagRetainsExactHistoricalSourceAcrossAppend() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("native_paimon_source_revalidation");
        var options = new Options();
        String warehouse = directory.resolve("paimon").toUri().toString();
        options.setString("warehouse", warehouse);
        var name = Identifier.create("db", "items");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(name, org.apache.paimon.schema.Schema.newBuilder().column("id", DataTypes.STRING())
                    .option("bucket", "-1").option("file.format", "parquet").option("compaction.min.file-num", "50")
                    .build(), false);
            appendPaimon(catalog.getTable(name), "first");
            appendPaimon(catalog.getTable(name), "second");
            var connector = new PaimonConnectorFactory().create("cat", Map.of("warehouse", warehouse,
                    "temp-dir", directory.resolve("spill").toString()), Optional::empty);
            try (var fixture = new Fixture(db, connector, "paimon", directory.resolve("indexes"))) {
                var jobs = GenerationAuthorityFixtures.artifacts().builds(db);
                var service = new DurableIndexBuildService(jobs, fixture.indexes, fixture.registry,
                        NativeIndexOutputFixture.ROOT,
                        session -> fixture.resolver.forSession(session).resolveSnapshotPinProvider(),
                        NativeIndexOutputFixture::admit);
                String jobId = createNativeRunnable(fixture, service);
                var job = jobs.findJob(TENANT, jobId).orElseThrow();
                var intent = jobs.findSnapshotPinForJob(TENANT, jobId).orElseThrow();
                assertThat(job.sourceSnapshot()).isEqualTo("2");
                assertThat(intent.state()).isEqualTo(SnapshotPinState.PINNED);
                service.validateSnapshotPin(job);
                assertSelectedInventoryMatchesCanonicalObjects(fixture, "2", 2);
                appendPaimon(catalog.getTable(name), "later");
                service.validateSnapshotPin(job);
                assertSelectedInventoryMatchesCanonicalObjects(fixture, "2", 2);
                assertSelectedInventoryMatchesCanonicalObjects(fixture, "3", 3);
                assertThat(jobs.findJob(TENANT, jobId)).contains(job);
                assertThat(jobs.findSnapshotPinForJob(TENANT, jobId)).contains(intent);
                var session = SessionContextConverter.toConnectorSession(actor(), "cat", "db");
                var provider = fixture.resolver.forSession(session).resolveSnapshotPinProvider();
                var pin = provider.getSnapshotPinsForIndex("cat", "db", "items", job.artifactId());
                assertThat(pin).singleElement().satisfies(reference -> {
                    assertThat(reference.snapshotToken()).isEqualTo("2");
                    assertThat(reference.owner().id()).isEqualTo(intent.pinOwner());
                });
                // Fixture-only actual disappearance of this exact SDK tag is
                // a genuine pin expiry, not the nonterminal missing-proof state.
                provider.unpinSnapshot("cat", "db", "items", "2", pin.get(0).owner());
                assertThatThrownBy(() -> service.validateSnapshotPin(job))
                        .isInstanceOf(org.pangrova.connector.api.exception.SnapshotExpiredException.class);
            }
        }
    }

    private static void appendPaimon(org.apache.paimon.table.Table table, String value) throws Exception {
        var write = table.newBatchWriteBuilder();
        try (var writer = write.newWrite(); var commit = write.newCommit()) {
            writer.write(GenericRow.of(BinaryString.fromString(value)));
            commit.commit(writer.prepareCommit());
        }
    }

    private void exerciseSourceDeferral(boolean expiredOnly) throws Exception {
        var db = SharedPostgresContainer.migratedDataSource(
                expiredOnly ? "native_unqualified_expired" : "native_unqualified_pending");
        var conf = new Configuration();
        try (var catalog = new HadoopCatalog(conf, directory.resolve("historical").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.StringType.get())));
            appendIceberg(table, "first");
            if (!expiredOnly) appendIceberg(table, "second");
            String snapshot = Long.toString(table.currentSnapshot().snapshotId());
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(conf), Set.of());
            try (var fixture = new Fixture(db, connector, "iceberg", directory.resolve("indexes"))) {
                var artifacts = GenerationAuthorityFixtures.artifacts();
                var jobs = artifacts.builds(db);
                var service = new DurableIndexBuildService(jobs, fixture.indexes, fixture.registry,
                        NativeIndexOutputFixture.ROOT,
                        session -> fixture.resolver.forSession(session).resolveSnapshotPinProvider(),
                        NativeIndexOutputFixture::admit);
                var legacyId = createSnapshotOnlyRunnable(fixture, snapshot);
                var executions = new GenerationExecutionFixtures(db);
                var anchor = executions.takeOwnership(TENANT, legacyId, "old-owner", 7);
                var lease = jobs.claimNextPage(TENANT, legacyId, anchor, 7,
                        expiredOnly ? Duration.ofMillis(100) : Duration.ofMinutes(2),
                        Instant.now()).orElseThrow();
                String qualifiedId = createNativeRunnable(fixture, service);
                var qualified = jobs.findJob(TENANT, qualifiedId).orElseThrow();
                service.validateSnapshotPin(qualified);
                assertSelectedInventoryMatchesCanonicalObjects(fixture, snapshot, expiredOnly ? 1 : 2);
                // Current table advances while the exact admitted historical
                // generation remains pinned and must still validate its own source.
                appendIceberg(table, "later");
                service.validateSnapshotPin(qualified);
                assertSelectedInventoryMatchesCanonicalObjects(fixture, snapshot, expiredOnly ? 1 : 2);
                assertSelectedInventoryMatchesCanonicalObjects(fixture,
                        Long.toString(table.currentSnapshot().snapshotId()), expiredOnly ? 2 : 3);
                assertThat(qualified.sourceSnapshot()).isEqualTo(snapshot);
                assertThat(qualified.dependencySet().nativeSourceIdentity("cat.db.items", snapshot)).isPresent();

                var old = jobs.findJob(TENANT, legacyId).orElseThrow();
                var oldPin = jobs.findSnapshotPinForJob(TENANT, legacyId).orElseThrow();
                assertThat(oldPin.state()).isEqualTo(SnapshotPinState.PINNED);
                assertThatThrownBy(() -> service.validateSnapshotPin(old))
                        .isInstanceOf(GenerationSourceUnqualifiedException.class)
                        .hasMessageContaining("selected-source owner is absent");
                var caller = SessionContextConverter.toConnectorSession(actor(), "cat", "db");
                var provider = fixture.resolver.forSession(caller).resolveSnapshotPinProvider();
                var oldReferences = provider.getSnapshotPinsForIndex("cat", "db", "items", old.artifactId());
                assertThat(oldReferences).singleElement().satisfies(reference ->
                        assertThat(reference.snapshotToken()).isEqualTo(snapshot));

                Instant observedAt = Instant.now().plusSeconds(expiredOnly ? 2 : 0).truncatedTo(ChronoUnit.MICROS);
                Instant nextRetry = observedAt.plusSeconds(30);
                assertThat(jobs.listRunnableJobs(1, Long.MAX_VALUE, observedAt))
                        .extracting(GenerationJobStore.RunnableJob::key)
                        .containsExactly(new GenerationJobKey(TENANT, legacyId));
                var before = pageObservations(db, legacyId);
                assertThat(before.stream().filter(page -> page.state().equals("LEASED")).toList())
                        .singleElement().satisfies(page -> assertThat(page.pageId()).isEqualTo(lease.pageId()));
                assertThat(jobs.deferUnqualifiedRunnableJob(old, nextRetry,
                        "selected source qualification requires rebuild", observedAt)).isTrue();
                var after = pageObservations(db, legacyId);
                assertDeferralOnlyChangesPendingAvailability(before, after, nextRetry);
                assertThat(jobs.findJob(TENANT, legacyId)).hasValueSatisfying(current -> {
                    assertThat(current.state()).isEqualTo(old.state());
                    assertThat(current.completedPages()).isEqualTo(old.completedPages());
                    assertThat(current.updatedAt()).isAfter(old.updatedAt());
                });
                assertThat(jobs.deferUnqualifiedRunnableJob(old, nextRetry.plusSeconds(10),
                        "stale observation", observedAt)).isFalse();
                assertThat(pageObservations(db, legacyId)).isEqualTo(after);
                assertThat(jobs.findSnapshotPinForJob(TENANT, legacyId)).contains(oldPin);
                assertThat(provider.getSnapshotPinsForIndex("cat", "db", "items", old.artifactId()))
                        .containsExactlyElementsOf(oldReferences);
                assertThat(jobs.listSnapshotPinCleanupCandidates(10, observedAt, observedAt))
                        .noneMatch(pin -> pin.pinOwner().equals(oldPin.pinOwner()));
                assertThat(jobs.findJob(TENANT, qualifiedId)).contains(qualified);
                assertThat(jobs.listRunnableJobs(1, Long.MAX_VALUE, observedAt))
                        .extracting(GenerationJobStore.RunnableJob::key)
                        .containsExactly(new GenerationJobKey(TENANT, qualifiedId));
                var validOwner = executions.takeOwnership(TENANT, qualifiedId, "new-owner", 8);
                assertThat(jobs.claimNextPage(TENANT, qualifiedId, validOwner, 8,
                        Duration.ofSeconds(30), observedAt)).isPresent();
            }
        }
    }

    private static void assertSelectedInventoryMatchesCanonicalObjects(
            Fixture fixture, String snapshot, int expectedObjects) {
        var session = SessionContextConverter.toConnectorSession(actor(), "cat", "db");
        var deployment = RetainedCatalogDeployment.open(fixture.registry, "cat", TENANT);
        try (var compilation = new ConnectorMetadataCompilation()) {
            compilation.execute(session, scoped -> {
                var metadata = deployment.queryCatalog(scoped).metadata();
                var selected = NativeIndexBuildSource.select(TABLE, snapshot, scoped, metadata);
                var inventory = metadata
                        .getScopedIndexSupport(scoped)
                        .orElseThrow().selectedScalarFiles(selected).orElseThrow();
                var expected = inventory.stream().collect(Collectors.toUnmodifiableMap(
                        SnapshotDataFile::path,
                        SnapshotDataFile::sizeBytes));
                var splits = new SnapshotGenerationSplitPlanner(fixture.registry)
                        .enumerateSelected(TABLE, snapshot, scoped, selected, deployment);
                var observed = splits.stream().collect(Collectors.toUnmodifiableMap(GenerationSplit::dataObjectId,
                        split -> physicalBytes(split.canonicalSplitBytes())));
                assertThat(observed).hasSize(expectedObjects).containsExactlyInAnyOrderEntriesOf(expected);
                return true;
            });
        }
    }

    private static long physicalBytes(byte[] canonicalSplit) {
        try {
            return DataSplit.parseFrom(canonicalSplit).getLength();
        } catch (InvalidProtocolBufferException invalid) {
            throw new AssertionError("Canonical generation split did not decode", invalid);
        }
    }

    private static String createNativeRunnable(Fixture fixture, DurableIndexBuildService service) {
        var session = SessionContextConverter.toConnectorSession(actor(), "cat", "db");
        var deployment = RetainedCatalogDeployment.open(fixture.registry, "cat", TENANT);
        var metadata = deployment.serving().getMetadata(session);
        var snapshot = fixture.resolver.forSession(session).selectCurrentRead(
                "cat", new SchemaTableName("db", "items")).orElseThrow();
        String token = Long.toString(snapshot.snapshotId().orElseThrow());
        var selected = NativeIndexBuildSource.select(TABLE, token, session, metadata);
        metadata.validateReadBinding(session, selected);
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        String attempt = java.util.UUID.randomUUID().toString();
        var descriptor = new IndexDescriptor("qualified", "qualified", "cat", "db", "items", List.of("id"),
                IndexType.INVERTED, Map.of("analyzer", "standard-v1"), IndexState.BUILDING,
                null, 0, token, null, now, now, TENANT).withSourceSchemaFingerprint(
                        IndexSchemaFingerprint.of(List.of("id"), selected.schemaIdentity().orElseThrow().fields()));
        fixture.indexes.registerNativeIndex(descriptor, attempt);
        return service.submit(descriptor, TABLE, actor(), attempt);
    }

    /** Historical snapshot-only metadata fixture with an authentic SDK pin and selected source page allocations. */
    private static String createSnapshotOnlyRunnable(Fixture fixture, String snapshot) {
        var jobs = GenerationAuthorityFixtures.artifacts().builds(fixture.db);
        var session = SessionContextConverter.toConnectorSession(actor(), "cat", "db");
        var deployment = RetainedCatalogDeployment.open(fixture.registry, "cat", TENANT);
        var metadata = deployment.serving().getMetadata(session);
        var selected = NativeIndexBuildSource.select(TABLE, snapshot, session, metadata);
        metadata.validateReadBinding(session, selected);
        Instant now = Instant.now().minusSeconds(10).truncatedTo(ChronoUnit.MICROS);
        String indexId = "snapshot-only-native";
        String attempt = java.util.UUID.randomUUID().toString();
        var descriptor = new IndexDescriptor(indexId, indexId, "cat", "db", "items", List.of("id"),
                IndexType.INVERTED, Map.of("analyzer", "standard-v1"), IndexState.BUILDING,
                null, 0, snapshot, null, now, now, TENANT).withSourceSchemaFingerprint(
                        IndexSchemaFingerprint.of(List.of("id"), selected.schemaIdentity().orElseThrow().fields()));
        fixture.indexes.registerNativeIndex(descriptor, attempt);
        var scope = DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE);
        String source = "cat.db.items";
        var intent = jobs.reserveSnapshotPin(new SnapshotPinReservation(TENANT, indexId, 0, attempt,
                source, snapshot, new GenerationSubmissionAuthority(TENANT, "builder", scope), now));
        var provider = fixture.resolver.forSession(session).resolveSnapshotPinProvider();
        var owner = new SnapshotPinOwner(indexId, 0, attempt);
        provider.pinSnapshot("cat", "db", "items", snapshot, owner);
        provider.validateSnapshotPin("cat", "db", "items", snapshot, owner);
        assertThat(jobs.markSnapshotPinPinned(TENANT, intent.pinOwner(), now)).isTrue();
        var splits = new SnapshotGenerationSplitPlanner(fixture.registry)
                .enumerateSelected(TABLE, snapshot, session, selected, deployment);
        String jobId = NativeIndexArtifactLayout.attempt(TENANT, descriptor, attempt).jobId();
        var pages = DurableIndexBuildService.buildPages(jobId, splits, GenerationOutputTypeIds.TEXT_INDEX, 5);
        var plan = Bm25GenerationPlanBuilder.build(List.of("cat", "db", "items"), "id");
        var grant = new GenerationDispatchSpec.ResourceGrant(64L * 1024 * 1024, 1, 64L * 1024 * 1024, 60_000);
        var submission = NativeIndexSubmissionFixture.create(new DurableIndexBuildSubmission.Definition(
                TENANT, "builder", jobId, descriptor, TABLE, new NativeSourceIdentity(selected.sourceIdentity(), selected.physicalOwner().orElseThrow().identity()), plan,
                GenerationOutputTypeIds.TEXT_INDEX, List.of(), pages, "0", "s3://index-fixture/staging/" + jobId, jobId, grant, now));
        // Construct the prior selected-only canonical dependency set, not an inconsistent
        // job/dispatch pair. No page is executed or Worker receipt fabricated.
        var oldDependencies = GenerationDependencySet.of(List.of(
                new org.pangrova.generation.api.dependency.GenerationDependency("SOURCE_SELECTION", source,
                        selected.sourceIdentity()),
                new org.pangrova.generation.api.dependency.GenerationDependency("SOURCE_SNAPSHOT", source, snapshot)));
        var modern = submission.job();
        var job = new GenerationJob(modern.tenantId(), modern.jobId(), modern.artifactId(), modern.artifactType(),
                modern.stagingGeneration(), modern.sourceId(), modern.sourceSnapshot(), modern.executionKind(),
                oldDependencies, modern.emptyPartitionPolicy(), modern.stagingUri(), modern.formatId(),
                modern.formatMajor(), modern.formatMinor(), modern.schemaSha256(), modern.writerBuildId(),
                modern.encryptionKeyRef(), modern.idempotencyKey(), modern.expectedPages(), modern.completedPages(),
                modern.state(), modern.publicationFencingToken(), modern.publicationExpectedUpdatedAt(),
                modern.createdAt(), modern.updatedAt());
        try {
            var bindings = OperatorBindingSet.parseFrom(submission.dispatch().stageGraph().requireStage(0)
                    .bindingSetBytes());
            var binding = bindings.getBindings(0);
            var output = binding.getOutputArtifact().toBuilder().clearDependencies()
                    .addDependencies(ArtifactDependency.newBuilder().setKind("SOURCE_SELECTION")
                            .setId(source).setVersion(selected.sourceIdentity()))
                    .addDependencies(ArtifactDependency.newBuilder().setKind("SOURCE_SNAPSHOT")
                            .setId(source).setVersion(snapshot))
                    .setDependencySetChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(oldDependencies.sha256()))))
                    .build();
            var legacyBindings = bindings.toBuilder().setBindings(0,
                    binding.toBuilder().setOutputArtifact(output)).build();
            var dispatch = GenerationDispatchSpecFactory.create(jobId,
                    GenerationStageGraphFactory.forArtifactPages(plan.planBytes(), legacyBindings.toByteArray(),
                            pages, List.of()), TENANT, "builder", scope, grant);
            jobs.createSnapshotPinnedJob(job, dispatch, pages, intent.pinOwner());
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new AssertionError(failure);
        }
        return jobId;
    }

    private record PageObservation(String pageId, String state, int attempt, long fence, long ownerEpoch,
            String leaseOwner, Instant expiresAt, Instant nextAvailableAt, Instant updatedAt, String failureReason) {}

    private static List<PageObservation> pageObservations(DataSource db, String jobId) throws SQLException {
        List<PageObservation> pages = new ArrayList<>();
        try (var connection = db.getConnection();
             var statement = connection.prepareStatement(
                     "SELECT page_id,state,attempt_id,fencing_token,owner_epoch,lease_owner,lease_expires_at,"
                             + "next_available_at,updated_at,failure_reason FROM artifact_build_pages "
                             + "WHERE tenant_id=? AND job_id=? ORDER BY page_ordinal")) {
            statement.setString(1, TENANT);
            statement.setString(2, jobId);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    pages.add(new PageObservation(result.getString("page_id"), result.getString("state"),
                            result.getInt("attempt_id"), result.getLong("fencing_token"), result.getLong("owner_epoch"),
                            result.getString("lease_owner"), instant(result, "lease_expires_at"),
                            instant(result, "next_available_at"), instant(result, "updated_at"),
                            result.getString("failure_reason")));
                }
            }
        }
        return List.copyOf(pages);
    }

    private static Instant instant(ResultSet result, String name) throws SQLException {
        var value = result.getTimestamp(name);
        return value == null ? null : value.toInstant();
    }

    private static void assertDeferralOnlyChangesPendingAvailability(
            List<PageObservation> before, List<PageObservation> after, Instant nextRetry) {
        assertThat(after).hasSameSizeAs(before);
        for (int index = 0; index < before.size(); index++) {
            var old = before.get(index);
            var current = after.get(index);
            if (!old.state().equals("PENDING")) {
                assertThat(current).isEqualTo(old);
            } else {
                assertThat(current.pageId()).isEqualTo(old.pageId());
                assertThat(current.state()).isEqualTo(old.state());
                assertThat(current.attempt()).isEqualTo(old.attempt());
                assertThat(current.fence()).isEqualTo(old.fence());
                assertThat(current.ownerEpoch()).isEqualTo(old.ownerEpoch());
                assertThat(current.leaseOwner()).isEqualTo(old.leaseOwner());
                assertThat(current.expiresAt()).isEqualTo(old.expiresAt());
                assertThat(current.nextAvailableAt()).isAfterOrEqualTo(nextRetry);
                assertThat(current.failureReason()).contains("qualification requires rebuild");
            }
        }
    }

    private static void appendIceberg(Table table, String id) throws Exception {
        String path = table.location() + "/data/" + id + ".parquet";
        try (var out = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", id);
            out.add(row);
        }
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                .withRecordCount(1).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build()).commit();
    }

    private static QuerySession actor() {
        return new QuerySession("native-source-revalidation", Map.of(),
                new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static final class Fixture implements AutoCloseable {
        private final DataSource db;
        private final Path directory;
        private final JdbcIndexMetadataStore indexes;
        private final CatalogRegistry registry;
        private final ConnectorAccessorResolver resolver;

        Fixture(DataSource db, Connector connector, String provider, Path directory) {
            this.db = db;
            this.directory = directory;
            indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
            GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                    DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE));
            registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, provider, CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            resolver = new ConnectorAccessorResolver(registry);
        }

        @Override public void close() { registry.shutdown(); }
    }
}
