package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import javax.net.ssl.SSLContext;
import javax.sql.DataSource;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.testing.testkit.PostgresCommitWireFault;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.postgresql.ds.PGSimpleDataSource;
import org.pangrova.worker.dataset.OrdinaryPublicationControl;
import org.pangrova.worker.dataset.NativeDatasetControlService;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.write.NativeWriteExecutor;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.TaskLifecycleMetrics;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.TaskManagerContext;
import org.pangrova.worker.task.memory.MemoryRefs;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Isolated real Worker JVM: original PG-issued task → Velox → two OSS versions → native final metadata candidate. */
public final class OrdinaryPublicationNativeQualification {
    private OrdinaryPublicationNativeQualification() {}

    public static void main(String[] args) throws Exception {
        boolean empty = "empty".equals(args[2]);
        boolean multi = "multi".equals(args[2]);
        boolean variable = "utf8".equals(args[2]);
        var initialText = variable ? OrdinaryPublicationNativeProducer.textRows(1, 97)
                : List.<OrdinaryPublicationNativeProducer.TextRow>of();
        var initialRows = empty ? List.<Integer>of() : multi
                ? java.util.stream.IntStream.range(0, 24_576).map(i -> Math.multiplyExact(i, 7919)).boxed().toList()
                : OrdinaryPublicationNativeProducer.INITIAL_ROWS;
        var limits = multi || variable ? new org.pangrova.connector.api.metadata.NativeDatasetFileLimits(
                128 * 1024, 1024 * 1024, 32 * 1024, variable ? 12 : 5) : null;
        Path directory = Path.of(args[0]).toRealPath();
        Path caFile = directory.resolve("oss-test-ca.pem");
        if (!caFile.toString().equals(System.getenv("PANGROVA_NATIVE_OSS_CA_BUNDLE"))) {
            throw new IllegalStateException("Private deployment-owned qualification CA is required");
        }
        // The isolated JVM must actually load the same linked classifier verified by this Runner.
        var hash = org.pangrova.common.crypto.Sha256Digests.sha256();
        var loader = org.pangrova.worker.jni.NativeLibraryLoader.class.getClassLoader();
        try (var input = java.util.Objects.requireNonNull(
                loader.getResourceAsStream(args[3]));
                var verified = new java.security.DigestInputStream(input, hash)) {
            verified.transferTo(java.io.OutputStream.nullOutputStream());
        }
        assertThat(java.util.HexFormat.of().formatHex(hash.digest())).isEqualTo(args[1]);
        var db = MigratedPostgres.create();
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        try (var ca = new TestTlsAuthority(directory)) {
            Files.copy(ca.root(), caFile);
            try (var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(ca.root(),
                    ca.issue("ordinary-oss", "localhost", false)), bytes -> {
                        var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
                        crc.update(bytes, 0, bytes.length);
                        return crc.getValue();
                    }, com.aliyun.sdk.service.oss2.utils.Md5Utils::md5AsBase64);
                    var nativeWorker = new ActualNativeTaskFixture(org.pangrova.worker.function.NativeFunctionConfig.DISABLED,
                            directory.resolve("native-admission"), Files.createDirectory(directory.resolve("native-spill")))) {
                var process = nativeWorker.admissionIncarnation().identity();
                var worker = new LanceOrdinaryFileOwnerIntegrationTest.Worker("ordinary-worker",
                        WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(process.ownershipDomainId())
                                .setIncarnationId(process.incarnationId()).build());
                var trust = TestHttpsEndpoint.trustContext(ca.root());
                var physical = new OrdinaryPublicationStorage(
                        secret -> { throw new IllegalArgumentException("Unknown qualification secret"); },
                        () -> new OssObjectStoreAccessorProvider(
                                new StaticCredentialsProvider("fixture", "fixture"), trust));
                var original = variable ? LanceOrdinaryFileOwnerIntegrationTest.original(db, wire.endpoint(), worker,
                        OrdinaryPublicationNativeProducer::textPhysicalFence,
                        OrdinaryPublicationNativeProducer.textPlan(initialText), 192L * 1024 * 1024, physical,
                        java.time.Duration.ofMinutes(10), limits, List.of(
                                new org.pangrova.connector.lance.LanceColumn("id",
                                        org.pangrova.types.enums.PangrovaType.INTEGER,
                                        org.pangrova.types.primitive.IntegerType.INSTANCE.getTypeSignature()),
                                new org.pangrova.connector.lance.LanceColumn("payload",
                                        org.pangrova.types.enums.PangrovaType.VARCHAR,
                                        org.pangrova.types.primitive.VarcharType.UNBOUNDED.getTypeSignature())))
                        : LanceOrdinaryFileOwnerIntegrationTest.original(db, wire.endpoint(), worker,
                                OrdinaryPublicationNativeProducer::physicalFence,
                                OrdinaryPublicationNativeProducer.inputPlan(initialRows), 192L * 1024 * 1024, physical,
                                java.time.Duration.ofMinutes(10), limits);
                var enrollment = new WorkerRegistrationIdentity(worker.id(), process.ownershipDomainId(), process.incarnationId());
                try (var control = new OrdinaryFileCustodyTestTransport(ca, new JdbcWorkerRegistry(db), enrollment,
                        original.exchange()); var deployment = new Deployment(original.descriptor())) {
                    NativeRuntime.nativeRegisterWriter(deployment.writer);
                    var resources = new ResourceManager(nativeWorker.arbitrator(),
                            new ThreadBudgetTracker(4, 2, 1), new SpillManager());
                    try (var manager = new TaskManager(new TaskManagerContext(control.reporter(), nativeWorker.executor(),
                            new MemoryRefs(resources, nativeWorker.nodePool(), null), nativeWorker.transports(),
                            java.util.concurrent.Executors.newSingleThreadExecutor()), worker.id(),
                            nativeWorker.admissionIncarnation(), TaskLifecycleMetrics.disabled())) {
                        manager.requireControlEpochHandshake();
                        var cohort = new Cohort(db, wire, deployment, nativeWorker, manager, trust);
                        if (variable) {
                            verifyVariableGenerations(cohort, original, control, worker, enrollment, physical,
                                    directory, initialText);
                            return;
                        }
                        var first = publish(cohort, original, control, initialRows, Optional.empty());
                        verifyDatasetHold(original, first.accepted());
                        verifyRows(cohort, original, first, directory.resolve("first-accepted-oracle"), 2);
                        if (multi) {
                            assertThat(first.members().size()).isBetween(2, 5);
                            verifyMultiAppend(cohort, original, first, worker, enrollment,
                                    physical, directory, initialRows);
                            return;
                        }
                        if (empty) {
                            verifyEmptyGenerations(cohort, original, first, worker, enrollment, physical, directory);
                            return;
                        }

                        var originalCompaction = verifyExactCompactionSource(original, first.accepted());

                        // New original query/intent/attempt and independently enrolled control transport;
                        // the original format/Catalog and Worker process remain the same.
                        var append = LanceOrdinaryFileOwnerIntegrationTest.appendOriginal(db, original, first.accepted(),
                                worker, OrdinaryPublicationNativeProducer.inputPlan(OrdinaryPublicationNativeProducer.APPENDED_ROWS),
                                192L * 1024 * 1024, physical);
                        assertThat(append.task().task()).isNotEqualTo(original.task().task());
                        try (var nextCa = new TestTlsAuthority(directory);
                                var appendControl = new OrdinaryFileCustodyTestTransport(nextCa,
                                        new JdbcWorkerRegistry(db), enrollment, append.exchange())) {
                            var second = publish(cohort, append, appendControl, OrdinaryPublicationNativeProducer.APPENDED_ROWS,
                                    Optional.of(first));
                            assertThat(second.accepted().version()).isEqualTo(2L);
                            verifyExactCompactionSource(append, second.accepted());
                            assertThatThrownBy(() ->
                                    append.catalog().reopenOriginalOssMaintenanceSource(originalCompaction))
                                    .isInstanceOf(IllegalStateException.class)
                                    .hasMessageContaining("no longer current");
                            assertThat(second.members()).containsAll(first.members());
                            verifyRows(cohort, append, second, directory.resolve("second-accepted-oracle"), 2);
                            // Old immutable accepted membership is still reopenable after the later append.
                            verifyRows(cohort, append, first, directory.resolve("historical-first-oracle"), 2);
                            // A third independently issued original task loses its Coordinator only after the
                            // genuine final manifest ACK, before exact verification or visibility.
                            var source = (PGSimpleDataSource) db;
                            try (var fault = new PostgresCommitWireFault(
                                    source.getServerNames()[0], source.getPortNumbers()[0])) {
                                var recovery = new OrdinaryPublicationRecoveryQualification(
                                        db, physical, fault);
                                var thirdTask = LanceOrdinaryFileOwnerIntegrationTest.appendOriginalWithTransfer(
                                        LanceOrdinaryFileOwnerIntegrationTest.relay(source, fault), append,
                                        second.accepted(), worker, OrdinaryPublicationNativeProducer.inputPlan(
                                                OrdinaryPublicationNativeProducer.APPENDED_ROWS), 192L * 1024 * 1024,
                                        recovery::transfer);
                                try (var recoveryCa = new TestTlsAuthority(directory);
                                        var recoveryControl = new OrdinaryFileCustodyTestTransport(recoveryCa,
                                                new JdbcWorkerRegistry(db), enrollment, thirdTask.exchange())) {
                                    var third = publish(cohort, thirdTask, recoveryControl,
                                            OrdinaryPublicationNativeProducer.APPENDED_ROWS, Optional.of(second),
                                            Optional.of(recovery));
                                    assertThat(fault.awaitActualCommit()).isTrue();
                                    assertThat(third.accepted().version()).isEqualTo(3L);
                                    assertThat(third.members()).containsAll(second.members());
                                    verifyRows(cohort, thirdTask, third, directory.resolve("recovered-third-oracle"), 0);
                                    verifyRows(cohort, thirdTask, second, directory.resolve("historical-second-oracle"), 0);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /** Successful Native writes, not an injected catalog publication or authority receipt. */
    public record CompactionInput(AcceptedSourceSnapshot original, AcceptedSourceSnapshot current,
            List<ExactReceipt> originalData, List<ExactReceipt> currentData, List<Integer> rows) {
        public CompactionInput {
            originalData = List.copyOf(originalData);
            currentData = List.copyOf(currentData);
            rows = List.copyOf(rows);
        }
    }

    /**
     * Writes two genuine generations in the packaged Coordinator's isolated database and test bucket.
     * The caller owns the existing test wire, database and runtime; this method enrolls only the fixture writer.
     */
    public static CompactionInput writeCompactionInput(DataSource db, Path directory, TestTlsAuthority ca,
            OssVersionedObjectFixture wire, String tenant, String principal) throws Exception {
        return writeCompactionInput(db, directory, ca, wire, tenant, principal, false);
    }

    /** The signed scalar index requires a physical BIGINT key from the original writer onward. */
    public static CompactionInput writeCompactionInput(DataSource db, Path directory, TestTlsAuthority ca,
            OssVersionedObjectFixture wire, String tenant, String principal, boolean scalar) throws Exception {
        var actor = new LanceOrdinaryFileOwnerIntegrationTest.FixtureActor(tenant, principal);
        var trust = TestHttpsEndpoint.trustContext(ca.root());
        var physical = new OrdinaryPublicationStorage(
                secret -> { throw new IllegalArgumentException("Unknown qualification secret"); },
                () -> new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"), trust));
        long memory = 192L * 1024 * 1024;
        var initialRows = OrdinaryPublicationNativeProducer.INITIAL_ROWS;
        var appendRows = OrdinaryPublicationNativeProducer.APPENDED_ROWS;
        try (var fixture = new ActualNativeTaskFixture(org.pangrova.worker.function.NativeFunctionConfig.DISABLED,
                directory.resolve("seed-admission"), Files.createDirectory(directory.resolve("seed-spill")))) {
            var process = fixture.admissionIncarnation().identity();
            var worker = new LanceOrdinaryFileOwnerIntegrationTest.Worker("oss-compaction-seed",
                    WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(process.ownershipDomainId())
                            .setIncarnationId(process.incarnationId()).build());
            var initialPlan = scalar ? OrdinaryPublicationNativeProducer.i64InputPlan(initialRows)
                    : OrdinaryPublicationNativeProducer.inputPlan(initialRows);
            var appendPlan = scalar ? OrdinaryPublicationNativeProducer.i64InputPlan(appendRows)
                    : OrdinaryPublicationNativeProducer.inputPlan(appendRows);
            var column = new org.pangrova.connector.lance.LanceColumn("id",
                    scalar ? org.pangrova.types.enums.PangrovaType.BIGINT : org.pangrova.types.enums.PangrovaType.INTEGER,
                    scalar ? org.pangrova.types.primitive.BigIntType.INSTANCE.getTypeSignature()
                            : org.pangrova.types.primitive.IntegerType.INSTANCE.getTypeSignature());
            var source = LanceOrdinaryFileOwnerIntegrationTest.original(db, wire.endpoint(), worker,
                    descriptor -> scalar ? OrdinaryPublicationNativeProducer.i64PhysicalFence(descriptor, actor)
                            : OrdinaryPublicationNativeProducer.physicalFence(descriptor, actor),
                    initialPlan, memory, physical, java.time.Duration.ofMinutes(10), null, List.of(column),
                    org.pangrova.common.enums.StorageType.OSS, actor);
            var enrollment = new WorkerRegistrationIdentity(worker.id(), process.ownershipDomainId(),
                    process.incarnationId());
            var workers = new JdbcWorkerRegistry(db);
            try (var custody = new OrdinaryFileCustodyTestTransport(ca, workers, enrollment, source.exchange());
                    var deployment = new Deployment(source.descriptor())) {
                NativeRuntime.nativeRegisterWriter(deployment.writer);
                var resources = new ResourceManager(fixture.arbitrator(), new ThreadBudgetTracker(4, 2, 1),
                        new SpillManager());
                try (var manager = new TaskManager(new TaskManagerContext(custody.reporter(), fixture.executor(),
                        new MemoryRefs(resources, fixture.nodePool(), null), fixture.transports(),
                        java.util.concurrent.Executors.newSingleThreadExecutor()), worker.id(),
                        fixture.admissionIncarnation(), TaskLifecycleMetrics.disabled())) {
                    manager.requireControlEpochHandshake();
                    var cohort = new Cohort(db, wire, deployment, fixture, manager, trust);
                    var first = publishInputs(cohort, source, custody, initialRows, initialPlan,
                            Optional.empty(), Optional.empty());
                    var next = LanceOrdinaryFileOwnerIntegrationTest.appendOriginal(db, source, first.accepted(),
                            worker, appendPlan, memory, physical);
                    try (var appendCa = new TestTlsAuthority(directory);
                            var appendCustody = new OrdinaryFileCustodyTestTransport(appendCa, workers,
                                    enrollment, next.exchange())) {
                        var second = publishInputs(cohort, next, appendCustody, appendRows, appendPlan,
                                Optional.of(first), Optional.empty());
                        assertThat(second.members()).containsAll(first.members());
                        assertThat(second.members().size()).isGreaterThan(first.members().size());
                        verifyRows(cohort, source, first, directory.resolve("seed-first-oracle"), 2, scalar);
                        verifyRows(cohort, next, second, directory.resolve("seed-current-oracle"), 2, scalar);
                        return new CompactionInput(first.accepted(), second.accepted(), first.members(),
                                second.members(), second.rows());
                    }
                }
            } finally {
                workers.unregister(enrollment);
            }
        }
    }

    /** Resolve a sealed current generation from PG and open every value and ID through the official SDK. */
    public static java.util.Map<Long, Integer> ossStableRows(DataSource db, Path oracleDirectory,
            TestTlsAuthority ca, String endpoint, CompactionInput input, long version, long expectedRows)
            throws Exception {
        var current = input.current();
        var authority = new org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog(db,
                current.deployment(), ignored -> { throw new IllegalStateException("Historical probe is read only"); },
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(),
                new org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority(),
                new org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority(
                        new org.pangrova.metadata.security.MetadataTableControlPolicyProjections()));
        var credentials = new StaticCredentialsProvider("fixture", "fixture");
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                AcceptedSourceSnapshot.REVISION_PROFILE, org.pangrova.common.enums.StorageType.OSS,
                current.datasetUri(), endpoint, "cn-hangzhou", java.util.Map.of("access-key-id", "fixture",
                        "secret-access-key", "fixture"), java.util.Map.of("path-style-access", "true", "sse-type", "AES256"));
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(current.tenant(),
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "docs"));
        var source = authority.currentOssMutationTarget(key).orElseThrow();
        var accepted = source.reference();
        assertThat(source.table().rows()).isEqualTo(expectedRows);
        assertThat(accepted.version()).isEqualTo(version);
        assertThat(accepted.tableId()).isEqualTo(current.tableId());
        assertThat(accepted.generation()).isEqualTo(current.generation());
        assertThat(accepted.exactRevisionScopeSha256()).isEqualTo(current.exactRevisionScopeSha256());
        authority.requireCurrentOssMutationTarget(accepted);
        requireOssParentScope(db, accepted);
        var parent = authority.reopenOrdinaryAppendBase(source.table());
        assertThat(parent.snapshot().reference().membershipId()).isEqualTo(accepted.membershipId());
        assertThat(parent.manifest()).isEqualTo(authority.acceptedExactClosure(accepted).orElseThrow().manifest());
        if (version != current.version()) {
            assertThatThrownBy(() -> authority.requireCurrentOssMutationTarget(current))
                    .isInstanceOf(IllegalStateException.class);
        }
        var data = new java.util.ArrayList<ExactReceipt>();
        authority.visitAcceptedExactMembers(accepted, data::add);
        try (var provider = new OssObjectStoreAccessorProvider(credentials, TestHttpsEndpoint.trustContext(ca.root()))) {
            var root = OrdinaryAcceptedReadQualification.reopen(authority, accepted, data, location,
                    provider.accessor(location.profile()), oracleDirectory);
            return OrdinaryAcceptedReadQualification.stableRows(root, version, expectedRows);
        }
    }

    private static void requireOssParentScope(DataSource db, AcceptedSourceSnapshot accepted) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT oss_lance_row_parent(p), ordinary_append_mutation_parent(p),
                    EXISTS (SELECT 1 FROM managed_source_mutation_preparations m
                        JOIN managed_source_mutation_intents i USING (execution_id)
                        WHERE m.fingerprint=p.fingerprint AND i.operation='DELETE_ROWS'),
                    oss_lance_row_parent(jsonb_populate_record(p, '{"state":"PREPARED"}')),
                    oss_lance_row_parent(jsonb_populate_record(p,
                        jsonb_build_object('published_version',p.published_version+1))),
                    oss_lance_row_parent(jsonb_populate_record(p,
                        jsonb_build_object('exact_revision_scope_sha256',repeat('0',64)))),
                    oss_lance_row_parent(jsonb_populate_record(p,
                        jsonb_build_object('dataset_uri',replace(p.dataset_uri,'oss://','s3://'))))
                FROM managed_source_publications p WHERE p.fingerprint=?
                """)) {
            query.setString(1, accepted.membershipId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getObject(1)).isEqualTo(true);
                assertThat(row.getObject(2)).isEqualTo(row.getObject(3));
                for (int column = 4; column <= 7; column++) {
                    assertThat(row.getObject(column)).isEqualTo(false);
                }
                assertThat(row.next()).isFalse();
            }
        }
    }

    /** Read the originally accepted versions back over the provider after the maintenance commit. */
    public static void reopenHistoricalCompactionInput(DataSource db, Path directory, TestTlsAuthority ca,
            String endpoint, CompactionInput input) throws Exception {
        reopenHistoricalCompactionInput(db, directory, ca, endpoint, input, false);
    }

    /** Read both original snapshots with the original logical width after an independent publication. */
    public static void reopenHistoricalCompactionInput(DataSource db, Path directory, TestTlsAuthority ca,
            String endpoint, CompactionInput input, boolean scalar) throws Exception {
        var current = input.current();
        var authority = new org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog(db,
                current.deployment(), ignored -> { throw new IllegalStateException("Historical probe is read only"); },
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(),
                new org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority(),
                new org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority(
                        new org.pangrova.metadata.security.MetadataTableControlPolicyProjections()));
        var credentials = new StaticCredentialsProvider("fixture", "fixture");
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                AcceptedSourceSnapshot.REVISION_PROFILE, org.pangrova.common.enums.StorageType.OSS,
                current.datasetUri(), endpoint, "cn-hangzhou", java.util.Map.of("access-key-id", "fixture",
                        "secret-access-key", "fixture"), java.util.Map.of("path-style-access", "true", "sse-type", "AES256"));
        try (var provider = new OssObjectStoreAccessorProvider(credentials, TestHttpsEndpoint.trustContext(ca.root()))) {
            var objects = provider.accessor(location.profile());
            if (scalar) {
                OrdinaryAcceptedReadQualification.verifyI64(authority, input.original(), input.originalData(), location,
                        objects, directory.resolve("retained-create"), OrdinaryPublicationNativeProducer.INITIAL_ROWS);
                OrdinaryAcceptedReadQualification.verifyI64(authority, current, input.currentData(), location, objects,
                        directory.resolve("retained-pre-index"), input.rows());
                return;
            }
            OrdinaryAcceptedReadQualification.verify(authority, input.original(), input.originalData(), location,
                    objects, directory.resolve("retained-original"), OrdinaryPublicationNativeProducer.INITIAL_ROWS);
            OrdinaryAcceptedReadQualification.verify(authority, current, input.currentData(), location, objects,
                    directory.resolve("retained-pre-compact"), input.rows());
        }
    }

    /** Real skewed nullable UTF8 CREATE/empty APPEND/APPEND with independent historical official SDK reads. */
    private static void verifyVariableGenerations(Cohort cohort,
            LanceOrdinaryFileOwnerIntegrationTest.Original original,
            OrdinaryFileCustodyTestTransport initialControl, LanceOrdinaryFileOwnerIntegrationTest.Worker worker,
            WorkerRegistrationIdentity enrollment, OrdinaryPublicationStorage physical, Path directory,
            List<OrdinaryPublicationNativeProducer.TextRow> initial) throws Exception {
        var first = publishInputs(cohort, original, initialControl, initial,
                OrdinaryPublicationNativeProducer.textPlan(initial), Optional.empty(), Optional.empty());
        assertThat(first.members().size()).isBetween(2, 12);
        assertThat(first.members()).allSatisfy(receipt ->
                assertThat(receipt.revision().sizeBytes()).isPositive().isLessThanOrEqualTo(128 * 1024L));
        assertThat(first.rows()).contains(new OrdinaryPublicationNativeProducer.TextRow(1, null),
                new OrdinaryPublicationNativeProducer.TextRow(2, ""),
                new OrdinaryPublicationNativeProducer.TextRow(3, "短文本🌏"));
        verifyTextRows(cohort, original, first, directory.resolve("utf8-first-oracle"));
        var current = first;
        var prior = original;
        var nextBatches = List.of(List.<OrdinaryPublicationNativeProducer.TextRow>of(),
                OrdinaryPublicationNativeProducer.textRows(10_001, 83));
        for (var input : nextBatches) {
            var plan = OrdinaryPublicationNativeProducer.textPlan(input);
            var append = LanceOrdinaryFileOwnerIntegrationTest.appendOriginal(cohort.db(), prior, current.accepted(),
                    worker, plan, 192L * 1024 * 1024, physical);
            try (var ca = new TestTlsAuthority(directory);
                    var control = new OrdinaryFileCustodyTestTransport(ca, new JdbcWorkerRegistry(cohort.db()),
                            enrollment, append.exchange())) {
                var accepted = publishInputs(cohort, append, control, input, plan,
                        Optional.of(current), Optional.empty());
                assertThat(accepted.accepted().version()).isEqualTo(current.accepted().version() + 1);
                assertThat(accepted.members()).containsAll(current.members());
                if (input.isEmpty()) {
                    assertThat(accepted.members()).isEqualTo(current.members());
                    assertThat(accepted.rows()).isEqualTo(current.rows());
                } else {
                    assertThat(accepted.members().size() - current.members().size()).isBetween(2, 12);
                }
                assertThat(accepted.members()).allSatisfy(receipt ->
                        assertThat(receipt.revision().sizeBytes()).isPositive().isLessThanOrEqualTo(128 * 1024L));
                verifyTextRows(cohort, append, accepted,
                        directory.resolve("utf8-generation-" + accepted.accepted().version()));
                verifyTextRows(cohort, append, first,
                        directory.resolve("utf8-history-" + accepted.accepted().version()));
                prior = append;
                current = accepted;
            }
        }
        assertThat(current.accepted().version()).isEqualTo(3L);
        assertThat(current.rows()).hasSize(initial.size() + 83);
    }

    /** A bounded original roster produces real multiple DATA objects in both CREATE and APPEND. */
    private static void verifyMultiAppend(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            Accepted<Integer> first, LanceOrdinaryFileOwnerIntegrationTest.Worker worker,
            WorkerRegistrationIdentity enrollment,
            OrdinaryPublicationStorage physical, Path directory, List<Integer> originalRows) throws Exception {
        var input = originalRows.stream().map(i -> -i).toList();
        var append = LanceOrdinaryFileOwnerIntegrationTest.appendOriginal(cohort.db(), original, first.accepted(),
                worker, OrdinaryPublicationNativeProducer.inputPlan(input), 192L * 1024 * 1024, physical);
        try (var ca = new TestTlsAuthority(directory);
                var control = new OrdinaryFileCustodyTestTransport(ca, new JdbcWorkerRegistry(cohort.db()),
                        enrollment, append.exchange())) {
            var accepted = publish(cohort, append, control, input, Optional.of(first));
            assertThat(accepted.accepted().version()).isEqualTo(2L);
            assertThat(accepted.members()).containsAll(first.members());
            assertThat(accepted.members().size() - first.members().size()).isBetween(2, 5);
            verifyRows(cohort, append, accepted, directory.resolve("multi-second-accepted-oracle"), 2);
            verifyRows(cohort, append, first, directory.resolve("multi-historical-first-oracle"), 2);
        }
    }

    /** Every generation is a separately admitted real task, including both legitimate empty APPEND cases. */
    private static void verifyEmptyGenerations(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            Accepted<Integer> first, LanceOrdinaryFileOwnerIntegrationTest.Worker worker,
            WorkerRegistrationIdentity enrollment,
            OrdinaryPublicationStorage physical, Path directory) throws Exception {
        assertThat(first.accepted().version()).isEqualTo(1);
        assertThat(first.members()).isEmpty();
        assertThat(first.rows()).isEmpty();
        var current = first;
        var prior = original;
        Accepted<Integer> nonempty = null;
        var batches = List.of(List.<Integer>of(), OrdinaryPublicationNativeProducer.INITIAL_ROWS, List.<Integer>of());
        for (var input : batches) {
            var append = LanceOrdinaryFileOwnerIntegrationTest.appendOriginal(cohort.db(), prior, current.accepted(),
                    worker, OrdinaryPublicationNativeProducer.inputPlan(input), 192L * 1024 * 1024, physical);
            try (var ca = new TestTlsAuthority(directory);
                    var control = new OrdinaryFileCustodyTestTransport(ca, new JdbcWorkerRegistry(cohort.db()),
                            enrollment, append.exchange())) {
                var accepted = publish(cohort, append, control, input, Optional.of(current));
                assertThat(accepted.accepted().version()).isEqualTo(current.accepted().version() + 1);
                assertThat(accepted.members()).containsAll(current.members());
                if (input.isEmpty()) {
                    assertThat(accepted.members()).isEqualTo(current.members());
                    assertThat(accepted.rows()).isEqualTo(current.rows());
                } else {
                    assertThat(accepted.members()).hasSize(1);
                    nonempty = accepted;
                }
                verifyRows(cohort, append, accepted,
                        directory.resolve("empty-sequence-" + accepted.accepted().version()), 2);
                prior = append;
                current = accepted;
            }
        }
        assertThat(current.accepted().version()).isEqualTo(4);
        verifyRows(cohort, prior, first, directory.resolve("historical-empty-oracle"), 2);
        verifyRows(cohort, prior, java.util.Objects.requireNonNull(nonempty),
                directory.resolve("historical-first-nonempty-oracle"), 2);
    }

    private record Cohort(DataSource db, OssVersionedObjectFixture wire, Deployment deployment,
            ActualNativeTaskFixture nativeWorker, TaskManager manager, SSLContext trust) {}

    private record Accepted<R>(AcceptedSourceSnapshot accepted, List<ExactReceipt> members, List<R> rows) {}

    private static Accepted<Integer> publish(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            OrdinaryFileCustodyTestTransport control, List<Integer> input, Optional<Accepted<Integer>> base)
            throws Exception {
        return publish(cohort, original, control, input, base, Optional.empty());
    }

    private static Accepted<Integer> publish(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            OrdinaryFileCustodyTestTransport control, List<Integer> input, Optional<Accepted<Integer>> base,
            Optional<OrdinaryPublicationRecoveryQualification> recovery) throws Exception {
        return publishInputs(cohort, original, control, input,
                OrdinaryPublicationNativeProducer.inputPlan(input), base, recovery);
    }

    private static <R> Accepted<R> publishInputs(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            OrdinaryFileCustodyTestTransport control, List<R> input, io.substrait.proto.Plan plan,
            Optional<Accepted<R>> base, Optional<OrdinaryPublicationRecoveryQualification> recovery) throws Exception {
        var wire = cohort.wire();
        wire.clearRequests();
        var task = TaskRequest.parseFrom(original.task().task());
        var output = task.getExecutionOptions().getWrite().getOutputBinding().getLance();
        assertThat(output.getExpectedReadVersion()).isEqualTo(base.map(value -> value.accepted().version()).orElse(0L));
        var priorManifest = base.map(value -> original.catalog().acceptedExactClosure(value.accepted())
                .orElseThrow().manifest());
        var fragment = OrdinaryPublicationNativeProducer.run(cohort.nativeWorker(), cohort.deployment().catalogs,
                control.reporter(), cohort.deployment().writer, task, plan, input.size());
        priorManifest.ifPresent(manifest -> assertExactRead(wire, manifest));
        var prepared = LanceOrdinaryFileOwnerIntegrationTest.prepareOriginal(cohort.db(), original, task, fragment, control);
        var proof = prepared.proof();
        var publication = proof.publication();
        assertThat(publication.appendedRows()).isEqualTo(input.size());
        assertThat(publication.baseManifest()).isEqualTo(priorManifest);
        for (var winner : publication.winners()) {
            winner.data().forEach(data -> verifyStored(wire, data));
            verifyStored(wire, winner.transaction());
        }
        assertThat(puts(wire)).isEqualTo(publication.winners().stream()
                .mapToLong(winner -> winner.data().size() + 1L).sum());
        assertThat(publication.winners()).allSatisfy(winner -> {
            assertThat(winner.data().isEmpty()).isEqualTo(input.isEmpty());
            assertThat(winner.data()).hasSizeLessThanOrEqualTo(
                    org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.inventory(task).locations().size());
        });
        wire.clearRequests();
        var candidate = prepare(cohort, control, prepared, task, publication, recovery);
        var reservation = publication.reservation();
        var catalog = original.catalog();
        org.pangrova.connector.api.metadata.PreparedSourcePublication sealed;
        assertThat(puts(wire)).isEqualTo(2);
        if (recovery.isPresent()) {
            var actual = recovery.orElseThrow().recover(original, reservation, candidate, wire);
            catalog = actual.catalog();
            sealed = actual.prepared();
            assertThat(puts(wire)).isZero();
        } else {
            sealed = catalog.preparedOrdinaryPublication(reservation).orElseThrow();
        }
        assertThat(sealed.rows()).isEqualTo(publication.rows());
        var accepted = org.pangrova.connector.lance.OrdinaryPublicationAcceptanceProbe.acceptAndReopen(
                catalog, original.output(), reservation, sealed, fragment.getRowsWritten());
        assertThat(accepted.version()).isEqualTo(output.getExpectedReadVersion() + 1);
        for (var result : LanceOrdinaryFinalObjects.Candidate.from(candidate).outputs(publication)) {
            String objectPath = URI.create(reservation.base().datasetUri() + "/" + result.relativePath()).getPath();
            var observed = wire.currentObjects().stream().filter(value -> value.path().equals("/bucket" + objectPath))
                    .findFirst().orElseThrow();
            var stored = wire.historicalObject(observed.path(), observed.version()).orElseThrow();
            assertThat(stored.bytes()).isEqualTo(result.bytes());
            assertThat(stored.sha256()).isEqualTo(result.sha256());
        }
        assertThat(accepted.manifestSha256()).containsExactly(candidate.getManifestSha256().toByteArray());
        assertThat(puts(wire)).isEqualTo(recovery.isPresent() ? 0 : 2);
        var members = new java.util.ArrayList<ExactReceipt>();
        var rows = new java.util.ArrayList<R>();
        base.ifPresent(value -> {
            members.addAll(value.members());
            rows.addAll(value.rows());
        });
        members.addAll(publication.winners().stream().flatMap(value -> value.data().stream()).toList());
        rows.addAll(input);
        assertThat(publication.rows()).isEqualTo(rows.size());
        return new Accepted<>(accepted, List.copyOf(members), List.copyOf(rows));
    }

    private static OrdinaryInitialCandidate prepare(Cohort cohort, OrdinaryFileCustodyTestTransport control,
            LanceOrdinaryFileOwnerIntegrationTest.Prepared prepared, TaskRequest task, LanceOrdinaryPublication original,
            Optional<OrdinaryPublicationRecoveryQualification> recovery) throws Exception {
        var candidateRef = new java.util.concurrent.atomic.AtomicReference<OrdinaryInitialCandidate>();
        var manager = cohort.manager();
        var memory = NativeRuntime.activeAllocationListener();
        try (var publication = new OrdinaryPublicationControl(prepared.request().getOrdinaryTargetWorkerId(),
                manager.workerExecutionIdentity().toProto(),
                () -> URI.create("http://worker:8081/v1/native-dataset/control"),
                control.reporter().ordinaryPublicationTransport().orElseThrow(),
                (request, envelope, local) -> {
                    var actual = OrdinaryPublicationControl.nativeCandidate(request, envelope, local);
                    assertThat(OrdinaryPublicationWire.requireCandidate(actual).getRows()).isEqualTo(original.rows());
                    assertThat(actual.getManifest().isEmpty()).isFalse();
                    assertThat(actual.getTransaction().isEmpty()).isFalse();
                    candidateRef.set(actual);
                    for (var winner : original.winners()) {
                        winner.data().forEach(data -> assertExactRead(cohort.wire(), data));
                        assertExactRead(cohort.wire(), winner.transaction());
                    }
                    original.baseManifest().ifPresent(manifest -> assertExactRead(cohort.wire(), manifest));
                    assertThat(puts(cohort.wire())).isZero();
                    return actual;
                }, memory)) {
            manager.observeControlEpoch(task.getAttempt().getControlEpoch());
            manager.verifyExecutionOwnerForControl(task.getAttempt().getQueryOrJobId(), task.getAttempt().getExecutionOwner());
            var service = new NativeDatasetControlService(manager, cohort.deployment().catalogs, memory, publication);
            var command = org.pangrova.protocol.v2.RuntimeCommand.newBuilder()
                    .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                    .setCommandType(org.pangrova.protocol.v2.RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE)
                    .setPayload(com.google.protobuf.Any.pack(prepared.request())).build();
            if (recovery.isPresent()) {
                try {
                    service.execute(command.toByteString().newInput());
                    throw new AssertionError("Old Coordinator accepted a result after its genuine lease yield");
                } catch (java.io.IOException | RuntimeException interrupted) {
                    assertThat(recovery.orElseThrow().interrupted()).isTrue();
                }
            } else {
                var response = org.pangrova.protocol.v2.RuntimeCommandResponse.parseFrom(
                        service.execute(command.toByteString().newInput()));
                assertThat(response.getSuccess()).isTrue();
                var receipt = response.getPayload().unpack(PrepareDistributedWriteResult.class);
                assertThat(receipt.getSdkJoined()).isTrue();
                assertThat(receipt.getInvocationId()).isEqualTo(prepared.request().getInvocationId());
                assertThat(receipt.getOutcome()).isEqualTo(
                        org.pangrova.protocol.v2.WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_PREPARED);
            }
        }
        return java.util.Objects.requireNonNull(candidateRef.get());
    }

    private static LanceCompactionAuthority.OssMaintenanceSource verifyExactCompactionSource(
            LanceOrdinaryFileOwnerIntegrationTest.Original original, AcceptedSourceSnapshot accepted) {
        var key = new SourceTableKey(accepted.tenant(), original.output().targetTable().orElseThrow());
        var head = org.pangrova.connector.lance.OrdinaryPublicationAcceptanceProbe.reopenCurrentOss(
                original.catalog(), original.output().table(), accepted).table();
        assertThat(head.version()).isEqualTo(accepted.version());
        var publication = SourceRetentionIdentity.from(accepted);
        var table = new TableIdentity("LANCE", accepted.tableId(), accepted.datasetUri(), publication.schemaSha256());
        var request = new LanceCompactionAuthority.OssMaintenanceSource(key, table,
                LanceCompactionAuthority.version(accepted.tableId(), accepted.version(), head.revision()).token());
        var reopened = original.catalog().reopenOriginalOssMaintenanceSource(request);
        var binding = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(original.descriptor());
        assertThat(org.pangrova.protocol.source.SourceSnapshotCodec.encode(reopened.snapshot().reference(), binding))
                .isEqualTo(org.pangrova.protocol.source.SourceSnapshotCodec.encode(accepted, binding));
        return request;
    }

    private static void verifyDatasetHold(LanceOrdinaryFileOwnerIntegrationTest.Original original,
            AcceptedSourceSnapshot snapshot) {
        var key = new SourceTableKey(snapshot.tenant(), original.output().targetTable().orElseThrow());
        var publication = SourceRetentionIdentity.from(snapshot);
        var owner = SnapshotPinOwner.forTrainingDataset(snapshot.membershipId());
        var table = new TableIdentity("LANCE", snapshot.tableId(), snapshot.datasetUri(), publication.schemaSha256());
        var catalog = original.catalog();
        var other = SnapshotPinOwner.forBlobRead(snapshot.membershipId());
        assertThatThrownBy(() -> catalog.pinRetainedSnapshot(key, publication, other))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> catalog.validateRetainedSnapshot(key, snapshot.version(), table, other))
                .isInstanceOf(SecurityException.class);
        var held = catalog.pinRetainedSnapshot(key, publication, owner);
        assertThat(SourceRetentionIdentity.from(held.reference())).isEqualTo(publication);
        try {
            var reopened = catalog.validateRetainedSnapshot(key, snapshot.version(), table, owner);
            assertThat(SourceRetentionIdentity.from(reopened.reference())).isEqualTo(publication);
        } finally {
            catalog.unpinRetainedSnapshot(key, publication, owner);
        }
    }

    private static void verifyRows(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            Accepted<Integer> accepted, Path directory, long expectedPuts) throws Exception {
        verifyRows(cohort, original, accepted, directory, expectedPuts, false);
    }

    private static void verifyRows(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            Accepted<Integer> accepted, Path directory, long expectedPuts, boolean scalar) throws Exception {
        try (var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                cohort.trust())) {
            var objects = provider.accessor(original.location().profile());
            if (scalar) {
                OrdinaryAcceptedReadQualification.verifyI64(original.catalog(), accepted.accepted(), accepted.members(),
                        original.location(), objects, directory, accepted.rows());
            } else {
                OrdinaryAcceptedReadQualification.verify(original.catalog(), accepted.accepted(), accepted.members(),
                        original.location(), objects, directory, accepted.rows());
            }
        }
        // Independent read is not a new provider object or publication.
        assertThat(puts(cohort.wire())).isEqualTo(expectedPuts);
    }

    private static void verifyTextRows(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            Accepted<OrdinaryPublicationNativeProducer.TextRow> accepted, Path directory) throws Exception {
        try (var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                cohort.trust())) {
            OrdinaryAcceptedReadQualification.verifyText(original.catalog(), accepted.accepted(), accepted.members(),
                    original.location(), provider.accessor(original.location().profile()), directory, accepted.rows());
        }
        assertThat(puts(cohort.wire())).isEqualTo(2);
    }

    private static long puts(OssVersionedObjectFixture wire) {
        return wire.requests().stream().filter(r -> r.method().equals("PUT")).count();
    }

    private static void verifyStored(OssVersionedObjectFixture wire, ExactReceipt receipt) {
        var stored = wire.historicalObject("/bucket/" + receipt.revision().objectKey(),
                receipt.revision().versionId()).orElseThrow();
        assertThat(stored.bytes()).isEqualTo(receipt.revision().sizeBytes());
        assertThat(stored.sha256()).isEqualTo(receipt.sha256());
    }

    private static void assertExactRead(OssVersionedObjectFixture wire, ExactReceipt receipt) {
        assertThat(wire.requests()).anyMatch(request -> request.method().equals("GET")
                && request.path().equals("/bucket/" + receipt.revision().objectKey())
                && request.query().equals("versionId=" + receipt.revision().versionId()));
    }

    /** Trusted catalog deployment transport fixture; the Worker loads its actual registered connector and local lease. */
    static final class Deployment implements AutoCloseable {
        private final HttpServer server;
        private final WorkerCatalogRuntime catalogs;
        private final NativeWriteExecutor writer;
        private final String token;

        Deployment(CatalogDescriptor descriptor) throws java.io.IOException {
            token = UUID.randomUUID().toString();
            var response = new CatalogDeploymentResponse(descriptor.name(), descriptor.provider(),
                    descriptor.incarnationId(), descriptor.revision(), descriptor.properties(),
                    descriptor.allowedTenants(), descriptor.storageContract());
            byte[] body = JsonMapperFactory.create().writeValueAsBytes(response);
            server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/v1/internal/catalog-deployments/lake", exchange -> {
                try (exchange) {
                    if (!("Bearer " + token).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                        exchange.sendResponseHeaders(403, -1);
                        return;
                    }
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                }
            });
            server.start();
            try {
                catalogs = WorkerCatalogRuntime.discover("http://localhost:" + server.getAddress().getPort(), token,
                        getClass().getClassLoader(), Optional.empty(), true);
            } catch (RuntimeException | Error failure) {
                server.stop(0);
                throw failure;
            }
            try {
                writer = new NativeWriteExecutor(catalogs);
            } catch (RuntimeException | Error failure) {
                try {
                    catalogs.close();
                } finally {
                    server.stop(0);
                }
                throw failure;
            }
        }

        String origin() { return "http://localhost:" + server.getAddress().getPort(); }
        String token() { return token; }

        WorkerCatalogRuntime catalogs() { return catalogs; }
        NativeWriteExecutor writer() { return writer; }

        @Override public void close() {
            try {
                // Writer owns its original Catalog runtime exactly once for this Worker lifecycle.
                writer.close();
            } finally {
                server.stop(0);
            }
        }
    }
}
