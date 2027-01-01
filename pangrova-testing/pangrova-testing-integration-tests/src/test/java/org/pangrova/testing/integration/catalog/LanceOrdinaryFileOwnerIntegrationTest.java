package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.lancedb.lance.Dataset;
import com.lancedb.lance.WriteParams;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.lance.LanceColumn;
import org.pangrova.connector.lance.LanceOutputHandle;
import org.pangrova.connector.lance.OrdinaryPublicationAcceptanceProbe;
import org.pangrova.connector.lance.LanceOutputHandleCodec;
import org.pangrova.connector.lance.LanceTableHandle;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.WriteAllocationIntent;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryAcknowledgement;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.rest.task.TaskFileCustodyWire;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.IntegerType;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.worker.jni.enums.OrdinaryFileReceiptPhase;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Meta original owner plus independent ordinary SDK encoding and original OSS version ACK. */
@org.junit.jupiter.api.parallel.Isolated
public class LanceOrdinaryFileOwnerIntegrationTest {
    private static final long MIB = 1024L * 1024;
    private static final int READBACK_WINDOW_BYTES = 64 * 1024;
    private static final int MANY_ROWS = 65537;
    private static final String WAREHOUSE = "oss://bucket/warehouse";
    private static final SchemaTableName TABLE = new SchemaTableName("db", "docs");
    private static final QualifiedTableName TARGET = new QualifiedTableName("lake", "db", "docs");
    @TempDir Path temporary;

    @Test
    void ordinarySdkFileUsesTheOriginalDurableSlotAndEncryptionPolicy() throws Exception {
        try (var authority = IndexQualificationAuthority.open(temporary)) {
            exercise(authority, temporary, localSdkFile(temporary));
        }
    }

    @Test
    void lostOrdinaryCommitReplyReopensTheSameWorkerSlotWithoutAnotherPut() throws Exception {
        exerciseLostCommit(false);
    }

    @Test
    void lostOrdinaryCommitReplyCannotBeRecoveredByAReplacementWorker() throws Exception {
        exerciseLostCommit(true);
    }

    private void exerciseLostCommit(boolean replaceWorker) throws Exception {
        var file = localSdkFile(temporary);
        try (var authority = IndexQualificationAuthority.open(temporary);
                var ca = new TestTlsAuthority(temporary);
                var store = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("lance-ordinary-file", "localhost", false)), bytes -> {
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                })) {
            var original = original(authority, store.endpoint());
            var stage = original.files().openOrdinaryFile(original.task());
            var output = new LanceOrdinaryFileAuthority.Output(LanceOrdinaryFileRole.DATA, 0,
                    Files.size(file), digest(file));
            var slot = stage.reserve(output).slot();
            stage.start(slot);
            var root = original.location();
            var target = slot.target();
            var path = target.objectKey().substring(root.baseKey().length() + 1);
            var custody = new TaskFileCustodyWire(TaskRequest.parseFrom(original.task().task()),
                    TaskFileCustodyRequest.Role.DATA, target, digest(file));
            var worker = org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(
                    original.worker().identity());
            try (var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                    TestHttpsEndpoint.trustContext(ca.root())); var body = Files.newInputStream(file)) {
                var revision = provider.accessor(root.profile()).putReservedRevision(
                        root, path, body, output.bytes(), "application/octet-stream");
                var evidence = LanceOrdinaryAcknowledgement.from(worker, custody.acknowledge(revision));
                loseCommitReply(authority, original.worker(), stage, slot, evidence, replaceWorker);
                if (!replaceWorker) {
                    var changed = LanceOrdinaryAcknowledgement.from(worker,
                            custody.acknowledge(target.acknowledged("different-version")));
                    assertThatThrownBy(() -> authority.ordinary().retain(changed))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("retained version");
                    assertThat(stage.acknowledged(slot)).isEqualTo(revision);
                    assertThatThrownBy(() -> stage.start(slot)).isInstanceOf(IllegalStateException.class);
                }
            }
            assertThat(store.requests().stream().filter(request -> request.method().equals("PUT")).count()).isOne();
        }
    }

    /** Discard the first successful acknowledgement, then consult the original slot on the surviving authority. */
    private static void loseCommitReply(IndexQualificationAuthority authority, Worker worker,
            LanceOrdinaryFileAuthority.Session stage, LanceOrdinaryFileAuthority.Slot slot,
            LanceOrdinaryAcknowledgement evidence, boolean replaceWorker) {
        authority.ordinary().retain(evidence);
        assertThat(stage.acknowledged(slot)).isEqualTo(evidence.revision());
        if (replaceWorker) {
            authority.ordinary().replaceWorker(worker.registration());
            assertThat(authority.registry().getWorker(worker.id()).orElseThrow().registrationIdentity())
                    .isNotEqualTo(worker.registration());
            assertThatThrownBy(() -> authority.ordinary().retain(evidence)).isInstanceOf(IllegalStateException.class);
        } else {
            assertThat(authority.ordinary().retain(evidence)).isEqualTo(evidence.revision());
        }
    }

    @Test
    void explicitS3OrdinaryUsesOriginalDataAndTransactionVersionsWithoutChangingLegacy() throws Exception {
        try (var authority = IndexQualificationAuthority.open(temporary)) {
            exerciseS3(authority, temporary);
        }
    }

    @Test
    void ordinarySdkFileRetainsOneVersionAcrossMultipleReadbackWindows() throws Exception {
        Path sdkFile = localSdkFile(temporary, MANY_ROWS);
        assertThat(Files.size(sdkFile)).isGreaterThan(READBACK_WINDOW_BYTES);
        try (var authority = IndexQualificationAuthority.open(temporary)) {
            exercise(authority, temporary, sdkFile);
        }
    }

    @Test
    void emptyOrdinarySdkWriteOwnsOnlyItsActualTransaction() throws Exception {
        try (var authority = IndexQualificationAuthority.open(temporary)) {
            exerciseEmpty(authority, temporary);
        }
    }

    @Test
    void ordinarySdkRosterRetainsEachActualClosedFileAndOneTransaction() throws Exception {
        try (var authority = IndexQualificationAuthority.open(temporary)) {
            exerciseMultiple(authority, temporary);
        }
    }

    @Test
    void officialUtf8OracleKeepsNullEmptyLongValuesAndHistoricalVersions() throws Exception {
        exerciseVariableOracle(temporary);
    }

    static void exerciseVariableOracle(Path directory) throws Exception {
        var first = OrdinaryPublicationNativeProducer.textRows(1, 97);
        var second = OrdinaryPublicationNativeProducer.textRows(10_001, 83);
        Path uri = directory.resolve("variable-oracle.lance");
        long initial = writeVariableSdk(uri, first, WriteParams.WriteMode.CREATE);
        long appended = writeVariableSdk(uri, second, WriteParams.WriteMode.APPEND);
        assertThat(initial).isEqualTo(1L);
        assertThat(appended).isEqualTo(2L);
        var all = new java.util.ArrayList<>(first);
        all.addAll(second);
        assertThat(OrdinaryAcceptedReadQualification.readOfficialTextRows(uri, initial))
                .containsExactlyInAnyOrderElementsOf(first);
        assertThat(OrdinaryAcceptedReadQualification.readOfficialTextRows(uri, appended))
                .containsExactlyInAnyOrderElementsOf(all);
    }

    private static long writeVariableSdk(Path uri, List<OrdinaryPublicationNativeProducer.TextRow> rows,
            WriteParams.WriteMode mode) throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true)),
                Field.nullable("payload", new ArrowType.Utf8())));
        var buffer = new ByteArrayOutputStream();
        try (var allocator = new RootAllocator(16 * MIB)) {
            try (var root = VectorSchemaRoot.create(schema, allocator);
                    var writer = new ArrowStreamWriter(root, null, buffer)) {
                root.allocateNew();
                var ids = (IntVector) root.getVector("id");
                var payload = (org.apache.arrow.vector.VarCharVector) root.getVector("payload");
                for (int i = 0; i < rows.size(); i++) {
                    var row = rows.get(i);
                    ids.setSafe(i, row.id());
                    if (row.payload() == null) payload.setNull(i);
                    else payload.setSafe(i, row.payload().getBytes(java.nio.charset.StandardCharsets.UTF_8));
                }
                root.setRowCount(rows.size());
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(buffer.toByteArray()), allocator);
                    var stream = ArrowArrayStream.allocateNew(allocator)) {
                Data.exportArrayStream(allocator, reader, stream);
                try (var sdk = Dataset.create(allocator, stream, uri.toString(), new WriteParams.Builder()
                        .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0).withEnableStableRowIds(true)
                        .withMode(mode).withMaxRowsPerFile(16).withMaxRowsPerGroup(16).build())) {
                    assertThat(sdk.getFragments().size()).isGreaterThan(1);
                    return sdk.version();
                }
            }
        }
    }

    /** Real official compatibility SDK encodes one closed ordinary V2.0 file; it does not publish Pangrova. */
    public static Path localSdkFile(Path directory) throws Exception {
        return localSdkFile(directory, 32);
    }

    /** A single official data file with deterministic, nontrivial values spanning several readback windows. */
    public static Path localSdkFile(Path directory, int rowCount) throws Exception {
        return localSdkFiles(directory, rowCount, rowCount).get(0);
    }

    private static List<Path> localSdkFiles(Path directory, int rowCount, int rowsPerFile) throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        var buffer = new ByteArrayOutputStream();
        Path uri = directory.resolve("sdk-local.lance");
        try (var allocator = new RootAllocator(16 * MIB)) {
            try (var root = VectorSchemaRoot.create(schema, allocator);
                    var writer = new ArrowStreamWriter(root, null, buffer)) {
                root.allocateNew();
                var values = (IntVector) root.getVector("id");
                var data = new java.util.SplittableRandom(31L);
                for (int row = 0; row < rowCount; row++) values.setSafe(row, data.nextInt());
                root.setRowCount(rowCount);
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(buffer.toByteArray()), allocator);
                    var stream = ArrowArrayStream.allocateNew(allocator)) {
                Data.exportArrayStream(allocator, reader, stream);
                try (var sdk = Dataset.create(allocator, stream, uri.toString(), new WriteParams.Builder()
                        .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0)
                        .withEnableStableRowIds(true).withMaxRowsPerFile(rowsPerFile)
                        .withMaxRowsPerGroup(Math.min(rowsPerFile, 1024)).build())) {
                    assertThat(sdk.getFragments()).hasSize((rowCount + rowsPerFile - 1) / rowsPerFile);
                    var files = new java.util.ArrayList<Path>();
                    for (var fragment : sdk.getFragments()) {
                        assertThat(fragment.metadata().getFiles()).hasSize(1);
                        var file = fragment.metadata().getFiles().get(0);
                        assertThat(file.getFileMajorVersion()).isEqualTo(2);
                        assertThat(file.getFileMinorVersion()).isZero();
                        files.add(uri.resolve("data").resolve(file.getPath()));
                    }
                    return List.copyOf(files);
                }
            }
        }
    }

    record Worker(String id, WorkerExecutionIdentity identity) {
        WorkerRegistrationIdentity registration() {
            return new WorkerRegistrationIdentity(id, identity.getAdmissionDomainId(), identity.getIncarnationId());
        }
    }

    static Worker liveWorker(IndexQualificationAuthority authority) {
        var process = authority.registry().getActiveWorkers(Duration.ofMinutes(1)).stream()
                .min(java.util.Comparator.comparing(org.pangrova.coordination.api.membership.WorkerSnapshot::workerId))
                .orElseThrow(() -> new IllegalStateException("No admitted ordinary file Worker"));
        return new Worker(process.workerId(), WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId(process.admissionDomainId()).setIncarnationId(process.incarnationId()).build());
    }

    record FixtureActor(String tenant, String principal) {
        private static final FixtureActor DEFAULT = new FixtureActor("tenant", "alice");

        FixtureActor {
            if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()) {
                throw new IllegalArgumentException("The original fixture needs its exact tenant and principal");
            }
        }
    }

    record Original(CatalogDescriptor descriptor, LanceOutputHandle output, ManagedSourceCatalog catalog,
            LanceOrdinaryFileAuthority.Original task,
            ObjectLocation location, OrdinaryFileCustodyExchange exchange, Worker worker, FixtureActor actor) {
        org.pangrova.protocol.catalog.SourceExactClosureAuthority closure() {
            return (org.pangrova.protocol.catalog.SourceExactClosureAuthority) catalog;
        }

        org.pangrova.protocol.catalog.LanceCompactionAuthority compaction() {
            return (org.pangrova.protocol.catalog.LanceCompactionAuthority) catalog;
        }

        LanceOrdinaryFileAuthority files() {
            return (LanceOrdinaryFileAuthority) catalog;
        }
    }

    /** Reuse one actual closed SDK encoding on an isolated real provider fixture. */
    public static void exercise(IndexQualificationAuthority authority, Path directory, Path sdkFile) throws Exception {
        Path dataset = sdkFile.getParent().getParent();
        long rows;
        try (var allocator = new RootAllocator();
                var sdk = Dataset.open(allocator, dataset.toString(),
                        new com.lancedb.lance.ReadOptions.Builder().build())) {
            rows = sdk.countRows();
        }
        exerciseClosedSdkFiles(authority, directory, List.of(sdkFile), transactionFile(dataset), rows);
    }

    /**
     * Actual SDK closed compatibility data/transaction, real AWS versioned TLS fixture and original Meta/mTLS
     * custody. This is not the packaged Native producer or final manifest qualification.
     */
    static void exerciseS3(IndexQualificationAuthority authority, Path directory) throws Exception {
        var dataFile = localSdkFile(directory);
        var transaction = transactionFile(dataFile.getParent().getParent());
        long rows;
        try (var allocator = new RootAllocator();
                var dataset = Dataset.open(allocator, dataFile.getParent().getParent().toString(),
                        new com.lancedb.lance.ReadOptions.Builder().build())) {
            rows = dataset.countRows();
        }
        S3SdkWireFixture.exercise(directory, "bucket", fixture -> {
            var wire = fixture.wire();
            var worker = liveWorker(authority);
            var plan = io.substrait.proto.Plan.newBuilder().setVersion(io.substrait.proto.Version.newBuilder()
                    .setMajorNumber(1)).build();
            var limits = new org.pangrova.connector.api.metadata.NativeDatasetFileLimits(MIB, MIB, 64 * 1024, 2);
            var original = original(authority, wire.endpoint(), worker,
                    ignored -> Sha256Digests.sha256().digest(new byte[]{1}), plan, 4 * MIB, null,
                    Duration.ofMinutes(10), limits,
                    List.of(new LanceColumn("id", PangrovaType.INTEGER, IntegerType.INSTANCE.getTypeSignature())),
                    StorageType.S3);
            var task = TaskRequest.parseFrom(original.task().task());
            var stage = original.files().openOrdinaryFile(original.task());
            var enrollment = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                    worker.id(), worker.identity().getAdmissionDomainId(), worker.identity().getIncarnationId());
            var registry = authority.registry();
            try (var ca = new TestTlsAuthority(directory);
                    var control = new OrdinaryFileCustodyTestTransport(ca, registry, enrollment, original.exchange())) {
                var callbacks = control.callbacks(task, com.google.protobuf.ByteString.copyFrom(
                        HexFormat.of().parseHex(original.location().revisionScopeSha256())));
                var data = transferS3(authority, original, stage, callbacks, wire, dataFile,
                        LanceOrdinaryFileRole.DATA);
                var sidecar = transferS3(authority, original, stage, callbacks, wire, transaction,
                        LanceOrdinaryFileRole.TRANSACTION);
                assertThat(wire.requests().stream().filter(request -> request.method().equals("PUT")).count())
                        .isEqualTo(2);
                reopenTerminalPublication(authority, original, task, List.of(data), sidecar, rows, control);
            }
        });
    }

    private static ExactReceipt transferS3(IndexQualificationAuthority authority, Original original,
            LanceOrdinaryFileAuthority.Session stage, org.pangrova.worker.jni.NativeOrdinaryFileCallbacks callbacks,
            org.pangrova.testing.testkit.file.S3VersionedMultipartFixture wire, Path file,
            LanceOrdinaryFileRole role) throws Exception {
        String digest = digest(file);
        byte[] sha = HexFormat.of().parseHex(digest);
        var output = new LanceOrdinaryFileAuthority.Output(role, 0, Files.size(file), digest);
        assertThat(start(callbacks, role, 0, output.bytes(), sha).phase())
                .isEqualTo(OrdinaryFileReceiptPhase.PUT_ONCE);
        var slot = stage.retained(output).slot();
        assertThat(slot.target().provider()).isEqualTo(StorageType.S3);
        var location = original.location();
        String relative = slot.target().objectKey().substring(location.baseKey().length() + 1);
        var credentials = software.amazon.awssdk.auth.credentials.StaticCredentialsProvider.create(
                software.amazon.awssdk.auth.credentials.AwsBasicCredentials.create("fixture", "fixture"));
        org.pangrova.common.file.ExactObjectRevision actual;
        try (var provider = new org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider(
                     credentials, Set.of(), Set.of(wire.endpoint())); var body = Files.newInputStream(file)) {
            actual = provider.accessor(location.profile()).putReservedRevision(location, relative, body,
                    output.bytes(), "application/octet-stream");
        }
        byte[] encoded = ObjectRevisionCodec.encode(actual).toByteArray();
        if (role == LanceOrdinaryFileRole.DATA) {
            callbacks.acknowledgeData(0, output.bytes(), sha, encoded);
        } else {
            callbacks.acknowledgeTransaction(output.bytes(), sha, encoded);
        }
        String independentlyObserved;
        try (var provider = new org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider(credentials)) {
            var verified = org.pangrova.filesystem.api.object.ReservedObjectTransfer.verifyOriginal(
                    provider.accessor(location.profile()), location, relative,
                    new org.pangrova.filesystem.api.object.ReservedObjectTransfer.Intent(slot.target(), digest),
                    actual, () -> {});
            independentlyObserved = verified.sha256();
        }
        var observed = HexFormat.of().parseHex(independentlyObserved);
        if (role == LanceOrdinaryFileRole.DATA) {
            callbacks.confirmData(0, output.bytes(), sha, encoded, observed);
        } else {
            callbacks.confirmTransaction(output.bytes(), sha, encoded, observed);
        }
        assertThat(stage.retained(output).state()).isEqualTo(CatalogWriteObjectState.VERIFIED);
        assertThat(wire.historicalObject(slot.target().objectKey(), actual.versionId())).isPresent();
        verifyLedger(original, slot);
        return new ExactReceipt(LanceOrdinaryFileAuthority.Issued.require(original.task()).objectUri(output),
                actual, independentlyObserved);
    }

    /** Actual SDK empty CREATE metadata: no encoded DATA file or invented row receipt. */
    public static void exerciseEmpty(IndexQualificationAuthority authority, Path directory) throws Exception {
        Path dataset = directory.resolve("sdk-empty.lance");
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        try (var allocator = new RootAllocator(16 * MIB);
                var sdk = Dataset.create(allocator, dataset.toString(), schema, new WriteParams.Builder()
                        .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0)
                        .withEnableStableRowIds(true).build())) {
            assertThat(sdk.countRows()).isZero();
            assertThat(sdk.getFragments()).isEmpty();
        }
        exerciseClosedSdkFiles(authority, directory, List.of(), transactionFile(dataset), 0);
    }

    /** Three actual official SDK data files, one official transaction and one unused issued ordinal. */
    public static void exerciseMultiple(IndexQualificationAuthority authority, Path directory) throws Exception {
        var files = localSdkFiles(directory, 96, 32);
        assertThat(files).hasSize(3);
        exerciseClosedSdkFiles(authority, directory, files, transactionFile(files.get(0).getParent().getParent()), 96);
    }

    private static Path transactionFile(Path dataset) throws java.io.IOException {
        try (var paths = Files.list(dataset.resolve("_transactions"))) {
            return paths.filter(Files::isRegularFile).findFirst().orElseThrow();
        }
    }

    private static void exerciseClosedSdkFiles(IndexQualificationAuthority authority, Path directory, List<Path> sdkFiles,
            Path transaction, long rows) throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("lance-ordinary-file", "localhost", false)), bytes -> {
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                })) {
            var original = sdkFiles.size() > 1 ? original(authority, wire.endpoint(),
                    new org.pangrova.connector.api.metadata.NativeDatasetFileLimits(MIB, MIB, 64 * 1024, 4))
                    : original(authority, wire.endpoint());
            var stage = original.files().openOrdinaryFile(original.task());
            var task = TaskRequest.parseFrom(original.task().task());
            var trust = TestHttpsEndpoint.trustContext(ca.root());
            var registered = original.worker();
            var enrollment = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                    registered.id(), registered.identity().getAdmissionDomainId(),
                    registered.identity().getIncarnationId());
            var registry = authority.registry();
            try (var control = new OrdinaryFileCustodyTestTransport(ca, registry, enrollment, original.exchange())) {
                var nativeReceipts = control.callbacks(task, com.google.protobuf.ByteString.copyFrom(
                        HexFormat.of().parseHex(original.location().revisionScopeSha256())));
                var data = new java.util.ArrayList<ExactReceipt>();
                var roster = org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.inventory(task).locations();
                for (int ordinal = 0; ordinal < sdkFiles.size(); ordinal++) {
                    var receipt = transfer(authority, directory.resolve("exact-readback-" + ordinal + ".lance"),
                            sdkFiles.get(ordinal), LanceOrdinaryFileRole.DATA, ordinal,
                            original, stage, nativeReceipts, wire, trust);
                    assertThat(receipt.uri()).isEqualTo(roster.get(ordinal));
                    data.add(receipt);
                }
                if (sdkFiles.size() > 1) assertThat(roster).hasSize(4);
                // Actual official compatibility SDK transaction bytes prove original custody only.
                var role = data.isEmpty() ? LanceOrdinaryFileRole.EMPTY_TRANSACTION
                        : LanceOrdinaryFileRole.TRANSACTION;
                var sidecar = transfer(authority, directory.resolve("exact-readback.txn"), transaction,
                        role, 0, original, stage, nativeReceipts, wire, trust);
                long puts = data.size() + 1L;
                assertThat(wire.requests().stream().filter(request -> request.method().equals("PUT")).count())
                        .isEqualTo(puts);
                reopenTerminalPublication(authority, original, task, data, sidecar, rows, control);
            }
        }
    }

    private static ExactReceipt transfer(IndexQualificationAuthority authority, Path readback, Path sdkFile,
            LanceOrdinaryFileRole role, int ordinal, Original original,
            LanceOrdinaryFileAuthority.Session stage,
            org.pangrova.worker.jni.NativeOrdinaryFileCallbacks nativeReceipts, OssVersionedObjectFixture wire,
            javax.net.ssl.SSLContext trust) throws Exception {
        var digest = digest(sdkFile);
        var output = new LanceOrdinaryFileAuthority.Output(role, ordinal, Files.size(sdkFile), digest);
        var issuance = LanceOrdinaryFileAuthority.Issued.require(original.task());
        var root = original.location();
        var key = java.net.URI.create(issuance.objectUri(output)).getRawPath().substring(1);
        var path = key.substring(root.baseKey().length() + 1);
        var target = root.exactTarget(path, output.bytes());
        byte[] sha = HexFormat.of().parseHex(digest);
        assertThat(start(nativeReceipts, role, ordinal, output.bytes(), sha).phase())
                .isEqualTo(OrdinaryFileReceiptPhase.PUT_ONCE);
        assertThat(start(nativeReceipts, role, ordinal, output.bytes(), sha).phase())
                .isEqualTo(OrdinaryFileReceiptPhase.UNCERTAIN);
        var slot = stage.retained(output).slot();
        assertThat(slot.target()).isEqualTo(target);
        org.pangrova.common.file.ExactObjectRevision revision;
        try (var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                     trust); var body = Files.newInputStream(sdkFile)) {
            revision = provider.accessor(root.profile()).putReservedRevision(
                    root, path, body, output.bytes(), "application/octet-stream");
        }
        var encoded = ObjectRevisionCodec.encode(revision);
        switch (role) {
            case DATA -> nativeReceipts.acknowledgeData(ordinal, output.bytes(), sha, encoded.toByteArray());
            case TRANSACTION -> nativeReceipts.acknowledgeTransaction(output.bytes(), sha, encoded.toByteArray());
            case EMPTY_TRANSACTION -> nativeReceipts.acknowledgeEmptyTransaction(
                    output.bytes(), sha, encoded.toByteArray());
            default -> throw new IllegalArgumentException("Unknown ordinary receipt role");
        }
        var reopened = original.files().openOrdinaryFile(original.task());
        var acknowledgement = start(nativeReceipts, role, ordinal, output.bytes(), sha);
        assertThat(acknowledgement.phase())
                .isEqualTo(OrdinaryFileReceiptPhase.ACKNOWLEDGED);
        assertThat(acknowledgement.exactRevision()).isEqualTo(encoded.toByteString());
        assertThat(reopened.acknowledged(slot)).isEqualTo(revision);
        byte[] observed = independentlyRead(root, output, revision, trust, readback);
        for (int repeat = 0; repeat < 2; repeat++) {
            switch (role) {
                case DATA -> nativeReceipts.confirmData(ordinal, output.bytes(), sha, encoded.toByteArray(), observed);
                case TRANSACTION -> nativeReceipts.confirmTransaction(
                        output.bytes(), sha, encoded.toByteArray(), observed);
                case EMPTY_TRANSACTION -> nativeReceipts.confirmEmptyTransaction(
                        output.bytes(), sha, encoded.toByteArray(), observed);
                default -> throw new IllegalArgumentException("Unknown ordinary receipt role");
            }
        }
        var verified = start(nativeReceipts, role, ordinal, output.bytes(), sha);
        assertThat(verified.phase()).isEqualTo(OrdinaryFileReceiptPhase.VERIFIED);
        assertThat(verified.exactRevision()).isEqualTo(encoded.toByteString());
        var retained = reopened.reserve(output);
        assertThat(retained.state()).isEqualTo(CatalogWriteObjectState.VERIFIED);
        assertThat(reopened.reserve(output)).isEqualTo(retained);
        String objectPath = "/bucket/" + slot.target().objectKey();
        var ranges = wire.requests().stream().filter(request ->
                request.method().equals("GET") && request.path().equals(objectPath)).toList();
        assertThat(ranges).hasSize((int) ((output.bytes() + READBACK_WINDOW_BYTES - 1) / READBACK_WINDOW_BYTES));
        assertThat(ranges.stream().mapToLong(OssVersionedObjectFixture.Request::bytes).sum())
                .isEqualTo(output.bytes());
        assertThat(ranges).allSatisfy(range -> {
            assertThat(range.bytes()).isPositive().isLessThanOrEqualTo(READBACK_WINDOW_BYTES);
            assertThat(range.query()).contains("versionId=");
        });
        assertThat(wire.historicalObject(objectPath, revision.versionId())).isPresent();
        assertThat(digest(readback)).isEqualTo(digest);
        verifyLedger(original, slot);
        return new ExactReceipt(issuance.objectUri(output), revision, digest);
    }

    /** The original terminal journal plus the unchanged durable write context, not a live Worker authorization. */
    private static void reopenTerminalPublication(IndexQualificationAuthority authority, Original original, TaskRequest task,
            List<ExactReceipt> data, ExactReceipt transaction, long rows,
            OrdinaryFileCustodyTestTransport control) {
        var attempt = task.getAttempt();
        var binding = task.getExecutionOptions().getWrite().getOutputBinding().getLance();
        var reference = LanceTransactionReference.newBuilder()
                .setRelativeObjectKey(transaction.uri().substring(binding.getDatasetUri().length() + 1))
                .setGeneration(binding.getGeneration()).setSizeBytes(transaction.revision().sizeBytes())
                .setSha256(org.pangrova.protocol.v2.Checksum.newBuilder()
                        .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(
                                HexFormat.of().parseHex(transaction.sha256()))))
                .setTenantId(original.actor().tenant()).setWriteId(binding.getWriteId()).setTaskAttempt(attempt)
                .setExactRevision(ObjectRevisionCodec.encode(transaction.revision())).build();
        var fragment = LanceWriteFragment.newBuilder().setContractVersion(2).setDatasetUri(binding.getDatasetUri())
                .setWriteId(binding.getWriteId()).setTaskAttempt(attempt).setOperation(binding.getOperation())
                .setReadVersion(binding.getExpectedReadVersion()).setSchemaFenceSha256(binding.getSchemaFenceSha256().getDigest())
                .setRowsWritten(rows)
                .setInputBytes(data.stream().mapToLong(value -> value.revision().sizeBytes()).sum())
                .setTransaction(reference).build();
        var issued = prepareOriginal(authority, original, task, fragment, control);
        assertThat(issued.proof().publication().winners()).singleElement().satisfies(winner -> {
            assertThat(winner.data()).containsExactlyElementsOf(data);
            assertThat(winner.transaction()).isEqualTo(transaction);
        });
    }

    record Prepared(org.pangrova.protocol.v2.PrepareDistributedWriteRequest request,
            org.pangrova.worker.dataset.OrdinaryPublicationControl.Confirmed proof) {}

    /** Elect exactly the fragment handed to the original journal, with no rebuild or task-id substitution. */
    static Prepared prepareOriginal(IndexQualificationAuthority authority, Original original, TaskRequest task, LanceWriteFragment fragment,
            OrdinaryFileCustodyTestTransport control) {
        var attempt = task.getAttempt();
        var owner = attempt.getExecutionOwner();
        String execution = attempt.getQueryOrJobId();
        authority.ordinary().joined(task);
        var winners = List.of(fragment.toByteArray());
        var auth = original.task().authority();
        byte[] output = original.task().logicalOutput();
        long baseVersion = original.task().source().version();
        var actor = original.actor();
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(execution,
                actor.tenant(), "lake", "db.docs", "INSERT", baseVersion, output, actor.principal(), auth, null), winners);
        var intent = new WriteCommitEntry(execution, "lake", "db.docs", WriteCommitState.PENDING,
                System.currentTimeMillis(), winners, "INSERT", fingerprint, actor.tenant(), actor.principal(),
                auth, baseVersion,
                output, fingerprint, owner.getOwnerId(), owner.getOwnerIncarnation(), owner.getFencingToken(),
                null, null, null);
        assertThat(authority.ordinary().recordIntent(intent)).isEqualTo(WriteCommitState.PENDING);
        var context = new DistributedWriteCommitContext(execution, actor.tenant(), baseVersion, output, fingerprint,
                actor.principal(), auth, null, null);
        var reservation = original.catalog().reserve(original.task().source(), winners, context);
        assertThat(authority.ordinary().publicationStarted(intent)).isFalse();
        var replay = original.catalog().reserve(original.task().source(), winners, context);
        assertThat(replay.fingerprint()).isEqualTo(reservation.fingerprint());
        var elected = original.files().reopenOrdinaryPublication(reservation);
        assertThat(elected.reservation().exactRevisionScopeSha256())
                .isEqualTo(original.location().revisionScopeSha256());
        assertThat(elected.rows()).isEqualTo(Math.addExact(original.task().source().rows(), fragment.getRowsWritten()));
        assertThat(elected.timestampMs()).isEqualTo(intent.timestampMs());
        assertThat(elected.winners()).singleElement().satisfies(winner -> {
            assertThat(winner.attempt()).isEqualTo(attempt);
            assertThat(winner.transaction().revision())
                    .isEqualTo(ObjectRevisionCodec.decode(fragment.getTransaction().getExactRevision()));
        });
        // Still only unpublished PREPARING: no Native final manifest or CAS has occurred.
        assertThat(original.files().reopenOrdinaryPublication(reservation)).isEqualTo(elected);
        var before = original.files().recoverOrdinaryFinalObjects(reservation);
        assertThat(before.originalInvocation()).isFalse();
        assertThat(before.recoverable()).isEmpty();
        var dispatched = issueAndReopenPreparation(original, task, reservation, elected, fragment, control);
        // A genuine retained invocation with no returned SDK bytes is not a new dispatch or a recovery proof.
        var retained = original.files().recoverOrdinaryFinalObjects(reservation);
        assertThat(retained.originalInvocation()).isTrue();
        assertThat(retained.recoverable()).isEmpty();
        var preparing = original.files().reopenOrdinaryPublication(reservation);
        assertThat(preparing.reservation().fingerprint()).isEqualTo(fingerprint);
        assertThat(preparing.transactionRelativePath()).isEqualTo(elected.transactionRelativePath());
        assertThat(original.files().preparedOrdinaryPublication(reservation)).isEmpty();
        return dispatched;
    }

    private static org.pangrova.worker.jni.NativeOrdinaryFileCallbacks.StartReceipt start(
            org.pangrova.worker.jni.NativeOrdinaryFileCallbacks control,
            LanceOrdinaryFileRole role, int ordinal, long bytes, byte[] sha) {
        return switch (role) {
            case DATA -> control.startData(ordinal, bytes, sha);
            case TRANSACTION -> control.startTransaction(bytes, sha);
            case EMPTY_TRANSACTION -> control.startEmptyTransaction(bytes, sha);
        };
    }

    private static Prepared issueAndReopenPreparation(Original original, TaskRequest task,
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
            org.pangrova.protocol.catalog.LanceOrdinaryPublication elected, LanceWriteFragment fragment,
            OrdinaryFileCustodyTestTransport control) {
        var originalOwner = task.getAttempt().getExecutionOwner();
        var schema = com.google.protobuf.ByteString.copyFrom(HexFormat.of()
                .parseHex(reservation.exactRevisionScopeSha256()));
        var requestBuilder = org.pangrova.protocol.v2.PrepareDistributedWriteRequest.newBuilder()
                .setSecurity(task.getSecurity()).setExecutionId(reservation.executionId())
                .setCommitFingerprint(reservation.fingerprint()).setExecutionOwner(originalOwner)
                .setIntentExecutionOwner(originalOwner).setControlEpoch(1).setDeadlineEpochMs(task.getDeadlineEpochMs())
                .setOrdinaryTargetWorker(original.worker().identity()).setOrdinaryTargetWorkerId(original.worker().id())
                .setObjectPageSize(org.pangrova.connector.api.metadata.SourceObjectPage.MAX_PAGE_OBJECTS)
                .setReservation(org.pangrova.protocol.v2.SourcePublicationReservation.newBuilder()
                        .setTableId(reservation.base().tableId()).setTableGeneration(reservation.base().generation())
                        .setTenantId(reservation.base().key().tenant())
                        .setManifestRelativePath(reservation.manifestRelativePath())
                        .setExactRevisionScopeSha256(schema))
                .addFragments(org.pangrova.protocol.v2.DistributedWriteFragment.newBuilder()
                        .setTaskAttempt(fragment.getTaskAttempt()).setCommitMetadata(fragment.toByteString())
                        .setSha256(ProtocolChecksums.sha256(fragment.toByteArray())));
        try {
            var logical = WriteOutputBinding.parseFrom(original.task().logicalOutput());
            requestBuilder.setOutputBinding(logical);
            if (logical.getLance().hasBaseSnapshot()) {
                requestBuilder.getReservationBuilder().setBaseSnapshot(logical.getLance().getBaseSnapshot());
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Malformed original fixture binding", malformed);
        }
        var request = requestBuilder.build();
        var issuance = original.files().issueOrdinaryPreparation(reservation, request,
                "http://worker:8081/v1/native-dataset/control");
        var dispatched = request.toBuilder().setInvocationId(issuance.invocationId()).build();
        var proof = original.files().reopenOrdinaryPreparation(dispatched,
                org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(original.worker().identity()));
        var encoded = org.pangrova.protocol.rest.task.OrdinaryPublicationWire.encodeProof(proof);
        var decoded = org.pangrova.protocol.rest.task.OrdinaryPublicationWire.decodeProof(dispatched, encoded);
        assertThat(decoded.issuance().invocationId()).isEqualTo(issuance.invocationId());
        assertThat(decoded.issuance().requestSha256()).containsExactly(issuance.requestSha256());
        assertThat(decoded.publication().winners()).isEqualTo(elected.winners());
        assertThat(decoded.publication().reservation().base().payload())
                .containsExactly(elected.reservation().base().payload());
        assertThat(decoded.publication().transactionRelativePath()).isEqualTo(elected.transactionRelativePath());
        var authenticated = control.reopenPublication(dispatched);
        assertThat(authenticated.invocation().invocationId()).isEqualTo(issuance.invocationId());
        assertThat(authenticated.invocation().requestSha256()).containsExactly(issuance.requestSha256());
        assertThat(authenticated.publication().winners()).isEqualTo(elected.winners());
        assertThat(authenticated.publication().transactionRelativePath()).isEqualTo(elected.transactionRelativePath());
        return new Prepared(dispatched, authenticated);
    }

    private static byte[] independentlyRead(ObjectLocation root, LanceOrdinaryFileAuthority.Output output,
            org.pangrova.common.file.ExactObjectRevision revision, javax.net.ssl.SSLContext trust, Path readback)
            throws Exception {
        var hash = Sha256Digests.sha256();
        try (var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                trust); var copy = Files.newOutputStream(readback)) {
            var accessor = provider.accessor(root.profile());
            assertThat(accessor.statReservedRevision(root, revision).immutableVersionId())
                    .isEqualTo(revision.versionId());
            byte[] chunk = new byte[4096];
            for (long offset = 0; offset < output.bytes();) {
                long window = Math.min(READBACK_WINDOW_BYTES, output.bytes() - offset);
                long consumed = 0;
                try (var body = accessor.openRevisionRange(root, revision, offset, window)) {
                    for (int count; (count = body.read(chunk)) != -1;) {
                        hash.update(chunk, 0, count);
                        copy.write(chunk, 0, count);
                        consumed += count;
                    }
                }
                assertThat(consumed).isEqualTo(window);
                offset += window;
            }
        }
        return hash.digest();
    }

    private static Original original(IndexQualificationAuthority authority, String endpoint) throws Exception {
        return original(authority, endpoint, null);
    }

    private static Original original(IndexQualificationAuthority authority, String endpoint,
            org.pangrova.connector.api.metadata.NativeDatasetFileLimits limits) throws Exception {
        var worker = liveWorker(authority);
        var fixturePlan = io.substrait.proto.Plan.newBuilder().setVersion(io.substrait.proto.Version.newBuilder()
                .setMajorNumber(1)).build();
        return original(authority, endpoint, worker, ignored -> Sha256Digests.sha256().digest(new byte[] {1}),
                fixturePlan, 4 * MIB, null, Duration.ofMinutes(10), limits);
    }

    /** The issued task seals the real target process, physical schema and input plan before any write. */
    static Original original(IndexQualificationAuthority authority, String endpoint, Worker worker,
            java.util.function.Function<CatalogDescriptor, byte[]> schemaFence,
            io.substrait.proto.Plan plan, long nativeMemory,
            org.pangrova.coordinator.metadata.OrdinaryPublicationStorage finalStorage) throws Exception {
        return original(authority, endpoint, worker, schemaFence, plan, nativeMemory, finalStorage, Duration.ofMinutes(10));
    }

    static Original original(IndexQualificationAuthority authority, String endpoint, Worker worker,
            java.util.function.Function<CatalogDescriptor, byte[]> schemaFence,
            io.substrait.proto.Plan plan, long nativeMemory,
            org.pangrova.coordinator.metadata.OrdinaryPublicationStorage finalStorage, Duration ownerLease)
            throws Exception {
        return original(authority, endpoint, worker, schemaFence, plan, nativeMemory, finalStorage, ownerLease, null);
    }

    static Original original(IndexQualificationAuthority authority, String endpoint, Worker worker,
            java.util.function.Function<CatalogDescriptor, byte[]> schemaFence,
            io.substrait.proto.Plan plan, long nativeMemory,
            org.pangrova.coordinator.metadata.OrdinaryPublicationStorage finalStorage, Duration ownerLease,
            org.pangrova.connector.api.metadata.NativeDatasetFileLimits limits) throws Exception {
        return original(authority, endpoint, worker, schemaFence, plan, nativeMemory, finalStorage, ownerLease, limits,
                List.of(new LanceColumn("id", PangrovaType.INTEGER, IntegerType.INSTANCE.getTypeSignature())));
    }

    static Original original(IndexQualificationAuthority authority, String endpoint, Worker worker,
            java.util.function.Function<CatalogDescriptor, byte[]> schemaFence,
            io.substrait.proto.Plan plan, long nativeMemory,
            org.pangrova.coordinator.metadata.OrdinaryPublicationStorage finalStorage, Duration ownerLease,
            org.pangrova.connector.api.metadata.NativeDatasetFileLimits limits, List<LanceColumn> columns)
            throws Exception {
        return original(authority, endpoint, worker, schemaFence, plan, nativeMemory, finalStorage, ownerLease, limits,
                columns, StorageType.OSS);
    }

    static Original original(IndexQualificationAuthority authority, String endpoint, Worker worker,
            java.util.function.Function<CatalogDescriptor, byte[]> schemaFence,
            io.substrait.proto.Plan plan, long nativeMemory,
            org.pangrova.coordinator.metadata.OrdinaryPublicationStorage finalStorage, Duration ownerLease,
            org.pangrova.connector.api.metadata.NativeDatasetFileLimits limits, List<LanceColumn> columns,
            StorageType provider) throws Exception {
        return original(authority, endpoint, worker, schemaFence, plan, nativeMemory, finalStorage, ownerLease, limits,
                columns, provider, FixtureActor.DEFAULT);
    }

    static Original original(IndexQualificationAuthority authority, String endpoint, Worker worker,
            java.util.function.Function<CatalogDescriptor, byte[]> schemaFence,
            io.substrait.proto.Plan plan, long nativeMemory,
            org.pangrova.coordinator.metadata.OrdinaryPublicationStorage finalStorage, Duration ownerLease,
            org.pangrova.connector.api.metadata.NativeDatasetFileLimits limits, List<LanceColumn> columns,
            StorageType provider, FixtureActor actor) throws Exception {
        String warehouse = provider == StorageType.S3 ? "s3://bucket/warehouse" : WAREHOUSE;
        String prefix = "native.storage." + provider.name().toLowerCase(java.util.Locale.ROOT) + ".";
        var properties = new java.util.HashMap<String, String>(Map.of(
                "warehouse", warehouse, prefix + "endpoint", endpoint,
                prefix + "region", provider == StorageType.S3 ? "us-east-1" : "cn-hangzhou",
                prefix + "path-style-access", "true", prefix + "tls-enabled", "true",
                prefix + "access-key", "fixture", prefix + "secret-key", "fixture"));
        if (provider == StorageType.OSS) properties.put(prefix + "sse-type", "AES256");
        var descriptor = authority.ordinary().deploy(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance",
                CatalogState.ACTIVE, properties, "", Set.of(actor.tenant())));
        String execution = UUID.randomUUID().toString();
        var owner = authority.acquire(execution, ownerLease);
        var catalog = authority.select(owner);
        var deployment = catalog.deployment();
        assertThat(deployment.catalog()).isEqualTo(descriptor.name());
        assertThat(deployment.incarnation()).isEqualTo(descriptor.incarnationId());
        byte[] expectedFence = schemaFence.apply(descriptor);
        // The style-only placeholder carries the exact format-owned definition; the real authenticated
        // Meta SQL CREATE admission selects its own physical table identity and commits the declaration.
        var planned = new LanceTableHandle("lake", actor.tenant(), TABLE, UUID.randomUUID().toString(),
                warehouse + "/" + UUID.randomUUID() + ".lance", columns, Map.of(), expectedFence, 0, 1, 0);
        var empty = new LanceOutputHandle(planned, new NativeWriteAllocation(planned.datasetUri(),
                NativeWriteOperation.CREATE, 0, planned.schemaFence(), UUID.randomUUID().toString(),
                "_pangrova/write-staging/original", UUID.randomUUID().toString(),
                columns.stream().map(LanceColumn::name).toList()), "INSERT", null, null, null, limits)
                .nativeDatasetFileSource().orElseThrow();
        if (empty.version() != 0 || empty.rows() != 0 || empty.revision() != 1 || empty.generation() != 1) {
            throw new IllegalArgumentException("Fixture only installs an unpublished original definition");
        }
        var declared = authority.ordinary().define(owner, deployment, empty);
        if (!declared.key().equals(empty.key()) || declared.version() != 0 || declared.rows() != 0
                || declared.revision() != 1 || declared.generation() != 1
                || !java.util.Arrays.equals(declared.schemaSha256(), expectedFence)
                || !declared.datasetUri().endsWith("/" + declared.tableId() + ".lance")) {
            throw new IllegalStateException("Authenticated Meta SQL CREATE returned another Lance declaration");
        }
        var base = new LanceTableHandle("lake", actor.tenant(), TABLE, declared.tableId(), declared.datasetUri(),
                columns, Map.of(), declared.schemaSha256(), 0, 1, 0);
        var output = new LanceOutputHandle(base, new NativeWriteAllocation(declared.datasetUri(),
                NativeWriteOperation.CREATE, 0, base.schemaFence(), UUID.randomUUID().toString(),
                "_pangrova/write-staging/original", UUID.randomUUID().toString(),
                columns.stream().map(LanceColumn::name).toList()), "INSERT", null, null, null, limits);
        var roundtrip = output.nativeDatasetFileSource().orElseThrow();
        if (!roundtrip.key().equals(declared.key()) || !roundtrip.tableId().equals(declared.tableId())
                || !roundtrip.datasetUri().equals(declared.datasetUri())
                || !java.util.Arrays.equals(roundtrip.schemaSha256(), declared.schemaSha256())
                || !java.util.Arrays.equals(roundtrip.payload(), declared.payload())) {
            throw new IllegalStateException("Declared Lance state differs from the original format encoding");
        }
        return issueOriginal(authority, descriptor, deployment, catalog, output, owner, worker, plan, nativeMemory, endpoint,
                finalStorage == null ? null : finalStorage::transfer, actor);
    }

    @FunctionalInterface
    interface FinalMetadataTransfer {
        void transfer(CatalogDescriptor catalog, org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Session owner,
                org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Candidate candidate) throws java.io.IOException;
    }

    /** A new genuine issue/owner over the same durable accepted ordinary table. */
    static Original appendOriginal(IndexQualificationAuthority authority, Original prior,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted, Worker worker,
            io.substrait.proto.Plan plan, long nativeMemory,
            org.pangrova.coordinator.metadata.OrdinaryPublicationStorage finalStorage) throws Exception {
        return appendOriginalWithTransfer(authority, prior, accepted, worker, plan, nativeMemory, finalStorage::transfer);
    }

    static Original appendOriginalWithTransfer(IndexQualificationAuthority authority, Original prior,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted, Worker worker,
            io.substrait.proto.Plan plan, long nativeMemory, FinalMetadataTransfer finalTransfer) throws Exception {
        if (!prior.worker().equals(worker)) throw new IllegalArgumentException("Original Worker process differs");
        var descriptor = prior.descriptor();
        var deployment = prior.catalog().deployment();
        var execution = UUID.randomUUID().toString();
        var owner = authority.acquire(execution, Duration.ofMinutes(10));
        var catalog = authority.select(owner);
        assertThat(catalog.deployment()).isEqualTo(deployment);
        var previous = prior.output().table();
        var current = previous.datasetUri().startsWith("oss://")
                ? OrdinaryPublicationAcceptanceProbe.reopenCurrentOss(catalog, previous, accepted).table()
                : catalog.load(prior.task().source().key()).orElseThrow();
        var reopened = ((LanceOrdinaryFileAuthority) catalog).reopenOrdinaryAppendBase(current);
        var binding = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor);
        assertThat(org.pangrova.protocol.source.SourceSnapshotCodec.encode(reopened.snapshot().reference(), binding))
                .isEqualTo(org.pangrova.protocol.source.SourceSnapshotCodec.encode(accepted, binding));
        var base = new LanceTableHandle(previous.catalog(), previous.tenantId(), previous.table(), previous.tableId(),
                previous.datasetUri(), previous.columns(), previous.properties(), current.schemaSha256(),
                current.version(), current.revision(), current.rows());
        String writeId = UUID.randomUUID().toString();
        var output = new LanceOutputHandle(base, new NativeWriteAllocation(base.datasetUri(), NativeWriteOperation.APPEND,
                base.version(), base.schemaFence(), writeId, "_pangrova/write-staging/" + writeId,
                UUID.randomUUID().toString(), base.columns().stream().map(LanceColumn::name).toList()),
                "INSERT", reopened.snapshot().reference(), null,
                reopened.manifest().revision(), prior.output().ordinaryLimits());
        assertThat(output.nativeDatasetFileSource().orElseThrow().payload()).containsExactly(current.payload());
        var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(base.datasetUri());
        String endpointKey = "native.storage." + provider.name().toLowerCase(java.util.Locale.ROOT) + ".endpoint";
        return issueOriginal(authority, descriptor, deployment, catalog, output, owner, worker, plan, nativeMemory,
                descriptor.properties().get(endpointKey), finalTransfer, prior.actor());
    }

    private static Original issueOriginal(IndexQualificationAuthority authority, CatalogDescriptor descriptor,
            SourceCatalogDeployment deployment, ManagedSourceCatalog catalog, LanceOutputHandle output,
            ExecutionAnchor owner, Worker worker, io.substrait.proto.Plan plan, long nativeMemory, String endpoint,
            FinalMetadataTransfer finalTransfer, FixtureActor actor) throws Exception {
        String execution = owner.executionId();
        String root = output.table().datasetUri();
        var logical = ConnectorWriteBindingFactory.create(new ConnectorCatalogHandle(descriptor, codecConnector()),
                output);
        var columns = output.table().columns().stream()
                .map(OrdinaryPublicationAcceptanceProbe::exactColumn).toList();
        var declaration = WriteDeclarationSnapshot.capture(TARGET, new ConnectorTableMetadata(TABLE,
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of()),
                new byte[0], false);
        var authorization = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(TARGET, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var tracker = new NativeWriteCommitTracker();
        var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext(actor.principal(), "lake", "db",
                "UTC", null, Map.of(), actor.tenant(), null, execution));
        tracker.registerWriteContext(execution, "lake", output, session, logical.toByteArray(), authorization,
                new WriteAllocationIntent("INSERT", Map.of()), null, null);
        var task = task(logical, owner, worker, plan.toByteString(), nativeMemory, actor);
        var original = tracker.originalOrdinaryFile(task);
        assertThat(authority.registry().getWorker(worker.id()).orElseThrow().registrationIdentity())
                .isEqualTo(worker.registration());
        LanceOrdinaryFileAuthority.Issued.require(original);
        authority.ordinary().issue(owner, task, original);
        var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(root);
        String region = provider == StorageType.S3 ? "us-east-1" : "cn-hangzhou";
        var options = provider == StorageType.S3 ? Map.of("path-style-access", "true")
                : Map.of("path-style-access", "true", "sse-type", "AES256");
        var location = ObjectLocation.forRoot(
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                provider, root, endpoint, region, Map.of("access-key-id", "fixture",
                        "secret-access-key", "fixture"), options);
        java.util.function.Function<String, SubmitTaskRequest> tasks = id -> id.equals(task.getAttempt().getTaskId())
                ? SubmitTaskRequest.from(task) : null;
        java.util.function.Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> sources = requested -> {
            if (!deployment.equals(requested)) throw new IllegalArgumentException("Different deployment");
            return (LanceOrdinaryFileAuthority) catalog;
        };
        var exchange = new OrdinaryFileCustodyExchange(tasks, tracker, sources, (attempt, candidate) -> {
            if (finalTransfer == null) throw new IllegalStateException("No original final fixture owner");
            finalTransfer.transfer(descriptor, attempt, candidate);
        }, authority.ordinary()::retain);
        return new Original(descriptor, output, catalog, original, location, exchange, worker, actor);
    }

    private static Connector codecConnector() {
        return new Connector() {
            @Override public ConnectorMetadata getMetadata(ConnectorSession session) {
                throw new UnsupportedOperationException("Only actual output handle codec is used");
            }
            @Override public ConnectorSplitManager getSplitManager() { throw new UnsupportedOperationException(); }
            @Override public ConnectorPageSourceProvider getPageSourceProvider() {
                throw new UnsupportedOperationException();
            }
            @Override public ConnectorOutputHandleCodec getOutputHandleCodec() { return new LanceOutputHandleCodec(); }
        };
    }

    private static TaskRequest task(WriteOutputBinding original, ExecutionAnchor owner, Worker worker,
            com.google.protobuf.ByteString plan, long nativeMemory, FixtureActor actor) {
        var id = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId("ordinary-task-" + owner.executionId())
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(owner.fencingToken())
                .setWorkerExecutionIdentity(worker.identity())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()));
        return NativeWriteBinder.bindAttempt(TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setDeadlineEpochMs(owner.expiresAt().minusSeconds(1).toEpochMilli()).setAttempt(id)
                .setTaskKind(TaskKind.TASK_KIND_WRITE).setSubstraitPlan(plan)
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan))
                .setSecurity(SecurityContext.newBuilder().setTenantId(actor.tenant()).setPrincipal(actor.principal()))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("original-ordinary").setCpuSlots(1)
                        .setNativeMemoryBytes(nativeMemory).setSpillBytes(64 * MIB)
                        .setObjectStoreReadBytes(Math.addExact(65 * MIB,
                                original.getLance().getOrdinaryFile().getBaseManifest().getRevision().getSizeBytes()))
                        .setObjectStoreWriteBytes(65 * MIB))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                        .setTargetTable(TARGET.toString()).setWriteMode("INSERT")
                        .setFileFormat(org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_LANCE)
                        .setOutputBinding(original))).build());
    }

    private static String digest(Path path) throws Exception {
        var hash = Sha256Digests.sha256();
        try (var body = Files.newInputStream(path)) {
            byte[] window = new byte[4096];
            for (int count; (count = body.read(window)) != -1;) hash.update(window, 0, count);
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    private static void verifyLedger(Original original, LanceOrdinaryFileAuthority.Slot slot) {
        var reopened = original.files().openOrdinaryFile(original.task());
        var retained = reopened.retained(slot.output());
        assertThat(retained.state()).isEqualTo(CatalogWriteObjectState.VERIFIED);
        assertThat(retained.slot()).isEqualTo(slot);
        assertThat(retained.revision().orElseThrow()).isEqualTo(reopened.acknowledged(slot));
    }
}
