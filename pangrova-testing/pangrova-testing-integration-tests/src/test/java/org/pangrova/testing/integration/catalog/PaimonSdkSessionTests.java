package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.common.file.ExactObjectRevision;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.paimon.PaimonCatalogAppendSession;
import org.pangrova.connector.paimon.PaimonCatalogSystemTables;
import org.pangrova.connector.paimon.PaimonRetainedFileScan;
import org.pangrova.connector.paimon.PaimonSnapshotCommitPolicy;
import org.pangrova.connector.paimon.enums.PaimonSystemTableView;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Real SDK, provider wire and historical file reads. SQL publication is exercised on the Meta host. */
final class PaimonSdkSessionTests {
    private static final PaimonCatalogAppendSession.Limits LIMITS = new PaimonCatalogAppendSession.Limits(
            16 * 1024 * 1024, 128 * 1024 * 1024, 32 * 1024 * 1024, 64, 256, 256, 512 * 1024);

    private PaimonSdkSessionTests() {}

    record PublishedObject(ExactObjectRevision revision, String sha256) {}

    static void exerciseProvider(String provider) throws Exception {
        var scratch = Files.createTempDirectory("paimon-session-proof-");
        try {
            verify(provider, Files.createDirectory(scratch.resolve("qualified")));
        } finally {
            try (var tree = Files.walk(scratch)) {
                for (var path : tree.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            }
        }
    }

    private static void verify(String provider, Path scratch) throws Exception {
        var type = "s3".equals(provider) ? StorageType.S3 : StorageType.OSS;
        var objects = new PaimonSdkObjectStoreFixture(type, Files.createDirectory(scratch.resolve("objects")));
        try (var meta = new org.pangrova.server.coordinator.bootstrap.MetaFileFixture(scratch)) {
            int port;
            try (var socket = new java.net.ServerSocket(0)) { port = socket.getLocalPort(); }
            meta.startControlPlane(port);
            verify(provider, scratch, objects, "https://fixture.invalid", "region", Optional.of(meta));
        }
    }

    static List<PublishedObject> exerciseOfficialProvider(Path scratch, PaimonSdkStorageProbe storage,
            String endpoint, String region) throws Exception {
        return verify(storage.storageType().name().toLowerCase(java.util.Locale.ROOT),
                Files.createDirectory(scratch.resolve("historical")), storage, endpoint, region, Optional.empty());
    }

    private static List<PublishedObject> verify(String provider, Path scratch,
            PaimonSdkStorageProbe objects, String endpoint, String region,
            Optional<org.pangrova.server.coordinator.bootstrap.MetaFileFixture> meta) throws Exception {
        String warehouse = provider + "://session-test/wh";
        String uri = warehouse + "/db/docs";
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                objects.storageType(), uri, endpoint, region,
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
        var drafts = Files.createDirectory(scratch.resolve("drafts"));
        var schema = schema(scratch);
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", warehouse), "", Set.of("tenant-a"));
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
        var root = new PaimonRetainedPublication.Root(deployment, "tenant-a", UUID.randomUUID(), "main", "db", "docs",
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri), schema.id(),
                PaimonTableIdentity.schemaFingerprint(schema));
        var original = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                root.scope().namespaceId(), UUID.randomUUID(), 0);
        var first = append(Optional.empty(), root, original, schema, location, objects, drafts, 101L, false);
        objects.replaceCurrent(location);
        int priorPuts = objects.puts();
        var secondHead = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                root.scope().namespaceId(), first.revision(), first.snapshot());
        var callerOptions = new java.util.HashMap<>(schema.options());
        callerOptions.put("file.format", "orc");
        var fieldIdenticalButWrongOptions = schema.copy(callerOptions);
        var second = append(Optional.of(first), root, secondHead, fieldIdenticalButWrongOptions,
                location, objects, drafts, 202L, true);
        assertThat(second.snapshot()).isEqualTo(2);
        assertThat(objects.puts()).isGreaterThan(priorPuts);
        assertThat(objects.ranges()).isPositive();
        objects.replaceCurrent(location);
        // Another small file in an existing partition exercises multiple physical
        // files from one SDK split group. All generations still use immutable objects.
        var thirdHead = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                root.scope().namespaceId(), second.revision(), second.snapshot());
        var third = append(Optional.of(second), root, thirdHead, schema, location, objects, drafts, 303L, false);
        assertThat(third.snapshot()).isEqualTo(3);
        objects.replaceCurrent(location);
        var declaration = new SourceCatalogDeclaration(deployment, descriptor.provider(), descriptor.properties(),
                descriptor.allowedTenants());
        if (meta.isPresent()) {
            for (var image : List.of(first, second, third)) {
                PaimonSdkRetainedWorkerReads.verify(meta.get(), image, declaration, objects, location);
            }
        }
        var historical = scan(first, fieldIdenticalButWrongOptions, location, objects,
                Optional.empty(), declaration);
        assertThat(historical.rows()).containsExactly(101L);
        var later = scan(second, fieldIdenticalButWrongOptions, location, objects,
                Optional.of(historical.splits().get(0)), declaration);
        assertThat(later.rows()).containsExactlyInAnyOrder(101L, 202L);
        var latest = scan(third, schema, location, objects, Optional.of(later.splits().get(0)), declaration);
        assertThat(latest.rows()).containsExactlyInAnyOrder(101L, 202L, 303L);
        assertThat(latest.splits()).hasSize(3);
        assertThat(latest.splits().stream().map(PaimonRetainedFileScan.Split::id)).doesNotContainAnyElementsOf(
                later.splits().stream().map(PaimonRetainedFileScan.Split::id).toList());
        try (var remaining = Files.list(drafts)) {
            assertThat(remaining).isEmpty();
        }
        return java.util.stream.Stream.of(first, second, third).flatMap(image -> image.writes().stream()).toList();
    }

    private static TableSchema schema(Path scratch) throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(),
                new org.apache.paimon.fs.Path(scratch.resolve("schema").toString()))) {
            catalog.createDatabase("db", true);
            var identifier = Identifier.create("db", "docs");
            catalog.createTable(identifier, Schema.newBuilder().column("id", DataTypes.BIGINT()).column("region", DataTypes.STRING())
                    .partitionKeys("region").option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000").build(), false);
            var table = (FileStoreTable) catalog.getTable(identifier);
            return table.schemaManager().schema(table.schema().id());
        }
    }

    private static PaimonSdkCapture.Image append(Optional<PaimonSdkCapture.Image> previous,
            PaimonRetainedPublication.Root root, PaimonSnapshotCommitPolicy.Head parent, TableSchema schema,
            ObjectLocation location, PaimonSdkStorageProbe objects, Path drafts, long value, boolean loseReply)
            throws Exception {
        var fingerprint = Sha256Digests.sha256Hex(
                "provider-append:" + root.tableUuid() + ":" + parent.revision() + ":" + value);
        var plan = new PaimonStagedObject.Plan(root, parent.revision(), parent.snapshotId(), fingerprint);
        var capture = new PaimonSdkCapture(plan, previous);
        var port = new PaimonAppendAuthority(capture, capture, capture);
        var originalParent = port.parent().load(plan);
        try (var http = new PaimonCatalogWireHarness(capture)) {
            if (parent.snapshotId() == 0) {
                int priorPuts = objects.puts();
                assertThatThrownBy(() -> PaimonCatalogAppendSession.append(plan, schema,
                        List.<InternalRow>of().iterator(), port, alternateProfile(location, root.scope().tableRoot()),
                        () -> { throw new AssertionError("Unqualified profile must not open storage"); },
                        drafts, LIMITS, () -> { throw new AssertionError("Unqualified profile must not open SDK HTTP"); }))
                        .hasMessageContaining("canonical Paimon retained publication profile");
                assertThat(capture.restore()).isEmpty();
                assertThat(objects.puts()).isEqualTo(priorPuts);
            }
            if (parent.snapshotId() == 0 && objects.storageType() == StorageType.OSS) {
                int putsBefore = objects.puts();
                var before = capture.reservations();
                assertThat(before).isZero();
                assertThatThrownBy(() -> PaimonCatalogAppendSession.append(plan, schema,
                        List.<InternalRow>of(GenericRow.of(value, BinaryString.fromString("west"))).iterator(),
                        port, location, () -> org.pangrova.testing.testkit.file.ReadOnlyObjectStoreAccessor.provider(
                                objects.provider()), drafts, LIMITS, () -> http.transport(root.tableUuid())))
                        .hasStackTraceContaining("Reservation-addressed PUT target validation is unavailable");
                assertThat(capture.reservations()).isEqualTo(before);
                assertThat(objects.puts()).isEqualTo(putsBefore);
                assertThat(capture.restore()).isEmpty();
            }
            if (loseReply) http.loseNextAcceptedReply();
            try {
                PaimonCatalogAppendSession.append(plan, schema, List.<InternalRow>of(GenericRow.of(value, BinaryString.fromString(value == 101L ? "west" : "east"))).iterator(),
                        port, location, objects::provider, drafts, LIMITS, () -> http.transport(root.tableUuid()));
            } catch (Exception response) {
                if (!loseReply || !http.replyLost()) throw response;
            }
            assertThat(http.replyLost()).isEqualTo(loseReply);
            var frozen = capture.restore().orElseThrow();
            int puts = objects.puts();
            int ranges = objects.ranges();
            assertThat(PaimonCatalogAppendSession.retry(plan, originalParent, port.preparations(), LIMITS, () -> http.transport(root.tableUuid())))
                    .isTrue();
            assertThatThrownBy(() -> PaimonCatalogAppendSession.append(plan, schema,
                    List.<InternalRow>of(GenericRow.of(-1L, BinaryString.fromString("foreign"))).iterator(), port, location, objects::provider,
                    drafts, LIMITS, () -> http.transport(root.tableUuid()))).hasMessageContaining("sealed prepare");
            assertThat(objects.puts()).isEqualTo(puts);
            assertThat(objects.ranges()).isEqualTo(ranges);
            assertThat(capture.restore().orElseThrow().requestWire())
                    .containsExactly(frozen.requestWire());
        }
        return capture.image();
    }

    private record ScanProof(List<Long> rows, List<PaimonRetainedFileScan.Split> splits) {
        ScanProof {
            rows = List.copyOf(rows);
            splits = List.copyOf(splits);
        }
    }

    private static ScanProof scan(PaimonSdkCapture.Image image,
            TableSchema schema, ObjectLocation location, PaimonSdkStorageProbe storage,
            Optional<PaimonRetainedFileScan.Split> foreign, SourceCatalogDeclaration declaration) throws Exception {
        var accepted = image.request();
        var members = image.members();
        Consumer<PaimonRetainedPublication> identity = proof -> assertThat(proof).isEqualTo(accepted.accepted());
        verifyUnavailableDataBeforeDelivery(accepted, members, schema, location, storage, identity);
        var result = new ArrayList<Long>();
        PaimonCatalogAppendSession.read(accepted, members.iterator(), schema, location, storage::provider,
                row -> result.add(row.getLong(0)));
        verifySystemViews(accepted, members, location, storage, result.size());
        return new ScanProof(result, verifyFileSplits(accepted, members, location, storage, result, foreign,
                declaration, identity));
    }

    private static List<PaimonRetainedFileScan.Split> verifyFileSplits(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store,
            List<Long> expected, Optional<PaimonRetainedFileScan.Split> foreign, SourceCatalogDeclaration declaration,
            Consumer<PaimonRetainedPublication> requireOwner) throws Exception {
        List<PaimonRetainedFileScan.Split> first;
        org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection;
        List<DataSplit> nativeDescriptors;
        var read = new ArrayList<Long>();
        var firstFile = new ArrayList<Long>();
        // A single validated session is reused across files; checkpoint only a completed file.
        var foreignLocation = alternateProfile(location, accepted.accepted().root().scope().tableRoot());
        assertThatThrownBy(() -> PaimonRetainedFileScan.open(accepted, members.iterator(), foreignLocation,
                () -> { throw new AssertionError("Unqualified profile must not open storage"); },
                ignored -> { throw new AssertionError("Unqualified profile must not borrow an owner"); }))
                .hasMessageContaining("canonical Paimon retained publication profile");
        var reader = PaimonRetainedFileScan.open(accepted, members.iterator(), location, store::provider, requireOwner);
        try (reader) {
            first = reader.splits();
            assertThat(first.stream().mapToLong(PaimonRetainedFileScan.Split::rows).sum()).isEqualTo(expected.size());
            assertThat(first.stream().map(PaimonRetainedFileScan.Split::id)).doesNotHaveDuplicates();
            assertThat(first).isNotEmpty();
            nativeDescriptors = verifyNativeDescriptors(reader, accepted, members, declaration, store, location);
            selection = reader.readSelection();
            assertThat(selection.snapshotId().orElseThrow()).isEqualTo(accepted.accepted().snapshot());
            assertThat(selection.sourceIdentity()).isEqualTo(accepted.accepted().reference().readIdentity());
            reader.read(first.get(0), row -> {
                assertThat(DataSplitProtoCodec.stringPartitionValues(nativeDescriptors.get(0)))
                        .containsEntry("region", row.getString(1).toString());
                firstFile.add(row.getLong(0));
            });
            assertThat(firstFile.size()).isEqualTo(first.get(0).rows());
        }
        assertThatThrownBy(reader::splits).hasMessageContaining("closed");
        assertThatThrownBy(reader::readSelection).hasMessageContaining("closed");
        assertThatThrownBy(() -> reader.nativeSplit(first.get(0), declaration)).hasMessageContaining("closed");
        read.addAll(firstFile);
        // Reopen after process-local state is discarded. The old completed split's identity remains stable.
        try (var reopened = PaimonRetainedFileScan.open(
                accepted, members.iterator(), location, store::provider, requireOwner)) {
            assertThat(reopened.splits()).containsExactlyElementsOf(first);
            assertThat(reopened.readSelection()).isEqualTo(selection);
            assertThat(first.stream().map(split -> reopened.nativeSplit(split, declaration)).toList())
                    .containsExactlyElementsOf(nativeDescriptors);
            for (int i = 1; i < first.size(); i++) {
                var split = first.get(i);
                var fileRows = new ArrayList<Long>();
                var descriptor = reopened.nativeSplit(split, declaration);
                reopened.read(split, row -> {
                    assertThat(DataSplitProtoCodec.stringPartitionValues(descriptor))
                            .containsEntry("region", row.getString(1).toString());
                    fileRows.add(row.getLong(0));
                });
                assertThat(fileRows.size()).isEqualTo(split.rows());
                read.addAll(fileRows);
            }
            assertThat(read).containsExactlyInAnyOrderElementsOf(expected);
            var repeat = new ArrayList<Long>();
            reopened.read(first.get(0), row -> repeat.add(row.getLong(0)));
            assertThat(repeat).containsExactlyElementsOf(firstFile);
            var wrong = new PaimonRetainedFileScan.Split("0".repeat(64), 1);
            assertThatThrownBy(() -> reopened.read(wrong, row -> { throw new AssertionError("Unexpected row"); }))
                    .hasMessageContaining("not in this accepted");
            var split = first.get(0);
            var wrongCount = new PaimonRetainedFileScan.Split(split.id(), split.rows() + 1);
            assertThatThrownBy(() -> reopened.read(wrongCount, row -> { throw new AssertionError("Unexpected row"); }))
                    .hasMessageContaining("not in this accepted");
            if (foreign.isPresent()) {
                assertThatThrownBy(() -> reopened.nativeSplit(foreign.orElseThrow(), declaration))
                        .hasMessageContaining("not in this accepted");
                assertThatThrownBy(() -> reopened.read(foreign.orElseThrow(), row -> {
                    throw new AssertionError("Unexpected row");
                })).hasMessageContaining("not in this accepted");
            }
            // A callback failure does not complete the file or hide an open reader.
            assertThatThrownBy(() -> reopened.read(split, row -> { throw new IllegalStateException("consumer stopped"); }))
                    .hasMessageContaining("consumer stopped");
            var retry = new ArrayList<Long>();
            reopened.read(split, row -> retry.add(row.getLong(0)));
            assertThat(retry).containsExactlyElementsOf(firstFile);
        }
        var incomplete = new ArrayList<>(members);
        incomplete.remove(0);
        assertThatThrownBy(() -> PaimonRetainedFileScan.open(
                accepted, incomplete.iterator(), location, store::provider, requireOwner))
                .isInstanceOf(IllegalArgumentException.class);
        verifyFailedClose(accepted, members, location, store, requireOwner);
        verifyRevokedOpen(accepted, members, location, store);
        verifyRevokedReader(accepted, members, location, store, declaration);
        verifyRevokedCompletion(accepted, members, location, store);
        return first;
    }

    private static ObjectLocation alternateProfile(ObjectLocation location, String root) {
        var profile = location.profile();
        return ObjectLocation.forRoot("unqualified-retained-profile", profile.type(), root, profile.endpoint(),
                profile.region(), profile.credentials(), profile.options());
    }

    private static final class LeaseProbe implements Consumer<PaimonRetainedPublication> {
        private final PaimonRetainedPublication expected;
        private boolean closed;

        LeaseProbe(PaimonRetainedPublication expected) { this.expected = expected; }
        void revoke() { closed = true; }

        @Override public void accept(PaimonRetainedPublication actual) {
            assertThat(actual).isEqualTo(expected);
            if (closed) throw new SecurityException("SDK lease terminally revoked");
        }
    }

    private static void verifyRevokedOpen(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store) throws Exception {
        var publication = accepted.accepted();
        var probe = new LeaseProbe(publication);
        var checks = new AtomicInteger();
        var closes = new AtomicInteger();
        try {
            assertThatThrownBy(() -> {
                try (var ignored = PaimonRetainedFileScan.open(accepted, members.iterator(), location, () -> {
                    var underlying = store.provider();
                    return new ObjectStoreAccessorProvider() {
                        @Override public StorageType storageType() { return underlying.storageType(); }
                        @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
                            return underlying.accessor(profile);
                        }
                        @Override public void close() {
                            underlying.close();
                            closes.incrementAndGet();
                        }
                    };
                }, proof -> {
                    if (checks.incrementAndGet() == 2) probe.revoke();
                    probe.accept(proof);
                })) {
                    throw new AssertionError("Owner lost while planning must not return a reader");
                }
            }).hasMessageContaining("terminally revoked");
            assertThat(checks).hasValue(2);
            assertThat(closes).hasValue(1);
        } finally {
            probe.revoke();
        }
    }

    private static void verifyRevokedReader(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store,
            SourceCatalogDeclaration declaration) throws Exception {
        var publication = accepted.accepted();
        var probe = new LeaseProbe(publication);
        Consumer<PaimonRetainedPublication> requireOwner = probe;
        try (var reader = PaimonRetainedFileScan.open(
                accepted, members.iterator(), location, store::provider, requireOwner)) {
            var selected = reader.splits().get(0);
            reader.readSelection();
            probe.revoke();
            int before = store.ranges();
            assertThatThrownBy(reader::readSelection).hasMessageContaining("terminally revoked");
            assertThatThrownBy(reader::splits).hasMessageContaining("terminally revoked");
            assertThatThrownBy(() -> reader.nativeSplit(selected, declaration)).hasMessageContaining("terminally revoked");
            assertThatThrownBy(() -> reader.nativeCandidate(selected, declaration)).hasMessageContaining("terminally revoked");
            assertThatThrownBy(() -> reader.read(selected, row -> {
                throw new AssertionError("Revoked owner must not start another read");
            })).hasMessageContaining("terminally revoked");
            assertThat(store.ranges()).isEqualTo(before);
        } finally {
            probe.revoke();
        }
        assertThatThrownBy(() -> {
            try (var ignored = PaimonRetainedFileScan.open(accepted, members.iterator(), location, () -> {
                throw new AssertionError("Revoked owner must not open storage");
            }, requireOwner)) {
                throw new AssertionError("Revoked owner admitted reader");
            }
        }).hasMessageContaining("terminally revoked");
    }

    private static void verifyRevokedCompletion(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store) throws Exception {
        var publication = accepted.accepted();
        var probe = new LeaseProbe(publication);
        var observed = new AtomicBoolean();
        try (var reader = PaimonRetainedFileScan.open(accepted, members.iterator(), location, store::provider,
                probe)) {
            var selected = reader.splits().get(0);
            // An in-flight callback can have effects. Owner loss cannot report completed-file progress.
            assertThatThrownBy(() -> reader.read(selected, row -> {
                if (observed.compareAndSet(false, true)) probe.revoke();
            })).hasMessageContaining("terminally revoked");
            assertThat(observed).isTrue();
            assertThatThrownBy(reader::splits).hasMessageContaining("terminally revoked");
        } finally {
            probe.revoke();
        }
    }

    private static List<DataSplit> verifyNativeDescriptors(PaimonRetainedFileScan reader,
            PaimonAcceptedRequest accepted, List<CatalogObjectMembership.Receipt> members,
            SourceCatalogDeclaration declaration, PaimonSdkStorageProbe store, ObjectLocation location)
            throws Exception {
        int before = store.ranges();
        var descriptors = reader.splits().stream().map(split -> reader.nativeSplit(split, declaration)).toList();
        assertThat(store.ranges()).as("Descriptor assembly must not read storage data").isEqualTo(before);
        var root = accepted.accepted().root();
        assertThat(descriptors.stream().map(DataSplit::getOpaqueLocation)).containsExactlyInAnyOrderElementsOf(
                members.stream().map(CatalogObjectMembership.Receipt::uri)
                        .filter(uri -> uri.endsWith(".parquet")).toList());
        for (int i = 0; i < descriptors.size(); i++) {
            var descriptor = descriptors.get(i);
            assertThat(descriptor.getSourceId()).isEqualTo("lake.db.docs");
            assertThat(descriptor.getSourceSnapshot()).isEqualTo(Long.toString(accepted.accepted().snapshot()));
            var revision = ExactSourceReadContract.require(descriptor);
            var member = members.stream().filter(row -> row.uri().equals(descriptor.getOpaqueLocation()))
                    .findFirst().orElseThrow();
            assertThat(revision).isEqualTo(location.exactRevision(
                    member.uri().substring(root.scope().tableRoot().length() + 1), member.version(), member.bytes()));
            var physical = descriptor.getFileDetail().getPhysicalFileScan();
            assertThat(physical.getFileSchemaId()).isEqualTo(root.schemaId());
            assertThat(physical.getPhysicalRows()).isEqualTo(reader.splits().get(i).rows());
            assertThat(DataSplitProtoCodec.requireStableSplitId(descriptor)).isEqualTo(descriptor.getSplitId());
            assertThat(DataSplit.parseFrom(descriptor.toByteArray())).isEqualTo(descriptor);
            // Independent exact SPI range oracle over actual historical Parquet; current keys were replaced.
            try (var provider = store.provider();
                    var input = provider.accessor(location.profile()).openRevisionRange(location, revision, 0, 4)) {
                assertThat(input.readAllBytes()).containsExactly((byte) 'P', (byte) 'A', (byte) 'R', (byte) '1');
            }
            assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(descriptor))
                    .hasMessageContaining("qualified version-aware Native reader");
        }
        var wrong = new SourceCatalogDeclaration(declaration.deployment(), declaration.provider(),
                Map.of("warehouse", root.scope().tableRoot() + "-other"), declaration.allowedTenants());
        assertThatThrownBy(() -> reader.nativeSplit(reader.splits().get(0), wrong))
                .hasMessageContaining("scoped warehouse");
        var denied = new SourceCatalogDeclaration(declaration.deployment(), declaration.provider(),
                declaration.properties(), Set.of("other"));
        assertThatThrownBy(() -> reader.nativeSplit(reader.splits().get(0), denied))
                .hasMessageContaining("retained catalog authority");
        return descriptors;
    }

    private static void verifyFailedClose(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, PaimonSdkStorageProbe store,
            Consumer<PaimonRetainedPublication> requireOwner) throws Exception {
        var reader = PaimonRetainedFileScan.open(accepted, members.iterator(), location, () -> {
            var underlying = store.provider();
            return new ObjectStoreAccessorProvider() {
                @Override public StorageType storageType() { return underlying.storageType(); }
                @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
                    return underlying.accessor(profile);
                }
                @Override public void close() {
                    underlying.close();
                    throw new IllegalStateException("fixture provider retirement failed");
                }
            };
        }, requireOwner);
        assertThatThrownBy(reader::close).hasMessageContaining("retirement failed");
        assertThatThrownBy(reader::close).hasMessageContaining("retirement failed");
        assertThatThrownBy(reader::splits).hasMessageContaining("closed");
    }

    private static void verifyUnavailableDataBeforeDelivery(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, TableSchema schema, ObjectLocation location,
            PaimonSdkStorageProbe storage, Consumer<PaimonRetainedPublication> requireOwner) throws Exception {
        var data = members.stream().filter(member -> member.uri().endsWith(".parquet")).toList();
        assertThat(data).isNotEmpty();
        String root = accepted.accepted().root().scope().tableRoot();
        // Try each real historical data file, including the second partition. The later current
        // version remains present. No consumer may see a row while any exact retained member is unavailable.
        for (var member : data) {
            var revision = location.exactRevision(member.uri().substring(root.length() + 1),
                    member.version(), member.bytes());
            try (var withdrawn = storage.withdrawRevision(location, revision)) {
                var delivered = new ArrayList<Long>();
                Throwable failure = catchThrowable(() -> PaimonCatalogAppendSession.read(accepted, members.iterator(), schema,
                        location, storage::provider, row -> delivered.add(row.getLong(0))));
                assertThat(delivered).as("Retained version must be available before any row delivery").isEmpty();
                assertThat(failure).isInstanceOf(java.io.IOException.class)
                        .hasMessageContaining("Retained Paimon object version is unavailable");
                assertThatThrownBy(() -> {
                    try (var ignored = PaimonRetainedFileScan.open(
                            accepted, members.iterator(), location, storage::provider, requireOwner)) {
                        throw new AssertionError("Incomplete exact publication must not yield split identities");
                    }
                }).isInstanceOf(java.io.IOException.class)
                        .hasMessageContaining("Retained Paimon object version is unavailable");
            }
        }
    }

    private static void verifySystemViews(PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            PaimonSdkStorageProbe storage, long expected) throws Exception {
        var incomplete = members.subList(1, members.size());
        assertThatThrownBy(() -> PaimonCatalogSystemTables.read(PaimonSystemTableView.FILES, accepted, incomplete.iterator(),
                location, storage::provider, row -> { throw new AssertionError("Unqualified partial row"); }))
                .hasMessageContaining("inventory count");
        var snapshots = new ArrayList<Long>();
        system(PaimonSystemTableView.SNAPSHOTS, accepted, members, location, storage, row -> {
            snapshots.add(row.getLong(field(PaimonSystemTableView.SNAPSHOTS, "snapshot_id")));
            assertThat(row.getLong(field(PaimonSystemTableView.SNAPSHOTS, "total_record_count"))).isEqualTo(expected);
            assertThat(row.getString(field(PaimonSystemTableView.SNAPSHOTS, "commit_kind")).toString()).isEqualTo("APPEND");
        });
        assertThat(snapshots).containsExactly(accepted.accepted().snapshot());
        var schemas = new ArrayList<Long>();
        system(PaimonSystemTableView.SCHEMAS, accepted, members, location, storage, row -> {
            schemas.add(row.getLong(field(PaimonSystemTableView.SCHEMAS, "schema_id")));
            assertThat(row.getString(field(PaimonSystemTableView.SCHEMAS, "fields")).toString()).contains("id");
        });
        assertThat(schemas).containsExactly(accepted.accepted().root().schemaId());
        var options = new java.util.HashMap<String, String>();
        system(PaimonSystemTableView.OPTIONS, accepted, members, location, storage, row -> options.put(
                row.getString(field(PaimonSystemTableView.OPTIONS, "key")).toString(),
                row.getString(field(PaimonSystemTableView.OPTIONS, "value")).toString()));
        assertThat(options).containsEntry("file.format", "parquet").doesNotContainKey("access-key-id");
        var files = new java.util.HashSet<String>();
        var records = new java.util.concurrent.atomic.AtomicLong();
        system(PaimonSystemTableView.FILES, accepted, members, location, storage, row -> {
            files.add(row.getString(field(PaimonSystemTableView.FILES, "file_path")).toString());
            records.addAndGet(row.getLong(field(PaimonSystemTableView.FILES, "record_count")));
        });
        assertThat(files).containsExactlyInAnyOrderElementsOf(members.stream().map(
                CatalogObjectMembership.Receipt::uri).filter(uri -> uri.endsWith(".parquet")).toList());
        assertThat(records).hasValue(expected);
        var manifests = new java.util.HashSet<String>();
        var adds = new java.util.concurrent.atomic.AtomicLong();
        system(PaimonSystemTableView.MANIFESTS, accepted, members, location, storage, row -> {
            manifests.add(row.getString(field(PaimonSystemTableView.MANIFESTS, "file_name")).toString());
            adds.addAndGet(row.getLong(field(PaimonSystemTableView.MANIFESTS, "num_added_files")));
            assertThat(row.getLong(field(PaimonSystemTableView.MANIFESTS, "num_deleted_files"))).isZero();
        });
        assertThat(manifests).isNotEmpty();
        assertThat(adds).hasValue(expected);
        var total = new java.util.concurrent.atomic.AtomicLong();
        var fileCount = new java.util.concurrent.atomic.AtomicLong();
        var regions = new java.util.HashSet<String>();
        system(PaimonSystemTableView.PARTITIONS, accepted, members, location, storage, row -> {
            String partition = row.getString(field(PaimonSystemTableView.PARTITIONS, "partition")).toString();
            assertThat(partition).matches(".*(west|east).*");
            regions.add(partition);
            total.addAndGet(row.getLong(field(PaimonSystemTableView.PARTITIONS, "record_count")));
            fileCount.addAndGet(row.getLong(field(PaimonSystemTableView.PARTITIONS, "file_count")));
        });
        assertThat(total).hasValue(expected);
        assertThat(fileCount).hasValue(expected);
        assertThat(regions).hasSize((int) Math.min(expected, 2));
    }

    private static int field(PaimonSystemTableView view, String name) {
        return PaimonCatalogSystemTables.rowType(view).getFieldIndex(name);
    }

    private static void system(PaimonSystemTableView view, PaimonAcceptedRequest accepted,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            PaimonSdkStorageProbe storage, java.util.function.Consumer<InternalRow> row) throws Exception {
        PaimonCatalogSystemTables.read(view, accepted, members.iterator(), location, storage::provider, row);
    }

}
