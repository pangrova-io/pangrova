package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import org.pangrova.filesystem.s3.object.ObjectStoreS3ClientPolicy;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceCompactionFinalTransferTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String INTENT = "a".repeat(64);
    private static final String ACCEPTED = "b".repeat(64);
    private static final UUID RUN = UUID.fromString("12345678-90ab-4cde-8f01-23456789abcd");
    private static final Instant TIME = Instant.parse("2026-12-13T06:00:00Z");
    private static final byte[] BYTES = {11, 12, 13, 14};

    @Test
    void realSdkReplaysOriginalVersionsAfterBothCurrentObjectsChange(@TempDir Path directory) throws Exception {
        String owner = "123456789012";
        try (var wire = new S3VersionedMultipartFixture(directory, "bucket", owner)) {
            var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                    wire.endpoint(), "us-east-1", Map.of(), Map.of("path-style-access", "true",
                            StorageProfile.EXPECTED_BUCKET_OWNER, owner, "sse-type", "AES256"));
            var reservation = reservation(location);
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture"));
            var builder = S3ClientRoutes.syncBuilder("us-east-1", URI.create(wire.endpoint()), true, credentials);
            ObjectStoreS3ClientPolicy.configure(builder);
            builder.httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(wire::trustManagers));
            try (var client = S3ClientRoutes.openSync(builder, location.profile())) {
                var manifest = originalThenOverwrite(client, location, reservation.manifestRelativePath(), owner);
                var transaction = originalThenOverwrite(client, location,
                        LanceCompactionAuthority.transactionRelativePath(reservation), owner);
                var rows = List.of(manifest, transaction);
                var slots = new LanceCompactionFinalTransfer.OriginalSlots(
                        LanceCompactionAuthority.FinalIdentity.from(reservation, TIME), session(rows), () -> rows);
                var consumed = new AtomicLong();
                int requestsBeforeReplay = wire.requests().size();
                var result = LanceCompactionFinalTransfer.transfer(slots,
                        S3ObjectStoreAccessor.forScopedClient(client, location.profile()), location, frozen(rows),
                        () -> {}, prospective(consumed::addAndGet));
                assertThat(result.manifest().revision()).isEqualTo(manifest.revision().orElseThrow());
                assertThat(result.transaction().revision()).isEqualTo(transaction.revision().orElseThrow());
                assertThat(consumed).hasValue(2L * BYTES.length);
                var replay = wire.requests().subList(requestsBeforeReplay, wire.requests().size());
                assertThat(replay).allSatisfy(call -> {
                    assertThat(call.method()).isIn("HEAD", "GET");
                    assertThat(call.query()).contains("versionId=");
                });
                assertThat(replay.stream().filter(call -> call.method().equals("GET")).count()).isEqualTo(2);
                assertThat(wire.observedSignedOwner()).isTrue();
            }
        }
    }

    private static MaintenanceStageObjectAuthority.Recorded originalThenOverwrite(S3Client client,
            ObjectLocation location, String relative, String owner) {
        var fixed = row(location, relative, CatalogWriteObjectState.ACKNOWLEDGED);
        String key = location.key(relative);
        var original = put(client, owner, key, BYTES);
        var successor = put(client, owner, key, new byte[] {21, 22, 23, 24});
        assertThat(original).isNotBlank().isNotEqualTo(successor);
        return new MaintenanceStageObjectAuthority.Recorded(fixed.slot(), fixed.state(),
                Optional.of(fixed.slot().target().acknowledged(original)));
    }

    private static String put(S3Client client, String owner, String key, byte[] bytes) {
        return client.putObject(request -> request.bucket("bucket").key(key).expectedBucketOwner(owner)
                        .serverSideEncryption(ServerSideEncryption.AES256), RequestBody.fromBytes(bytes)).versionId();
    }

    @Test
    void acknowledgedAndVerifiedReplayNeverOpenCandidateAndChargeEachExactRange() throws Exception {
        var location = location();
        var reservation = reservation(location);
        var rows = List.of(row(location, reservation.manifestRelativePath(), CatalogWriteObjectState.ACKNOWLEDGED),
                row(location, LanceCompactionAuthority.transactionRelativePath(reservation),
                        CatalogWriteObjectState.VERIFIED));
        var consumed = new AtomicLong();
        var slots = new LanceCompactionFinalTransfer.OriginalSlots(
                LanceCompactionAuthority.FinalIdentity.from(reservation, TIME), session(rows), () -> rows);
        var result = LanceCompactionFinalTransfer.transfer(slots, provider(location), location,
                frozen(rows), () -> {}, prospective(consumed::addAndGet));
        assertThat(result.manifest().revision()).isEqualTo(rows.get(0).revision().orElseThrow());
        assertThat(result.transaction().revision()).isEqualTo(rows.get(1).revision().orElseThrow());
        assertThat(consumed).hasValue(2L * BYTES.length);
    }

    @Test
    void originalBudgetIsSharedAcrossBothVersionedReceipts() {
        var location = location();
        var reservation = reservation(location);
        var rows = List.of(row(location, reservation.manifestRelativePath(), CatalogWriteObjectState.VERIFIED),
                row(location, LanceCompactionAuthority.transactionRelativePath(reservation),
                        CatalogWriteObjectState.VERIFIED));
        var consumed = new AtomicLong();
        var slots = new LanceCompactionFinalTransfer.OriginalSlots(
                LanceCompactionAuthority.FinalIdentity.from(reservation, TIME), session(rows), () -> rows);
        assertThatThrownBy(() -> LanceCompactionFinalTransfer.transfer(slots, provider(location), location,
                frozen(rows), () -> {}, prospective(length -> {
                    if (consumed.get() + length > BYTES.length) {
                        throw new IllegalStateException("Original retained range budget exhausted");
                    }
                    consumed.addAndGet(length);
                }))).hasMessageContaining("budget exhausted");
        assertThat(consumed).hasValue(BYTES.length);
    }

    @Test
    void mixedRosterRequiresTheOriginalCandidateBeforePreparingAnyRead() {
        var location = location();
        var reservation = reservation(location);
        var rows = List.of(row(location, reservation.manifestRelativePath(), CatalogWriteObjectState.RESERVED),
                row(location, LanceCompactionAuthority.transactionRelativePath(reservation),
                        CatalogWriteObjectState.ACKNOWLEDGED));
        var slots = new LanceCompactionFinalTransfer.OriginalSlots(
                LanceCompactionAuthority.FinalIdentity.from(reservation, TIME), session(rows), () -> rows);
        assertThatThrownBy(() -> LanceCompactionFinalTransfer.transfer(slots, provider(location), location,
                frozen(rows), () -> {},
                prospective(ignored -> { throw new AssertionError("Partial roster cannot be recovered"); })))
                .isInstanceOf(AssertionError.class).hasMessage("Replay cannot reserve output slots");
    }

    @Test
    void changedFrozenManifestDoesNotReadEitherOriginalVersion() {
        var location = location();
        var reservation = reservation(location);
        var rows = List.of(row(location, reservation.manifestRelativePath(), CatalogWriteObjectState.ACKNOWLEDGED),
                row(location, LanceCompactionAuthority.transactionRelativePath(reservation),
                        CatalogWriteObjectState.VERIFIED));
        var slots = new LanceCompactionFinalTransfer.OriginalSlots(
                LanceCompactionAuthority.FinalIdentity.from(reservation, TIME), session(rows), () -> rows);
        var changed = new LanceCompactionFinalTransfer.FrozenMetadata() {
            @Override public MaintenanceStageObjectAuthority.Output output(int ordinal) {
                var original = rows.get(ordinal).slot().output();
                return ordinal == 0
                        ? new MaintenanceStageObjectAuthority.Output(original.uri(), original.bytes(), ACCEPTED)
                        : original;
            }
            @Override public SeekableByteChannel open(int ordinal) {
                throw new AssertionError("A changed descriptor may not open a frozen body");
            }
        };
        assertThatThrownBy(() -> LanceCompactionFinalTransfer.transfer(slots, provider(location), location,
                changed, () -> {}, prospective(ignored -> {
                    throw new AssertionError("Neither original version should be read");
                }))).isInstanceOf(IllegalStateException.class).hasMessageContaining("was not retained");
    }

    @Test
    void ambiguousManifestBlocksAnyTransactionPutAndAllReads() {
        var location = location();
        var reservation = reservation(location);
        var rows = List.of(row(location, reservation.manifestRelativePath(), CatalogWriteObjectState.STARTED),
                row(location, LanceCompactionAuthority.transactionRelativePath(reservation),
                        CatalogWriteObjectState.RESERVED));
        var slots = new LanceCompactionFinalTransfer.OriginalSlots(
                LanceCompactionAuthority.FinalIdentity.from(reservation, TIME), session(rows), () -> rows);
        assertThatThrownBy(() -> LanceCompactionFinalTransfer.transfer(slots, provider(location), location,
                frozen(rows), () -> {}, prospective(ignored -> { throw new AssertionError("No read expected"); })))
                .hasMessageContaining("unknown");
    }

    @Test
    void onlyCompleteVerifiedProviderRangesJoinAndFailedRangesAbort() throws Exception {
        var location = location();
        var reservation = reservation(location);
        var rows = List.of(row(location, reservation.manifestRelativePath(), CatalogWriteObjectState.VERIFIED),
                row(location, LanceCompactionAuthority.transactionRelativePath(reservation),
                        CatalogWriteObjectState.VERIFIED));
        var slots = new LanceCompactionFinalTransfer.OriginalSlots(
                LanceCompactionAuthority.FinalIdentity.from(reservation, TIME), session(rows), () -> rows);
        var events = new ArrayList<String>();
        var accounting = new LanceCompactionFinalTransfer.ReadAccounting() {
            @Override public void begin(long bytes) { events.add("begin:" + bytes); }
            @Override public void finish(long bytes) { events.add("finish:" + bytes); }
            @Override public void abort() { events.add("abort"); }
        };
        LanceCompactionFinalTransfer.transfer(slots, provider(location), location, frozen(rows), () -> {}, accounting);
        assertThat(events).containsExactly("begin:4", "finish:4", "begin:4", "finish:4");
        events.clear();
        assertThatThrownBy(() -> LanceCompactionFinalTransfer.transfer(
                slots, provider(location, new byte[]{0, 0, 0, 0}), location, frozen(rows), () -> {}, accounting))
                .isInstanceOf(IOException.class).hasMessageContaining("original expected content");
        assertThat(events).containsExactly("begin:4", "abort");
    }

    private static LanceCompactionFinalTransfer.ReadAccounting prospective(LongConsumer reserveRead) {
        return new LanceCompactionFinalTransfer.ReadAccounting() {
            @Override public void begin(long bytes) { reserveRead.accept(bytes); }
            @Override public void finish(long verifiedBytes) {}
            @Override public void abort() {}
        };
    }

    private static LanceCompactionFinalTransfer.FrozenMetadata frozen(
            List<MaintenanceStageObjectAuthority.Recorded> rows) {
        return new LanceCompactionFinalTransfer.FrozenMetadata() {
            @Override public MaintenanceStageObjectAuthority.Output output(int ordinal) {
                return rows.get(ordinal).slot().output();
            }
            @Override public SeekableByteChannel open(int ordinal) {
                throw new AssertionError("Known or ambiguous output must not open local candidate bytes");
            }
        };
    }

    private static MaintenanceStageObjectAuthority.Session session(
            List<MaintenanceStageObjectAuthority.Recorded> rows) {
        return (MaintenanceStageObjectAuthority.Session) Proxy.newProxyInstance(
                MaintenanceStageObjectAuthority.Session.class.getClassLoader(),
                new Class<?>[] {MaintenanceStageObjectAuthority.Session.class}, (proxy, method, args) ->
                        switch (method.getName()) {
                            case "requireActive" -> null;
                            case "reserveAll" -> throw new AssertionError("Replay cannot reserve output slots");
                            case "acknowledged" -> rows.stream().filter(row -> row.slot().equals(args[0]))
                                    .findFirst().orElseThrow().revision().orElseThrow();
                            case "confirm" -> new ExactReceipt(((MaintenanceStageObjectAuthority.Slot) args[0])
                                    .output().uri(), (ExactObjectRevision) args[1], (String) args[2]);
                            default -> throw new AssertionError("Unexpected reservation operation " + method);
                        });
    }

    private static ObjectStoreAccessor provider(ObjectLocation location) {
        return provider(location, BYTES);
    }

    private static ObjectStoreAccessor provider(ObjectLocation location, byte[] bytes) {
        return (ObjectStoreAccessor) Proxy.newProxyInstance(ObjectStoreAccessor.class.getClassLoader(),
                new Class<?>[] {ObjectStoreAccessor.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "storageType" -> StorageType.S3;
                    case "supportsExactVersionReads" -> true;
                    case "statReservedRevision" -> {
                        var revision = (ExactObjectRevision) args[1];
                        yield new FileStat(location.requireRevisionPath(StorageType.S3, revision), BYTES.length, TIME,
                                "etag", "application/octet-stream", revision.versionId(), null, revision.versionId());
                    }
                    case "openRevisionRange" -> new ByteArrayInputStream(bytes,
                            Math.toIntExact((long) args[2]), Math.toIntExact((long) args[3]));
                    default -> throw new AssertionError("Unexpected provider operation " + method);
                });
    }

    private static MaintenanceStageObjectAuthority.Recorded row(ObjectLocation location, String relative,
            CatalogWriteObjectState state) {
        var output = new MaintenanceStageObjectAuthority.Output(ROOT + "/" + relative, BYTES.length,
                Sha256Digests.sha256Hex(BYTES));
        var target = location.exactTarget(relative, BYTES.length);
        var slot = new MaintenanceStageObjectAuthority.Slot(UUID.randomUUID(), INTENT, output, target);
        return new MaintenanceStageObjectAuthority.Recorded(slot, state,
                state == CatalogWriteObjectState.ACKNOWLEDGED || state == CatalogWriteObjectState.VERIFIED
                        ? Optional.of(target.acknowledged("retained-version")) : Optional.empty());
    }

    private static ObjectLocation location() {
        return ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                "https://s3.example.invalid", "us-east-1", Map.of(), Map.of());
    }

    private static SourcePublicationReservation reservation(ObjectLocation location) {
        var state = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("schema", "table")),
                "table", ROOT, 1, 7, 4, 21, new byte[32], new byte[]{1});
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "instance", 1),
                "tenant", "table", 1, ROOT, 4, "_pangrova/prepared/" + ACCEPTED + ".manifest",
                new byte[32], new byte[32], 32, "V2", ACCEPTED, 1, location.revisionScopeSha256());
        return new SourcePublicationReservation(state, RUN.toString(), INTENT,
                "_pangrova/prepared/" + INTENT + ".manifest", Optional.of(snapshot), location.revisionScopeSha256());
    }
}
