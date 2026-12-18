package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceCompactionFinalPublicationTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String SCOPE = "a".repeat(64);
    private static final String INTENT = "b".repeat(64);
    private static final String PARENT = "c".repeat(64);
    private static final String MANIFEST = "d".repeat(64);
    private static final String TRANSACTION = "e".repeat(64);
    private static final UUID RUN = UUID.fromString("12345678-90ab-4cde-8f01-23456789abcd");
    private static final Instant TIME = Instant.ofEpochSecond(1_700_000_000L, 123_456_000);

    @Test
    void providerSelectionPreservesLocalAndS3WithoutTranslatingOss() {
        for (String location : List.of("file:///warehouse/table.lance", ROOT)) {
            assertThat(LanceCompactionAuthority.usesOss(
                    new TableIdentity("LANCE", "original-table", location, "schema"))).isFalse();
        }
        assertThat(LanceCompactionAuthority.usesOss(new TableIdentity("LANCE", "original-table",
                "oss://bucket/warehouse/table.lance", "schema"))).isTrue();
        assertThatThrownBy(() -> LanceCompactionAuthority.usesOss(new TableIdentity("LANCE", "original-table",
                "oss://bucket/warehouse/table.lance?version=unqualified", "schema")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void recordedOssResumeMatchesExactPhysicalSourceAndVersionBeforeReopening() {
        String root = "oss://bucket/warehouse/table.lance";
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "items"));
        byte[] schema = new byte[32];
        var physical = new TableIdentity("LANCE", "original-table", root, java.util.HexFormat.of().formatHex(schema));
        var source = new LanceCompactionAuthority.OssMaintenanceSource(key, physical,
                LanceCompactionAuthority.version("original-table", 7, 8).token());
        var original = new SourceTableState(key, "original-table", root, 1, 8, 7, 11, schema, new byte[] {1});
        source.requireCurrent(original);
        var newRevision = new SourceTableState(key, "original-table", root, 1, 9, 7, 11, schema, new byte[] {1});
        assertThatThrownBy(() -> source.requireCurrent(newRevision)).isInstanceOf(IllegalStateException.class);
        var otherKey = new SourceTableKey("other-tenant", key.table());
        var other = new SourceTableState(otherKey, "original-table", root, 1, 8, 7, 11, schema, new byte[] {1});
        assertThatThrownBy(() -> source.requireCurrent(other)).isInstanceOf(IllegalStateException.class);
        var replacement = new SourceTableState(key, "replacement-table", root, 1, 8, 7, 11, schema, new byte[] {1});
        assertThatThrownBy(() -> source.requireCurrent(replacement)).isInstanceOf(IllegalStateException.class);
        var changedSchema = new SourceTableState(key, "original-table", root, 1, 8, 7, 11,
                Sha256Digests.sha256().digest(schema), new byte[] {1});
        assertThatThrownBy(() -> source.requireCurrent(changedSchema)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new LanceCompactionAuthority.OssMaintenanceSource(key,
                new TableIdentity("LANCE", "original-table", ROOT, physical.schemaFingerprint()), source.versionToken()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void preparationAndObservationShareTheSameOriginalReservationAfterReopen() {
        var reservation = reservation();
        var gates = new AtomicInteger();
        var initial = publication(TIME, gates, List.of());
        var identity = initial.identity();
        var manifest = exact(reservation.manifestRelativePath(), SCOPE, MANIFEST);
        var transaction = exact(LanceCompactionAuthority.transactionRelativePath(reservation), SCOPE, TRANSACTION);
        var reopened = publication(TIME, gates, List.of(transaction, manifest));
        assertThat(reopened.identity()).isEqualTo(identity);
        assertThat(identity.transactionId()).isEqualTo(RUN);
        assertThat(identity.timestampEpochNanos()).isEqualTo(1_700_000_000_123_456_000L);
        assertThat(identity.intentSha256()).isEqualTo(INTENT);
        var evidence = reopened.verifyMetadata(manifest, transaction);
        assertThat(evidence.manifest()).isEqualTo(manifest);
        assertThat(evidence.transaction()).isEqualTo(transaction);
        assertThat(gates).hasValue(2);
    }

    @Test
    void recordedObserverPairUsesOneFencedReadAndCanonicalNativeOrder() {
        var reservation = reservation();
        var manifest = exact(reservation.manifestRelativePath(), SCOPE, MANIFEST);
        var transaction = exact(LanceCompactionAuthority.transactionRelativePath(reservation), SCOPE, TRANSACTION);
        var gates = new AtomicInteger();
        var read = publication(TIME, gates, List.of(transaction, manifest)).reopenVerifiedMetadata();
        assertThat(read.manifest()).isEqualTo(manifest);
        assertThat(read.transaction()).isEqualTo(transaction);
        assertThat(gates).hasValue(2);
        assertThatThrownBy(() -> publication(TIME, gates, List.of(manifest, manifest)).reopenVerifiedMetadata())
                .hasMessageContaining("Missing original final metadata receipt");
    }

    @Test
    void finalObserverCannotReuseTheWrongScopeDigestOrOnlyOneReceipt() {
        var reservation = reservation();
        var gates = new AtomicInteger();
        var manifest = exact(reservation.manifestRelativePath(), SCOPE, MANIFEST);
        var txnPath = LanceCompactionAuthority.transactionRelativePath(reservation);
        var transaction = exact(txnPath, SCOPE, TRANSACTION);
        assertThatThrownBy(() -> publication(TIME, gates, List.of(manifest)).verifyMetadata(manifest, transaction))
                .hasMessageContaining("two original verified objects");
        assertThatThrownBy(() -> publication(TIME, gates, List.of(manifest, transaction))
                .verifyMetadata(transaction, manifest)).hasMessageContaining("original receipt");
        var differentVersion = new CatalogObjectMembership.ExactReceipt(transaction.uri(),
                new ExactObjectRevision(StorageType.S3, SCOPE, transaction.revision().objectKey(), "new-version", 64),
                TRANSACTION);
        assertThatThrownBy(() -> publication(TIME, gates, List.of(manifest, transaction))
                .verifyMetadata(manifest, differentVersion)).hasMessageContaining("original receipt");
        var mismatched = exact(txnPath, PARENT, TRANSACTION);
        assertThatThrownBy(() -> publication(TIME, gates, List.of(manifest, mismatched))
                .verifyMetadata(manifest, transaction)).hasMessageContaining("original route");
        assertThatThrownBy(() -> publication(Instant.EPOCH, gates, List.of()))
                .hasMessageContaining("original exact durable reservation");
    }

    private static LanceCompactionAuthority.FinalPublication publication(Instant timestamp, AtomicInteger gates,
            List<CatalogObjectMembership.ExactReceipt> available) {
        return publication(reservation(), timestamp, gates, available);
    }

    static LanceCompactionAuthority.FinalPublication publication(SourcePublicationReservation reservation,
            Instant timestamp, AtomicInteger gates, List<CatalogObjectMembership.ExactReceipt> available) {
        var session = (MaintenanceStageObjectAuthority.Session) Proxy.newProxyInstance(
                MaintenanceStageObjectAuthority.Session.class.getClassLoader(),
                new Class<?>[] {MaintenanceStageObjectAuthority.Session.class}, (proxy, method, args) ->
                switch (method.getName()) {
                    case "requireActive" -> {
                        gates.incrementAndGet();
                        yield null;
                    }
                    case "verifiedOutputs" -> available;
                    default -> throw new AssertionError("Must only reopen verified outputs: " + method);
                });
        return new LanceCompactionAuthority.FinalPublication(reservation, timestamp, session,
                () -> available.stream().map(receipt -> {
                    var revision = receipt.revision();
                    var target = new ExactObjectRevision.Target(revision.provider(), revision.scopeSha256(),
                            revision.objectKey(), revision.sizeBytes());
                    var output = new MaintenanceStageObjectAuthority.Output(receipt.uri(), revision.sizeBytes(),
                            receipt.sha256());
                    var slot = new MaintenanceStageObjectAuthority.Slot(
                            UUID.randomUUID(), reservation.fingerprint(), output, target);
                    return new MaintenanceStageObjectAuthority.Recorded(
                            slot, CatalogWriteObjectState.VERIFIED, Optional.of(revision));
                }).toList());
    }

    private static SourcePublicationReservation reservation() {
        var source = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("schema", "table")),
                "table", ROOT, 1, 7, 4, 21, new byte[32], new byte[]{1});
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "incarnation", 1),
                "tenant", "table", 1, ROOT, 4, "_pangrova/prepared/" + PARENT + ".manifest",
                new byte[32], new byte[32], 32, "V2", PARENT, 1, SCOPE);
        return new SourcePublicationReservation(source, RUN.toString(), INTENT,
                "_pangrova/prepared/" + INTENT + ".manifest", Optional.of(snapshot), SCOPE);
    }

    private static CatalogObjectMembership.ExactReceipt exact(String relative, String scope, String hash) {
        return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + relative,
                new ExactObjectRevision(StorageType.S3, scope, "warehouse/table.lance/" + relative, "old-version", 64),
                hash);
    }
}
