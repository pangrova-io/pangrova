package org.pangrova.connector.iceberg;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.enums.IcebergOverwriteScope;
import org.pangrova.connector.iceberg.handle.IcebergDeclarationProperties;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation.Plan;
import org.pangrova.protocol.catalog.IcebergInitialSeed;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.types.enums.PangrovaType;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK metadata over the OSS HTTPS fixture. Only the changing host authority is test-local. */
class IcebergBoundUploadTest {
    private static final String WAREHOUSE = "oss://fixture-bucket/db";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("lake", "original", 1);
    private static final IcebergReservedFileIO.Limits LIMITS =
            new IcebergReservedFileIO.Limits(1 << 20, 1 << 20, 1 << 16, 1);

    @TempDir Path drafts;

    @Test
    void hostCannotReselectTheTableBetweenOpenAndReservationOrDuringStart() throws Exception {
        try (var ca = new TestTlsAuthority(drafts); var wire = storage(ca)) {
            var original = Fixture.create(wire, ca);
            for (var drift : List.of(Drift.AFTER_SELECTION, Drift.AFTER_RESERVE, Drift.AFTER_START)) {
                var ledger = new Ledger(original.plan(), drift);
                assertThatThrownBy(() -> write(original, ledger))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("plan");
                assertThat(wire.requests()).isEmpty();
                assertThat(ledger.ack).isNull();
            }
        }
    }

    @Test
    void changedPlanCannotRebindAnAcknowledgedSlotAndOriginalRecoveryNeverUploads() throws Exception {
        try (var ca = new TestTlsAuthority(drafts); var wire = storage(ca)) {
            var original = Fixture.create(wire, ca);
            var ledger = new Ledger(original.plan(), Drift.AFTER_ACK);
            assertThatThrownBy(() -> write(original, ledger))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("plan");
            assertThat(ledger.ack).isNotNull();
            assertThat(ledger.slot.plan()).isEqualTo(original.plan());
            assertThat(ledger.confirmed).isFalse();
            assertThat(wire.requests()).filteredOn(request -> request.method().equals("PUT")).hasSize(1);
            assertThat(wire.historicalObject("/fixture-bucket/" + ledger.ack.objectKey(), ledger.ack.versionId()))
                    .contains(new OssVersionedObjectFixture.StoredObject(
                            original.seed().wire().length, original.seed().sha256()));
            wire.clearRequests();
            ledger.plan = original.plan();
            ledger.drift = Drift.AFTER_SELECTION;
            assertThatThrownBy(() -> IcebergReservedFileIO.recoverAcknowledged(
                    ledger, ledger.slot, original.location(), original.provider()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("plan");
            assertThat(wire.requests()).isEmpty();
            ledger.plan = original.plan();
            ledger.drift = Drift.NONE;
            var recovered = IcebergReservedFileIO.recoverAcknowledged(
                    ledger, ledger.slot, original.location(), original.provider());
            assertThat(recovered).isEqualTo(ledger.slot.verified(ledger.ack, original.seed().sha256()));
            assertThat(ledger.confirmed).isTrue();
            assertThat(wire.requests()).isNotEmpty().noneMatch(request -> request.method().equals("PUT"));
        }
    }

    @Test
    void exactPlanPublishesOneSdkDraftAndVerifiesItsOriginalVersion() throws Exception {
        try (var ca = new TestTlsAuthority(drafts); var wire = storage(ca)) {
            var original = Fixture.create(wire, ca);
            var ledger = new Ledger(original.plan(), Drift.NONE);
            var receipt = write(original, ledger);
            assertThat(ledger.confirmed).isTrue();
            assertThat(receipt).isEqualTo(ledger.slot.verified(ledger.ack, original.seed().sha256()));
            assertThat(wire.requests()).filteredOn(request -> request.method().equals("PUT")).hasSize(1);
            assertThat(wire.requests()).anyMatch(request -> request.method().equals("GET")
                    && request.query().contains("versionId=" + ledger.ack.versionId()));
        }
    }

    @Test
    void initialSeedAndAckRecoveryRejectADifferentDeploymentOrTenantBeforeProviderResolution() throws Exception {
        var sdk = new IcebergSdkOriginalWriteFormat();
        try (var ca = new TestTlsAuthority(drafts); var wire = storage(ca)) {
            var original = Fixture.create(wire, ca);
            var ledger = new Ledger(original.plan(), Drift.NONE);
            var seed = original.seed();
            var slot = ledger.reserve(seed.metadataUri(), seed.wire().length, seed.sha256());
            var properties = original.declaration().properties();
            for (var rejected : List.of(new SourceCatalogDeclaration(DEPLOYMENT, "iceberg", properties, Set.of("other")),
                    new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", "new", 1),
                            "iceberg", properties, Set.of("tenant")))) {
                assertThatThrownBy(() -> sdk.writeInitialSeed(rejected, seed, ledger, Map.of(), drafts, 1 << 20))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("authorized catalog");
                assertThatThrownBy(() -> sdk.recoverAcknowledged(rejected, Map.of(), ledger, slot))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("authorized catalog");
            }
            assertThat(wire.requests()).isEmpty();
        }
    }

    @Test
    void sdkPlanRequiresTheOriginalJournalEvenWithAnIdenticalPhysicalHandle() throws Exception {
        try (var ca = new TestTlsAuthority(drafts); var wire = storage(ca)) {
            var original = Fixture.create(wire, ca);
            var declaration = original.declaration();
            var seed = original.seed();
            var metadata = TableMetadataParser.read(new InMemoryInputFile(seed.metadataUri(), seed.wire()));
            var handle = new IcebergOutputTableHandle("db", "events", metadata.uuid(), metadata.location(),
                    SchemaParser.toJson(metadata.schema()), PartitionSpecParser.toJson(metadata.spec()), 2, -1, "INSERT",
                    IcebergOverwriteScope.NONE, Map.of(), IcebergDeclarationProperties.capture(metadata.properties()));
            var binding = WriteOutputBinding.parseFrom(IcebergCommitHandleFixtures.binding(handle)).toBuilder();
            binding.getConnectorBuilder().getCatalogBuilder().setConnectorProvider("iceberg")
                    .setCatalogName(DEPLOYMENT.catalog()).setCatalogIncarnationId(DEPLOYMENT.incarnation())
                    .setCatalogRevision(DEPLOYMENT.revision())
                    .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration));
            var bytes = binding.build().toByteArray();
            var receipt = IcebergWriteReceiptFixtures.receipt();
            String digest = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent("write", "tenant",
                    "lake", "db.events", "INSERT", -1, bytes, "writer", receipt, null), List.of());
            var context = new DistributedWriteCommitContext("write", "tenant", -1, bytes, digest,
                    "writer", receipt, null);
            var intent = new IcebergOriginalWriteIntent("lake", "db.events", "INSERT", context, List.of());
            var plan = new Plan("write", digest, DEPLOYMENT, "tenant", "db", "events",
                    original.plan().controlTableId(), seed.tableUuid(), -1, seed.provider(), seed.scope());
            IcebergReservedWritePlan.verify(intent, declaration, plan, seed.metadataUri());
            for (var changed : List.of(new IcebergOriginalWriteIntent("other", "db.events", "INSERT", context, List.of()),
                    new IcebergOriginalWriteIntent("lake", "db.renamed", "INSERT", context, List.of()),
                    new IcebergOriginalWriteIntent("lake", "db.events", "INSERT",
                            new DistributedWriteCommitContext("new", "tenant", -1, bytes, digest, "writer",
                                    receipt, null), List.of()))) {
                assertThatThrownBy(() -> IcebergReservedWritePlan.verify(changed, declaration, plan, seed.metadataUri()))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("journal identity");
            }
            assertThat(wire.requests()).isEmpty();
        }
    }

    private CatalogObjectMembership.Receipt write(Fixture original, Ledger ledger) throws IOException {
        try (var io = IcebergReservedFileIO.open(ledger, original.location(), original.provider(),
                drafts, LIMITS, Map.of())) {
            String uri = original.seed().metadataUri();
            try (var output = io.newOutputFile(uri).create()) {
                output.write(original.seed().wire());
            }
            return io.freeze().get(uri);
        }
    }

    private static OssVersionedObjectFixture storage(TestTlsAuthority ca) throws Exception {
        return new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                ca.root(), ca.issue("iceberg-plan", "localhost", false)), bytes -> {
            var crc = new CRC64();
            crc.update(bytes, 0, bytes.length);
            return crc.getValue();
        });
    }

    private record Fixture(IcebergInitialSeed seed, Plan plan, ObjectLocation location, SSLContext tls,
            SourceCatalogDeclaration declaration) {
        static Fixture create(OssVersionedObjectFixture wire, TestTlsAuthority ca) throws Exception {
            var declaration = new SourceCatalogDeclaration(DEPLOYMENT, "iceberg",
                    Map.of("type", "jdbc", "warehouse", WAREHOUSE,
                            "native.storage.oss.endpoint", wire.endpoint(),
                            "native.storage.oss.region", "cn-hangzhou",
                            "native.storage.oss.path-style-access", "true"), Set.of("tenant"));
            var definition = new ConnectorTableMetadata(new SchemaTableName("db", "events"), List.of("id"),
                    List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                    Map.of("format-version", "2"));
            var seed = new IcebergSdkOriginalWriteFormat().initialSeed(declaration, definition);
            var plan = new Plan("create", seed.sha256(), DEPLOYMENT, "tenant", "db", "events",
                    UUID.randomUUID(), seed.tableUuid(), -1, seed.provider(), seed.scope());
            return new Fixture(seed, plan, IcebergReservedWritePlan.location(declaration, seed.scope().tableRoot()),
                    TestHttpsEndpoint.trustContext(ca.root()), declaration);
        }

        OssObjectStoreAccessorProvider provider() {
            return new OssObjectStoreAccessorProvider(
                    new StaticCredentialsProvider("fixture-id", "fixture-secret", "fixture-token"), tls);
        }
    }

    private enum Drift { NONE, AFTER_SELECTION, AFTER_RESERVE, AFTER_START, AFTER_ACK }

    private static final class Ledger implements CatalogWriteObjectReservation.Authority {
        private Plan plan;
        private Drift drift;
        private CatalogWriteObjectReservation slot;
        private ExactObjectRevision ack;
        private boolean confirmed;

        private Ledger(Plan plan, Drift drift) {
            this.plan = plan;
            this.drift = drift;
        }

        private void advance(Drift stage) {
            if (drift == stage) {
                plan = new Plan(plan.executionId(), plan.fingerprint(), plan.deployment(), plan.tenant(), plan.schema(),
                        plan.table(), plan.controlTableId(), UUID.randomUUID(), plan.baseSnapshot(),
                        plan.provider(), plan.scope());
                drift = Drift.NONE;
            }
        }

        @Override public Plan plan() {
            var selected = plan;
            advance(Drift.AFTER_SELECTION);
            return selected;
        }

        @Override public CatalogWriteObjectReservation reserve(String uri, long size, String sha256) {
            assertThat(slot).isNull();
            slot = new CatalogWriteObjectReservation(UUID.randomUUID(), plan, uri, size, sha256);
            advance(Drift.AFTER_RESERVE);
            return slot;
        }

        @Override public void start(CatalogWriteObjectReservation reserved) {
            assertThat(reserved).isEqualTo(slot);
            advance(Drift.AFTER_START);
        }

        @Override public void acknowledge(CatalogWriteObjectReservation reserved, ExactObjectRevision original) {
            assertThat(reserved).isEqualTo(slot);
            slot.requireRevision(original);
            ack = original;
            advance(Drift.AFTER_ACK);
        }

        @Override public ExactObjectRevision acknowledged(CatalogWriteObjectReservation reserved) {
            assertThat(reserved).isEqualTo(slot);
            return ack;
        }

        @Override public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation reserved,
                ExactObjectRevision original, String sha256) {
            assertThat(reserved).isEqualTo(slot);
            assertThat(original).isEqualTo(ack);
            confirmed = true;
            return slot.verified(original, sha256);
        }

        @Override public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after, int maximum) {
            throw new AssertionError("Exact slot recovery must not list other executions");
        }
    }
}
