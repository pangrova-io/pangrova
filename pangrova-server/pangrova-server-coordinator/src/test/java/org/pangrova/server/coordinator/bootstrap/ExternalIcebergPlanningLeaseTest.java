package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DeleteFileDetail;
import org.pangrova.protocol.v2.DeleteFileType;
import org.pangrova.protocol.v2.ExternalIcebergReadRegistration;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergEqualityDependency;
import org.pangrova.protocol.v2.IcebergEqualityPhysicalField;
import org.pangrova.protocol.v2.IcebergPositionDependency;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExternalIcebergPlanningLeaseTest {
    private static final String ROOT = "oss://bucket/external";
    private static final String TABLE = ROOT + "/table";
    private static final String KEY = "external/table/metadata/v1.json";
    private static final String URI = TABLE + "/metadata/v1.json";
    private static final byte[] BODY = {4, 3, 2, 1};

    @Test
    void readsOnlyTheOriginalVersionAndChargesOneLeaseBudget() throws Exception {
        var location = location();
        var original = receipt(location, KEY, "original-v1");
        var state = new AtomicBoolean(true);
        var fixture = new Provider(original.revision());
        try (var lease = new ExternalIcebergPlanningLease(selected(original), ROOT, location, fixture, 4,
                () -> {
                    if (!state.get()) throw new IllegalStateException("Original query was replaced");
                })) {
            assertThat(lease.read(original, 1, 2)).containsExactly((byte) 3, (byte) 2);
            assertThatThrownBy(() -> lease.read(original, 0, 3)).isInstanceOf(IOException.class);
            assertThatThrownBy(() -> lease.read(receipt(location, KEY, "later-v2"), 0, 1))
                    .isInstanceOf(IOException.class);
            assertThatThrownBy(() -> lease.read(original, Long.MAX_VALUE, 1)).isInstanceOf(IOException.class);
            state.set(false);
            assertThatThrownBy(() -> lease.read(original, 0, 1))
                    .hasMessage("Original query was replaced");
            assertThat(fixture.reads.get()).isEqualTo(1);
            lease.close();
            assertThatThrownBy(() -> lease.read(original, 0, 1)).hasMessageContaining("closed");
        }
        assertThat(fixture.closes.get()).isEqualTo(1);
    }

    @Test
    void rejectsMismatchedProviderIdentityBeforeLendingAnyAccessor() {
        var location = location();
        var other = receipt(location, "external/table/metadata/other.json", "original-v1");
        assertThatThrownBy(() -> new MetadataReceipt(URI, other.revision(), other.sha256()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Invalid external metadata");
        var differentRoute = ObjectLocation.forRoot(ExternalTableMetadataFormat.OBSERVATION_PROFILE, StorageType.OSS, ROOT,
                "https://oss-cn-shanghai.aliyuncs.com", "cn-shanghai", Map.of(), Map.of("path-style-access", "true"));
        var mismatched = receipt(differentRoute, KEY, "original-v1");
        var fixture = new Provider(mismatched.revision());
        assertThatThrownBy(() -> new ExternalIcebergPlanningLease(
                selected(mismatched), ROOT, location, fixture, 4, () -> {}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original OSS route");
        assertThat(fixture.accesses.get()).isZero();
    }

    @Test
    void declarationReadsOnlyOneCompleteOriginalMetadataObject() throws IOException {
        var location = location();
        var receipt = receipt(location, KEY, "original-v1");
        var original = new MetadataReceipt(receipt.uri(), receipt.revision(), Sha256Digests.sha256Hex(BODY));
        var fixture = new Provider(original.revision());
        try (var lease = new ExternalIcebergPlanningLease(selected(original), ROOT, location, fixture,
                BODY.length, () -> {})) {
            assertThatThrownBy(() -> lease.readDeclaration(URI + ".other", BODY.length))
                    .isInstanceOf(IOException.class);
            assertThatThrownBy(() -> lease.readDeclaration(URI, BODY.length - 1)).isInstanceOf(IOException.class);
            assertThat(fixture.reads.get()).isZero();
            assertThat(lease.readDeclaration(URI, BODY.length).bytes()).containsExactly(BODY);
            assertThatThrownBy(() -> lease.readDeclaration(URI, BODY.length)).isInstanceOf(IOException.class);
            assertThat(fixture.reads.get()).isEqualTo(1);
        }
        var smaller = new Provider(original.revision());
        try (var lease = new ExternalIcebergPlanningLease(selected(original), ROOT, location, smaller,
                BODY.length - 1, () -> {})) {
            assertThatThrownBy(() -> lease.readDeclaration(URI, BODY.length)).isInstanceOf(IOException.class);
            assertThat(smaller.reads.get()).isZero();
        }
    }

    @Test
    void authenticatesEverySealedOccurrenceAgainstTheOriginalInventory() {
        var location = location();
        var meta = receipt(location, KEY, "metadata-v1");
        var data = receipt(location, "external/table/data.parquet", "data-v1");
        var equality = receipt(location, "external/table/equality.parquet", "equality-v1");
        var position = receipt(location, "external/table/position.parquet", "position-v1");
        var original = withMembers(List.of(meta, data, equality, position));
        var catalog = new SourceCatalogDeclaration(original.deployment(), "iceberg",
                Map.of("external_read_root", ROOT), Set.of());
        var file = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "lake.db.table", "11", data.uri(), data.uri(), 0, BODY.length, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                        .setIceberg(IcebergSplitDetail.newBuilder()
                                .setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                .setSnapshotId(11).setDataSequenceNumber(1)
                                .setDataFileSizeBytes(BODY.length)).build()));
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("original")
                .setCatalogRevision(1).setConnectorProvider("iceberg")
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(catalog));
        var base = ExactSourceReadContract.attachIceberg(file.toBuilder().setCatalog(binding).build(),
                data.revision(), TABLE);
        var delete = DeleteFileDetail.newBuilder().setDeleteType(DeleteFileType.DELETE_FILE_TYPE_EQUALITY)
                .setOpaqueLocation(equality.uri()).setFileSize(BODY.length).setDataSequenceNumber(2)
                .addEqualityFieldIds(7).addEqualityFields("id").setEqualityDependency(
                        IcebergEqualityDependency.newBuilder().setOriginalRevision(
                                ObjectRevisionCodec.encode(equality.revision()))
                                .setContentSha256(digest(equality.sha256()))
                                .addFields(IcebergEqualityPhysicalField.newBuilder().setFieldId(7)
                                        .setDataColumn("id").setDeleteColumn("id"))).build();
        var positions = DeleteFileDetail.newBuilder().setDeleteType(DeleteFileType.DELETE_FILE_TYPE_POSITION)
                .setOpaqueLocation(position.uri()).setRecordCount(1).setFileSize(BODY.length).setDataSequenceNumber(2)
                .setPositionDependency(IcebergPositionDependency.newBuilder()
                        .setOriginalRevision(ObjectRevisionCodec.encode(position.revision()))
                        .setContentSha256(digest(position.sha256())).setDataRecordCount(5)).build();
        var sealed = ExactSourceReadContract.sealExternalIcebergMixedCandidate(base, List.of(delete, positions),
                ExternalIcebergReadRegistration.newBuilder().setExternalRoot(ROOT)
                        .setRegistrationId(original.registrationId())
                        .setRegistrationSha256(digest(original.registrationSha256())).build());
        List<ConnectorSplit> plan = List.of((CanonicalConnectorSplit) () -> sealed);
        ExternalTableMetadataControl.requireFrozenSplitReceipts(plan, original, catalog, ROOT);

        ExternalTableMetadataControl.requireIssuedIcebergReceipts(List.of(sealed), original.key(), original, catalog);
        var otherTenant = new SourceTableKey("other-tenant", original.key().table());
        assertThatThrownBy(() -> ExternalTableMetadataControl.requireIssuedIcebergReceipts(
                List.of(sealed), otherTenant, original, catalog)).hasMessageContaining("current registration");
        var replacement = new ExternalIcebergReadSnapshot(original.deployment(), original.key(),
                original.registrationId(), original.tableUuid(), original.tableRoot(), original.metadataUri(),
                original.snapshot(), original.sequence(), original.storageScopeSha256(), "d".repeat(64),
                original.members());
        assertThatThrownBy(() -> ExternalTableMetadataControl.requireIssuedIcebergReceipts(
                List.of(sealed), original.key(), replacement, catalog)).hasMessageContaining("data split differs");

        var later = receipt(location, data.revision().objectKey(), "data-v2");
        assertThatThrownBy(() -> ExternalTableMetadataControl.requireFrozenSplitReceipts(
                plan, withMembers(List.of(meta, later, equality, position)), catalog, ROOT))
                .hasMessageContaining("data split differs");
        var wrongEquality = new MetadataReceipt(equality.uri(), equality.revision(), "c".repeat(64));
        var wrongPosition = new MetadataReceipt(position.uri(), position.revision(), "c".repeat(64));
        assertThatThrownBy(() -> ExternalTableMetadataControl.requireFrozenSplitReceipts(
                plan, withMembers(List.of(meta, data, wrongEquality, position)), catalog, ROOT))
                .hasMessageContaining("delete differs");
        assertThatThrownBy(() -> ExternalTableMetadataControl.requireFrozenSplitReceipts(
                plan, withMembers(List.of(meta, data, equality, wrongPosition)), catalog, ROOT))
                .hasMessageContaining("delete differs");
    }

    private static ExternalIcebergReadSnapshot withMembers(List<MetadataReceipt> members) {
        var original = selected(members.get(0));
        return new ExternalIcebergReadSnapshot(original.deployment(), original.key(), original.registrationId(),
                original.tableUuid(), original.tableRoot(), original.metadataUri(), original.snapshot(),
                original.sequence(), original.storageScopeSha256(), original.registrationSha256(), members);
    }

    private static ByteString digest(String sha256) {
        return ByteString.copyFrom(HexFormat.of().parseHex(sha256));
    }

    private static ObjectLocation location() {
        return ObjectLocation.forRoot(ExternalTableMetadataFormat.OBSERVATION_PROFILE, StorageType.OSS, ROOT,
                "https://oss-cn-hangzhou.aliyuncs.com", "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
    }

    private static MetadataReceipt receipt(ObjectLocation location, String key, String version) {
        return new MetadataReceipt("oss://bucket/" + key,
                new ExactObjectRevision(StorageType.OSS, location.revisionScopeSha256(), key, version, BODY.length),
                "a".repeat(64));
    }

    private static ExternalIcebergReadSnapshot selected(MetadataReceipt receipt) {
        return new ExternalIcebergReadSnapshot(new SourceCatalogDeployment("lake", "original", 1),
                new SourceTableKey("tenant", new SchemaTableName("db", "table")), "registration",
                UUID.fromString("a823be24-a16f-4f9a-b06c-e7b0252d8761"), TABLE, URI, 11, 2,
                receipt.revision().scopeSha256(), "b".repeat(64), List.of(receipt));
    }

    private static final class Provider implements ObjectStoreAccessorProvider {
        private final ExactObjectRevision expected;
        private final AtomicInteger accesses = new AtomicInteger();
        private final AtomicInteger reads = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();

        private Provider(ExactObjectRevision expected) {
            this.expected = expected;
        }

        @Override public StorageType storageType() { return StorageType.OSS; }

        @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
            accesses.incrementAndGet();
            return (ObjectStoreAccessor) Proxy.newProxyInstance(ObjectStoreAccessor.class.getClassLoader(),
                    new Class<?>[] {ObjectStoreAccessor.class}, (proxy, method, args) -> switch (method.getName()) {
                        case "storageType" -> StorageType.OSS;
                        case "supportsExactVersionReads" -> true;
                        case "openRevisionRange" -> {
                            assertThat(args[1]).isEqualTo(expected);
                            reads.incrementAndGet();
                            int offset = Math.toIntExact((Long) args[2]);
                            int length = Math.toIntExact((Long) args[3]);
                            yield new ByteArrayInputStream(Arrays.copyOfRange(BODY, offset, offset + length));
                        }
                        default -> throw new AssertionError("Unexpected provider operation: " + method.getName());
                    });
        }

        @Override public void close() { closes.incrementAndGet(); }
    }
}
