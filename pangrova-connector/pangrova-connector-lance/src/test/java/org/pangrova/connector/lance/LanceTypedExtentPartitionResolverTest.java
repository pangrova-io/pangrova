package org.pangrova.connector.lance;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.types.RowType;
import org.pangrova.types.RowField;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.BigIntType;
import org.pangrova.types.primitive.VarbinaryType;
import org.pangrova.types.primitive.VarcharType;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceTypedExtentPartitionResolverTest {
    @Test
    void typedOssHistoryUsesItsOriginalScopeBeforeAnyGenericSnapshotAndRejoinsSameWorker() {
        var row = new RowType(List.of(new RowField("data", VarbinaryType.INSTANCE),
                new RowField("uri", VarcharType.UNBOUNDED)));
        var table = new LanceTableHandle("lance", "tenant", new SchemaTableName("db", "media"),
                "table-id", "oss://warehouse/table.lance", List.of(
                        new LanceColumn("id", PangrovaType.BIGINT, BigIntType.INSTANCE.getTypeSignature()),
                        new LanceColumn("payload", PangrovaType.STRUCT, row.getTypeSignature())),
                Map.of(LanceManagedBlobDeclaration.MANAGED, "true",
                        LanceManagedBlobDeclaration.COLUMN_PREFIX + "payload", "true"),
                new byte[32], 2, 3, 3);
        var held = typed(table);
        var calls = new ArrayList<String>();
        var unavailable = new java.util.concurrent.atomic.AtomicBoolean();
        var returned = new java.util.concurrent.atomic.AtomicReference<>(
                new NativeDatasetControlPlane.RetainedReadWorker("worker", "domain", "process", "c".repeat(64)));
        var expected = returned.get();
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class, SourceExactClosureAuthority.class},
                (proxy, method, args) -> {
                    calls.add(method.getName());
                    if (!method.getName().equals("retainedExtentTrainingDeclaration")) {
                        throw new AssertionError("Known typed OSS history cannot open the generic S3 snapshot");
                    }
                    assertThat(args[1]).isEqualTo(2L);
                    assertThat(args[2]).isEqualTo(table.tableIdentity().orElseThrow());
                    return Optional.of(held);
                });
        var session = session();
        var owner = SnapshotPinOwner.forTrainingDataset("d".repeat(64));
        var control = (NativeDatasetControlPlane) Proxy.newProxyInstance(
                NativeDatasetControlPlane.class.getClassLoader(), new Class<?>[] {NativeDatasetControlPlane.class},
                (proxy, method, args) -> {
                    calls.add(method.getName());
                    return switch (method.getName()) {
                        case "retainedExtentDeclarationWorker" -> unavailable.get()
                                ? Optional.empty() : Optional.of(expected);
                        case "openRetainedPartitionCursor" -> {
                            assertThat(args[2]).isEqualTo(owner);
                            yield Optional.of(new NativeDatasetControlPlane.RetainedPartitionCursor() {
                                public NativeDatasetControlPlane.RetainedReadWorker worker() { return returned.get(); }
                                public NativeDatasetScanPage page(OptionalLong after, int size, SplitPlanningBudget budget) {
                                    calls.add("page");
                                    return new NativeDatasetScanPage(2, new byte[32], new byte[32], new byte[]{1},
                                            1, List.of(new NativeDatasetScanPage.Partition(0, 3)), OptionalLong.empty());
                                }
                            });
                        }
                        default -> throw new AssertionError("Unexpected original typed operation " + method.getName());
                    };
                });
        var resolver = new LanceSnapshotResolver(() -> new LanceCatalogStore(authority), Optional.of(control),
                table.catalog(), "oss://warehouse");
        var metadata = new LanceMetadata(table.catalog(), "oss://warehouse",
                () -> new LanceCatalogStore(authority), Optional.of(control));
        assertThat(metadata.originalRetainedBlobReadSelection(session, table, 2).orElseThrow().snapshot())
                .isEqualTo(held.snapshot().reference());
        assertThat(resolver.declareRetainedPartition(session, table, SplitPlanningBudget.standard()).orElseThrow()
                .worker()).isEqualTo(expected);
        assertThat(resolver.selectHeld(session, table, owner, SplitPlanningBudget.standard()).orElseThrow()
                .selected().firstPage()).isPresent();
        returned.set(new NativeDatasetControlPlane.RetainedReadWorker("other", "domain", "different", "c".repeat(64)));
        assertThatThrownBy(() -> resolver.selectHeld(session, table, owner, SplitPlanningBudget.standard()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("independently admitted Worker");
        unavailable.set(true);
        assertThat(resolver.declareRetainedPartition(session, table, SplitPlanningBudget.standard())).isEmpty();
        assertThatThrownBy(() -> resolver.selectHeld(session, table, owner, SplitPlanningBudget.standard()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Worker unavailable");
        assertThat(calls).doesNotContain("snapshot", "load", "retainedPartitionDeclarationWorker");
    }

    @Test
    void directTypedS3UsesOnlyOriginalMetadataBeforeTheAuthorizedRead() {
        var row = new RowType(List.of(new RowField("data", VarbinaryType.INSTANCE),
                new RowField("uri", VarcharType.UNBOUNDED)));
        var table = new LanceTableHandle("lance", "tenant", new SchemaTableName("db", "media"),
                "table-id", "s3://warehouse/table.lance", List.of(
                        new LanceColumn("payload", PangrovaType.STRUCT, row.getTypeSignature())),
                Map.of(LanceManagedBlobDeclaration.MANAGED, "true",
                        LanceManagedBlobDeclaration.COLUMN_PREFIX + "payload", "true"),
                new byte[32], 2, 3, 3);
        var held = typed(table);
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class, SourceExactClosureAuthority.class},
                (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("retainedExtentTrainingDeclaration");
                    assertThat(args[1]).isEqualTo(2L);
                    assertThat(args[2]).isEqualTo(table.tableIdentity().orElseThrow());
                    return Optional.of(held);
                });
        var metadata = new LanceMetadata("lance", "s3://warehouse",
                () -> new LanceCatalogStore(authority), Optional.empty());
        assertThat(metadata.originalRetainedBlobReadSelection(session(), table, 2).orElseThrow().snapshot())
                .isEqualTo(held.snapshot().reference());
    }

    @Test
    void publicS3MetadataBindsTypedOriginalCursorAndSplitWithoutLegacyProviderRead() throws Exception {
        var row = new RowType(List.of(new RowField("data", VarbinaryType.INSTANCE),
                new RowField("uri", VarcharType.UNBOUNDED)));
        var table = new LanceTableHandle("lance", "tenant", new SchemaTableName("db", "media"),
                "table-id", "s3://warehouse/table.lance", List.of(
                        new LanceColumn("payload", PangrovaType.STRUCT, row.getTypeSignature())),
                Map.of(LanceManagedBlobDeclaration.MANAGED, "true",
                        LanceManagedBlobDeclaration.COLUMN_PREFIX + "payload", "true"),
                new byte[32], 2, 3, 3);
        var held = typed(table);
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class, SourceExactClosureAuthority.class},
                (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("retainedExtentTrainingDeclaration");
                    return Optional.of(held);
                });
        var binding = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName("lance").setCatalogIncarnationId("incarnation").setCatalogRevision(1)
                .setConnectorProvider("lance").setConfigurationFingerprint(
                        org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[]{1})).build();
        var calls = new ArrayList<String>();
        var control = (NativeDatasetControlPlane) Proxy.newProxyInstance(
                NativeDatasetControlPlane.class.getClassLoader(), new Class<?>[]{NativeDatasetControlPlane.class},
                (proxy, method, args) -> {
                    calls.add(method.getName());
                    assertThat(method.getName()).isEqualTo("scanOriginalExtentPartitions");
                    assertThat(args[2]).isEqualTo(held.snapshot().reference());
                    return new NativeDatasetScanPage(2, new byte[32], new byte[32], binding.toByteArray(),
                            1, List.of(new NativeDatasetScanPage.Partition(0, 3)), OptionalLong.empty());
                });
        var resolver = new LanceSnapshotResolver(() -> new LanceCatalogStore(authority), Optional.of(control),
                table.catalog(), "s3://warehouse");
        var session = session();
        var selected = resolver.selectData(session, table, SplitPlanningBudget.standard());
        assertThat(selected.extent()).isTrue();
        var source = new LancePartitionSplitSource(selected, session, Optional.of(control), SplitPlanningBudget.standard());
        var split = (LanceDataSplit) source.getNextBatch(1).get(0);
        assertThat(split.toDataSplit().getFileDetail().getScanPartition().getAcceptedSnapshot()
                .getClosureProfileValue()).isEqualTo(2);
        assertThat(calls).containsExactly("scanOriginalExtentPartitions");
    }

    private static SourceExactClosureAuthority.ExtentReadSnapshot typed(LanceTableHandle table) {
        String id = "a".repeat(64);
        String scope = "b".repeat(64);
        String manifestPath = "_pangrova/prepared/" + id + ".manifest";
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lance", "incarnation", 1),
                table.tenantId(), table.tableId(), 1, table.datasetUri(), 2, manifestPath,
                new byte[32], new byte[32], 10, "V2", id, 1, scope);
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(2).setRows(3)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(source)))
                .setPublicationIntentSha256(ByteString.fromHex(id)).setDataObjects(1).setDataBytes(100)
                .setBlobFieldId(1).setRowRootSha256(ByteString.copyFrom(new byte[32]))
                .setMemberRootSha256(ByteString.copyFrom(new byte[32])).setPackIndexBytes(10).setPackBytes(100)
                .setPackIndexSha256(ByteString.copyFrom(new byte[32])).setPackSha256(ByteString.fromHex(scope)).build();
        String packPath = "_pangrova/blob-extents/" + id + "/" + scope + ".bin";
        var manifest = receipt(source.datasetUri(), scope, manifestPath, 10, "0".repeat(64));
        var pack = receipt(source.datasetUri(), scope, packPath, 100, scope);
        return new SourceExactClosureAuthority.ExtentReadSnapshot(
                new SourceSnapshot(LanceCatalogStore.state(table), source),
                AcceptedSourceClosure.extentPack(source, manifest, root, pack), ByteString.copyFrom(new byte[32]));
    }

    private static ExactReceipt receipt(String uri, String scope, String path, long bytes, String digest) {
        return new ExactReceipt(uri + "/" + path, new ExactObjectRevision(
                uri.startsWith("oss://") ? StorageType.OSS : StorageType.S3, scope, "table.lance/" + path, "v1", bytes), digest);
    }

    private static ConnectorSession session() {
        return new ConnectorSession() {
            public String getUser() { return "reader"; }
            public Optional<String> getCatalog() { return Optional.of("lance"); }
            public Optional<String> getSchema() { return Optional.of("db"); }
            public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            public Optional<ConnectorQueryAuthority> getQueryAuthority() {
                return Optional.of(new org.pangrova.connector.api.metadata.ConnectorMetadataScope() {
                    public Optional<org.pangrova.connector.api.metadata.OriginalInputDefinitionScope>
                            originalInputDefinition() {
                        return Optional.of(new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(
                                "query", "tenant", new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                                        "lance", "db", "media")));
                    }
                    public org.pangrova.connector.api.metadata.ConnectorMetadataLease acquireMetadata(
                            String catalog, java.util.function.Supplier<
                                org.pangrova.connector.api.metadata.ConnectorMetadataLease> lookup) {
                        throw new AssertionError("Direct declaration cannot acquire another metadata owner");
                    }
                    public org.pangrova.connector.api.metadata.ConnectorQueryCleanupResult cleanupMetadata() {
                        throw new AssertionError("No metadata lease was obtained");
                    }
                    public String queryId() { return "query"; }
                    public boolean isClosed() { return false; }
                    public void requireDrained() {}
                    public ConnectorQueryOperation enterOperation() { return () -> {}; }
                });
            }
        };
    }
}
