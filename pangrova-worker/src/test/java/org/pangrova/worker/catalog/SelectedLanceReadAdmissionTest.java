package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Hydrated;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ObjectRequirement;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.SelectedMembers;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Actual Worker-local receipt and scope check; no Native execution is enabled by this test. */
class SelectedLanceReadAdmissionTest {
    @Test
    void originalSelectedPartitionUsesExistingCatalogLeaseAndCanonicalReceiptDigest() {
        verify(false, false);
    }

    @Test
    void selectedPartitionPageUsesPhysicalPositionAndSameWorkerLocalCatalogLease() {
        verify(true, false);
    }

    @Test
    void selectedPartitionKeepsItsExactOriginalReceiptInAMixedReadStage() {
        verify(false, true);
    }

    private static void verify(boolean page, boolean mixed) {
        String root = "s3://bucket/warehouse/table.lance";
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setConnectorProvider("lance").setCatalogIncarnationId("instance").setCatalogRevision(2)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(
                        "catalog".getBytes(StandardCharsets.UTF_8))).build();
        var settings = S3ExecutionSettings.newBuilder().setEndpoint("https://localhost:9000")
                .setRegion("us-east-1").setPathStyleAccess(true).setTlsEnabled(true)
                .setAccessKey("fixture-access").setSecretKey("fixture-secret").build();
        var storage = ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog)
                .setTenantId("tenant").setWarehouseUri("s3://bucket/warehouse").setS3(settings).build();
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3,
                root, settings.getEndpoint(), settings.getRegion(), Map.of(), Map.of("path-style-access", "true"));
        String route = location.revisionScopeSha256();
        assertEquals("56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c", route);
        String intent = Sha256Digests.sha256Hex("intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "instance", 2),
                "tenant", "table", 1, root, 3, manifestPath, hash("manifest"), hash("schema"),
                8, "V2", intent, 1, route);
        var snapshot = SourceSnapshotCodec.encode(source, catalog);
        var partition = ScanPartitionDetail.newBuilder().setAcceptedSnapshot(snapshot)
                .setPartitionId(7).setPhysicalRows(2).setManifestSha256(snapshot.getManifestSha256())
                .setPhysicalSchemaSha256(snapshot.getPhysicalSchemaSha256()).build();
        var scope = new CatalogObjectMembership.Scope(route, root);
        var manifest = object(scope, manifestPath, "manifest-v1", "manifest");
        var data = object(scope, "data/part-a.lance", "part-v1", "part");
        var selected = CatalogObjectMembership.verifyExact(scope,
                List.of(new Required(data.uri(), 4)).iterator(), List.of(data).iterator()).digest(scope);
        var publication = SourceRetentionIdentity.from(source);
        var requirements = new Requirements(publication, 7, 2,
                List.of(new ObjectRequirement("data/part-a.lance", 4)));
        var columns = page ? List.of("key", "$pangrova$row_position") : List.of("key");
        var wire = org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.freezeProjection(
                NativeDatasetReadReceiptCodec.bind(partition, new Hydrated(source, requirements,
                    new SelectedMembers(new AcceptedSourceClosure(publication, manifest, 1, selected),
                            List.of(data), selected))), columns);
        var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "lance", "lake.data.table", "3", "table:3:7", root, 0, 0, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                        .setScanPartition(wire).build())).toBuilder().setCatalog(catalog).build();
        var i64 = io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()
                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)).build();
        var fields = io.substrait.proto.Type.Struct.newBuilder();
        columns.forEach(ignored -> fields.addTypes(i64));
        var schema = io.substrait.proto.NamedStruct.newBuilder().addAllNames(columns).setStruct(fields);
        var read = io.substrait.proto.ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                        .addAllNames(List.of("lake", "data", "table")));
        var input = io.substrait.proto.Rel.newBuilder().setRead(read).build();
        if (page) {
            var position = org.pangrova.protocol.substrait.SubstraitRelationLayout.rootFieldReference(1);
            var sort = io.substrait.proto.Rel.newBuilder().setSort(io.substrait.proto.SortRel.newBuilder()
                    .setInput(input).addSorts(io.substrait.proto.SortField.newBuilder().setExpr(position)
                            .setDirection(io.substrait.proto.SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_LAST)));
            input = io.substrait.proto.Rel.newBuilder().setFetch(io.substrait.proto.FetchRel.newBuilder()
                    .setInput(sort).setCountExpr(io.substrait.proto.Expression.newBuilder()
                            .setLiteral(io.substrait.proto.Expression.Literal.newBuilder().setI64(1)))).build();
        }
        if (mixed) {
            var other = io.substrait.proto.Rel.newBuilder().setRead(
                    io.substrait.proto.ReadRel.newBuilder()
                            .setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                                    .addAllNames(List.of("other", "data", "events")))
                            .setBaseSchema(io.substrait.proto.NamedStruct.newBuilder()
                                    .addNames("other_key").setStruct(io.substrait.proto.Type.Struct.newBuilder()
                                            .addTypes(i64)))).build();
            input = io.substrait.proto.Rel.newBuilder().setCross(io.substrait.proto.CrossRel.newBuilder()
                    .setLeft(input).setRight(other)).build();
        }
        var plan = io.substrait.proto.Plan.newBuilder()
                .setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(io.substrait.proto.RelRoot.newBuilder()
                        .setInput(input).addAllNames(mixed ? List.of("key", "other_key") : columns))).build();
        var request = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant")).addSplits(split)
                .setSubstraitPlan(plan.toByteString()).build();
        var released = new AtomicInteger();
        try (var lease = new CatalogControlLease(released::incrementAndGet, storage)) {
            WorkerNativeStorageTasks.requireSelectedLanceRead(request, split, wire, lease);
            assertEquals(0, released.get());
        }
        assertEquals(1, released.get());
    }

    private static byte[] hash(String contents) {
        return HexFormat.of().parseHex(Sha256Digests.sha256Hex(contents));
    }

    private static ExactReceipt object(CatalogObjectMembership.Scope scope, String relative, String version,
            String contents) {
        var revision = new ExactObjectRevision(StorageType.S3, scope.namespaceId(),
                "warehouse/table.lance/" + relative, version, contents.getBytes(StandardCharsets.UTF_8).length);
        return new ExactReceipt(scope.tableRoot() + "/" + relative, revision, Sha256Digests.sha256Hex(contents));
    }
}
