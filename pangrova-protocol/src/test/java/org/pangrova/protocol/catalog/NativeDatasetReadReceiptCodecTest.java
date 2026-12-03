package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Hydrated;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ObjectRequirement;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.SelectedMembers;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadResult;
import org.pangrova.protocol.v2.LancePartitionObjectRequirement;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.SecurityContext;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class NativeDatasetReadReceiptCodecTest {
    @Test
    void canonicalPartitionCarriesOnlyOriginalSelectedReceiptAndSeparateCompleteSeal() throws Exception {
        String route = Sha256Digests.sha256Hex("route");
        String root = "s3://bucket/db/t";
        String intent = Sha256Digests.sha256Hex("intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        byte[] manifestHash = HexFormat.of().parseHex(Sha256Digests.sha256Hex("manifest"));
        byte[] schemaHash = HexFormat.of().parseHex(Sha256Digests.sha256Hex("schema"));
        var deployment = new SourceCatalogDeployment("lake", "catalog-incarnation", 2);
        var snapshot = new AcceptedSourceSnapshot(deployment, "tenant", "table", 1, root, 3,
                manifestPath, manifestHash, schemaHash, 8, "V2", intent, 1, route);
        var publication = SourceRetentionIdentity.from(snapshot);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setConnectorProvider("lance").setCatalogIncarnationId("catalog-incarnation")
                .setCatalogRevision(2).setConfigurationFingerprint(
                        ProtocolChecksums.sha256("catalog".getBytes(StandardCharsets.UTF_8))).build();
        var reference = SourceSnapshotCodec.encode(snapshot, catalog);
        var partition = ScanPartitionDetail.newBuilder().setAcceptedSnapshot(reference)
                .setPartitionId(7).setPhysicalRows(2).setManifestSha256(reference.getManifestSha256())
                .setPhysicalSchemaSha256(reference.getPhysicalSchemaSha256()).build();
        var scope = new CatalogObjectMembership.Scope(route, root);
        var manifest = receipt(scope, manifestPath, "manifest-v1", "manifest");
        var first = receipt(scope, "data/part-a.lance", "part-v1", "part");
        var other = receipt(scope, "data/part-b.lance", "part-v2", "other");
        var complete = CatalogObjectMembership.verifyExact(scope,
                List.of(new Required(first.uri(), 4), new Required(other.uri(), 5)).iterator(),
                List.of(first, other).iterator()).digest(scope);
        var selected = CatalogObjectMembership.verifyExact(scope,
                List.of(new Required(first.uri(), 4)).iterator(), List.of(first).iterator()).digest(scope);
        var requirements = new Requirements(publication, 7, 2,
                List.of(new ObjectRequirement("data/part-a.lance", 4)));
        var closure = new AcceptedSourceClosure(publication, manifest, 2, complete);
        var hydrated = new Hydrated(snapshot, requirements, new SelectedMembers(closure, List.of(first), selected));

        var bound = NativeDatasetReadReceiptCodec.bind(partition, hydrated);
        var wire = ScanPartitionDetail.parseFrom(bound.toByteArray());
        assertThat(wire.getAcceptedSnapshot()).isEqualTo(reference);
        assertThat(wire.getExactReadReceipts().getManifest().getRevision())
                .isEqualTo(ObjectRevisionCodec.encode(manifest.revision()));
        assertThat(wire.getExactReadReceipts().getObjectsCount()).isEqualTo(1);
        assertThat(wire.getExactReadReceipts().getObjects(0).getRevision())
                .isEqualTo(ObjectRevisionCodec.encode(first.revision()));

        var original = NativeDatasetReadReceiptCodec.decodeOriginalSelection(wire);
        assertThat(original.manifest()).isEqualTo(manifest);
        assertThat(original.objects()).containsExactly(first);
        assertThat(original.selectedMembershipSha256()).isEqualTo(selected);
        assertThat(original.completeDataObjects()).isEqualTo(2);
        assertThat(original.completeMembershipSha256()).isEqualTo(complete).isNotEqualTo(selected);

        var decoded = NativeDatasetReadReceiptCodec.decode(wire, requirements);
        assertThat(decoded.manifest()).isEqualTo(manifest);
        assertThat(decoded.objects()).containsExactly(first);
        assertThat(decoded.selectedMembershipSha256()).isEqualTo(selected);
        assertThat(decoded.completeDataObjects()).isEqualTo(2);
        assertThat(decoded.completeMembershipSha256()).isEqualTo(complete).isNotEqualTo(selected);
        assertThat(decoded).isEqualTo(original);
        var manifestOnly = manifestPlan(snapshot, partition, closure, scope, requirements);
        NativeDatasetReadPlanCodec.requireSameCompleteSeal(manifestOnly, wire);
    }

    private static ScanPartitionDetail manifestPlan(AcceptedSourceSnapshot snapshot, ScanPartitionDetail partition,
            AcceptedSourceClosure closure, CatalogObjectMembership.Scope scope, Requirements requirements) throws Exception {
        var empty = new Requirements(requirements.publication(), requirements.partitionId(),
                requirements.physicalRows(), List.of());
        String emptyDigest = CatalogObjectMembership.verifyExact(scope,
                List.<Required>of().iterator(), List.<ExactReceipt>of().iterator()).digest(scope);
        var original = NativeDatasetReadReceiptCodec.bind(partition,
                new Hydrated(snapshot, empty, new SelectedMembers(closure, List.of(), emptyDigest)));
        var request = DatasetPlanPartitionReadRequest.newBuilder()
                .setCatalog(partition.getAcceptedSnapshot().getCatalog())
                .setSecurity(SecurityContext.newBuilder().setTenantId(snapshot.tenant()))
                .setManifestPartition(original).addPhysicalProjection("key")
                .setDeadlineEpochMs(1000).setMetadataBudgetBytes(64).build();
        var plan = DatasetPlanPartitionReadResult.newBuilder().setManifestPartition(original)
                .setSdkJoined(true).addPhysicalProjection("key")
                .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath("data/part-a.lance")
                        .setExpectedSizeBytes(4)).build();
        var response = RuntimeCommandResponse.newBuilder().setSuccess(true)
                .setPayload(com.google.protobuf.Any.pack(plan)).build();
        assertThat(NativeDatasetReadReceiptCodec.decodeOriginalSelection(original).objects()).isEmpty();
        assertThat(NativeDatasetReadPlanCodec.decode(
                DatasetPlanPartitionReadRequest.parseFrom(request.toByteArray()),
                RuntimeCommandResponse.parseFrom(response.toByteArray()))).isEqualTo(requirements);
        return original;
    }

    private static ExactReceipt receipt(CatalogObjectMembership.Scope scope, String relative, String version,
            String contents) {
        var revision = new ExactObjectRevision(StorageType.S3, scope.namespaceId(), "db/t/" + relative,
                version, contents.getBytes(StandardCharsets.UTF_8).length);
        return new ExactReceipt(scope.tableRoot() + "/" + relative, revision, Sha256Digests.sha256Hex(contents));
    }
}
