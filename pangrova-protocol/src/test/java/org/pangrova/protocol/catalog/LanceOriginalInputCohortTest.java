package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceOriginalInputCohortTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String TENANT = "tenant";
    private static final String PRINCIPAL = "fixture-operator";
    private static final String EXECUTION = "fixture-execution";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("catalog", "instance", 1);
    private static final SourceTableKey KEY = new SourceTableKey(TENANT, new SchemaTableName("db", "records"));
    private static final byte[] SCHEMA_BYTES = HexFormat.of().parseHex("ab".repeat(32));

    @Test
    void electedInputsPreserveCanonicalPartitionOrderAndOriginalIssuanceEvidence() throws Exception {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(DEPLOYMENT.catalog())
                .setConnectorProvider("lance").setCatalogIncarnationId(DEPLOYMENT.incarnation())
                .setCatalogRevision(DEPLOYMENT.revision()).setConfigurationFingerprint(ProtocolChecksums.sha256(
                        new byte[] {1})).build();
        var fixture = originalFixture(catalog);
        var reservation = new SourcePublicationReservation(
                new SourceTableState(KEY, "table", ROOT, 1, 1, 0, 0, SCHEMA_BYTES, new byte[] {1}),
                EXECUTION, "4a".repeat(32), "_pangrova/prepared/" + "4a".repeat(32) + ".manifest",
                Optional.empty(), "11".repeat(32));
        var grant = new LanceBlobStageEvidence.Expected(
                UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001"), 100, 65536, 65536);
        var elected = LanceOriginalInputCohort.reopen(TENANT, EXECUTION, DEPLOYMENT.catalog() + "." + KEY.table(),
                fixture.allocation(), fixture.fragments(), reservation, grant);

        var request = elected.request();
        assertThat(request.datasetUri()).isEqualTo(ROOT);
        assertThat(request.rows()).isEqualTo(2);
        assertThat(request.wireRequest().getWinnersList())
                .extracting(winner -> winner.getTaskAttempt().getPartitionId())
                .containsExactly(0, 1);
        assertThat(request.sha256()).isEqualTo(Sha256Digests.sha256().digest(request.wireRequest().toByteArray()));
        var reversed = new ArrayList<>(fixture.fragments());
        java.util.Collections.reverse(reversed);
        var same = LanceOriginalInputCohort.reopen(TENANT, EXECUTION, DEPLOYMENT.catalog() + "." + KEY.table(),
                fixture.allocation(), reversed, reservation, grant);
        assertThat(same.request()).isEqualTo(request);
        assertThat(elected.issuances()).hasSize(2);
        for (int i = 0; i < elected.issuances().size(); i++) {
            var issuance = elected.issuances().get(i);
            var winner = LanceOriginalArrowInputFragment.parseFrom(fixture.fragments().get(i));
            assertThat(issuance.executionId()).isEqualTo(EXECUTION);
            assertThat(issuance.taskId()).isEqualTo(winner.getTaskAttempt().getTaskId());
            assertThat(issuance.matchesOriginalSeal(fixture.seals().get(i), "coordinator", "process", 1)).isTrue();
            assertThat(issuance.matchesOriginalSeal(fixture.seals().get(i), "coordinator", "process", 2)).isFalse();
            assertThat(issuance.inventory().locations()).isEqualTo(winner.getIssuedTask().getObjectUrisList());
        }
    }

    @Test
    void typedSuccessorElectedInputOnlyCarriesTheOriginalPackBeyondLegacyRowLimit() throws Exception {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(DEPLOYMENT.catalog())
                .setConnectorProvider("lance").setCatalogIncarnationId(DEPLOYMENT.incarnation())
                .setCatalogRevision(DEPLOYMENT.revision()).setConfigurationFingerprint(ProtocolChecksums.sha256(
                        new byte[] {1})).build();
        String priorId = "12".repeat(32);
        String intent = "4a".repeat(32);
        String scope = "11".repeat(32);
        var snapshot = new AcceptedSourceSnapshot(DEPLOYMENT, TENANT, "table", 1, ROOT, 3,
                "_pangrova/prepared/" + priorId + ".manifest", SCHEMA_BYTES, SCHEMA_BYTES, 100, "V2", priorId,
                DEPLOYMENT.revision(), scope);
        var packRoot = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(3).setRows(8193)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(snapshot)))
                .setPublicationIntentSha256(ByteString.fromHex(priorId)).setDataObjects(2).setDataBytes(100)
                .setBlobFieldId(0).setRowRootSha256(digest("row root")).setMemberRootSha256(digest("member root"))
                .setPackIndexSha256(digest("index")).setPackIndexBytes(530).setPackBytes(4096)
                .setPackSha256(digest("pack")).setParentPackSha256(digest("prior pack")).build();
        var manifest = exact(snapshot.manifestRelativePath(), 100, HexFormat.of().formatHex(SCHEMA_BYTES), scope);
        var pack = exact("_pangrova/blob-extents/" + priorId + "/" + Sha256Digests.sha256Hex("pack") + ".bin",
                4096, Sha256Digests.sha256Hex("pack"), scope);
        var closure = AcceptedSourceClosure.extentPack(snapshot, manifest, packRoot, pack);
        var parent = LanceBlobExtentSuccessorParent.original(snapshot, closure, digest("semantic"), catalog);
        var wire = parent.wire();
        var decoded = LanceBlobExtentSuccessorParent.decode(wire, catalog, ROOT, scope);
        assertThat(decoded.wire()).isEqualTo(wire);
        assertThat(decoded.prior().rows()).isEqualTo(8193);
        assertThat(decoded.prior().packSha256()).isEqualTo(packRoot.getPackSha256());
        assertThat(wire.getReceipts().getObjectsCount()).isZero();
        assertThat(wire.getReceipts().hasCompleteMembershipSha256()).isFalse();
        assertThat(wire.getReceipts().hasExtentRoot()).isFalse();
        assertThatThrownBy(() -> SourceSnapshotCodec.decode(wire.getSnapshot(), catalog))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceSnapshotCodec.decodeExtent(
                SourceSnapshotCodec.encode(snapshot, catalog), catalog)).isInstanceOf(IllegalArgumentException.class);
        for (var bad : List.of(wire.toBuilder().setRows(8192).build(),
                wire.toBuilder().setClosureProfileValue(0).build(),
                wire.toBuilder().setFieldRowsSha256(digest("legacy")).build(),
                wire.toBuilder().setExtentPack(wire.getExtentPack().toBuilder()
                        .setRevision(wire.getExtentPack().getRevision().toBuilder().setVersionId("wrong"))).build(),
                wire.toBuilder().setReceipts(wire.getReceipts().toBuilder().setExtentRoot(packRoot)).build(),
                wire.toBuilder().setReceipts(wire.getReceipts().toBuilder().setCompleteDataObjects(2)).build(),
                wire.toBuilder().setSnapshot(wire.getSnapshot().toBuilder().setClosureProfileValue(0)).build())) {
            // A different immutable provider version is structurally a different receipt, not
            // something the codec can reject without its original durable owner. The exact root
            // is unchanged, but the original input request digest is different.
            if (bad.hasExtentPack() && bad.getExtentPack().getRevision().getVersionId().equals("wrong")) {
                assertThat(LanceBlobExtentSuccessorParent.decode(bad, catalog, ROOT, scope).wire())
                        .isNotEqualTo(wire);
                continue;
            }
            assertThatThrownBy(() -> LanceBlobExtentSuccessorParent.decode(bad, catalog, ROOT, scope))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var reservation = new SourcePublicationReservation(
                new SourceTableState(KEY, "table", ROOT, 1, 1, 3, 8193, SCHEMA_BYTES, new byte[] {1}),
                EXECUTION, intent, "_pangrova/prepared/" + intent + ".manifest", Optional.of(snapshot), scope,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var fixture = originalFixture(catalog, Optional.of(parent));
        var grant = new LanceBlobStageEvidence.Expected(
                UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001"), 100, 65536, 2 * 1024 * 1024);
        var elected = LanceOriginalInputCohort.reopenExtentSuccessor(TENANT, EXECUTION,
                DEPLOYMENT.catalog() + "." + KEY.table(), fixture.allocation(), fixture.fragments(), reservation,
                grant, decoded);
        assertThat(elected.request().rows()).isEqualTo(2);
        assertThat(elected.request().wireRequest().getClosureProfileValue()).isEqualTo(2);
        assertThat(elected.request().wireRequest().getAppendBase()).isEqualTo(wire);
        assertThat(elected.issuances()).hasSize(2);
        for (int i = 0; i < elected.issuances().size(); i++) {
            assertThat(elected.issuances().get(i).matchesOriginalSeal(
                    fixture.seals().get(i), "coordinator", "process", 1)).isTrue();
        }
        var legacy = WriteOutputBinding.parseFrom(fixture.allocation());
        var downgraded = legacy.toBuilder().setLance(legacy.getLance().toBuilder()
                .setBaseSnapshot(SourceSnapshotCodec.encode(snapshot, catalog))).build().toByteArray();
        assertThatThrownBy(() -> LanceOriginalInputCohort.reopenExtentSuccessor(TENANT, EXECUTION,
                DEPLOYMENT.catalog() + "." + KEY.table(), downgraded, fixture.fragments(), reservation, grant, parent))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> elected.request().appendParent()).isInstanceOf(IllegalArgumentException.class);
    }

    private static ExactReceipt exact(String relative, long size, String sha, String scope) {
        return new ExactReceipt(ROOT + "/" + relative, new ExactObjectRevision(StorageType.S3, scope,
                URI.create(ROOT + "/" + relative).getRawPath().substring(1), "retained", size), sha);
    }

    private static ByteString digest(String value) { return ByteString.fromHex(Sha256Digests.sha256Hex(value)); }

    private record OriginalFixture(byte[] allocation, List<byte[]> fragments, List<byte[]> seals) {}

    private static OriginalFixture originalFixture(CatalogExecutionBinding catalog) {
        return originalFixture(catalog, Optional.empty());
    }

    private static OriginalFixture originalFixture(CatalogExecutionBinding catalog,
            Optional<LanceBlobExtentSuccessorParent> parent) {
        var output = new NativeWriteAllocation(ROOT, parent.isPresent() ? NativeWriteOperation.APPEND
                : NativeWriteOperation.CREATE, parent.map(value -> value.snapshot().version()).orElse(0L), SCHEMA_BYTES,
                "blob-write", "_pangrova/write-staging/blob-write", "blob-generation", List.of("payload"));
        var logicalSchema = new Schema(List.of(
                new Field("payload", new FieldType(true, new ArrowType.Struct(), null,
                        Map.of("ARROW:extension:name", "lance.blob.v2")), List.of(
                            new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                            new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))),
                Map.of("lance.blob.managed", "true"));
        var allocation = OriginalArrowInputAllocationCodec.encode(
                OriginalArrowInputAllocationCodec.freeze(output, logicalSchema, 2, 4096, 8192, 2));
        var encoded = SerializedConnectorOutputHandle.newBuilder().setPayload(ByteString.copyFromUtf8("fixture output"))
                .addAllWriteColumnNames(output.writeColumnNames());
        encoded.setPayloadChecksum(ProtocolChecksums.sha256(encoded.getPayload()));
        var lance = LanceWriteBinding.newBuilder().setCatalog(catalog).setOutputHandle(encoded)
                .setDatasetUri(ROOT).setWriteId(output.writeId()).setGeneration(output.generation())
                .setOperation(parent.isPresent() ? LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                        : LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE)
                .setExpectedReadVersion(parent.map(value -> value.snapshot().version()).orElse(0L))
                .setSchemaFenceSha256(checksum(SCHEMA_BYTES)).setAllocationStagingPrefix(output.stagingPrefix())
                .setTransactionStagingPrefix(output.stagingPrefix()).addAllWriteColumnNames(output.writeColumnNames())
                .setOriginalInputAllocation(allocation);
        parent.ifPresent(value -> lance.setBaseSnapshot(value.wire().getSnapshot()));
        var template = WriteOutputBinding.newBuilder().setLance(lance).build();
        var fragments = new ArrayList<byte[]>();
        var seals = new ArrayList<byte[]>();
        // Reverse arrival order, so deterministic cohort order must come from the elected partitions.
        for (int partition : List.of(1, 0)) {
            var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(EXECUTION).setTaskId("blob-" + partition)
                    .setStageId(1).setPartitionId(partition).setPlanEpoch(1).setControlEpoch(1).setFencingToken(1)
                    .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                            .setOwnerIncarnation("process").setFencingToken(1))
                    .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                            .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                            .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
            var initial = TaskRequest.newBuilder().setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_WRITE)
                    .setProtocol(CanonicalProtocolIdentity.current())
                    .setDeadlineEpochMs(System.currentTimeMillis() + 300_000)
                    .setSecurity(SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(PRINCIPAL))
                    .setResourceGrant(StageResourceGrant.newBuilder().setSpillBytes(8192)
                            .setObjectStoreWriteBytes(8192))
                    .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                            .setTargetTable(DEPLOYMENT.catalog() + "." + KEY.table()).setOutputBinding(template)))
                    .build();
            String root = ROOT + "/" + NativeWriteBinder.attemptPrefix(output.stagingPrefix(), attempt)
                    + "/original-arrow";
            var scope = ProtocolChecksums.sha256(root.getBytes(StandardCharsets.UTF_8)).getDigest();
            var storage = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root)
                    .setRequireS3Version(true).setExactRevisionScopeSha256(scope).build();
            var request = OriginalArrowInputTaskPlan.bind(initial, allocation, storage);
            var issued = OriginalArrowInputTaskPlan.require(request);
            var allocationDigest = ProtocolChecksums.sha256(issued.toByteArray());
            var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(request.getProtocol()).setAttempt(attempt)
                    .setDeadlineEpochMs(request.getDeadlineEpochMs())
                    .setCanonicalRequestChecksum(checksum(CanonicalTaskAdmissionSeals.digest(request))).build();
            seals.add(seal.toByteArray());
            String uri = issued.getObjectUris(0);
            var retained = ArtifactObject.newBuilder().setObjectId("original-" + partition).setOpaqueUri(uri)
                    .setChecksum(checksum(SCHEMA_BYTES)).setRowCount(1).setSizeBytes(2048)
                    .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT).setObjectRole("TABULAR_DATA")
                    .setSourceObjectId(attempt.getTaskId()).setS3VersionId("fixture-input-" + partition)
                    .setExactRevision(ExactObjectRevisionRef.newBuilder().setProvider(
                            ExactObjectRevisionRef.Provider.PROVIDER_S3).setScopeSha256(scope)
                            .setObjectKey(URI.create(uri).getPath().substring(1))
                            .setVersionId("fixture-input-" + partition).setSizeBytes(2048));
            var fragment = LanceOriginalArrowInputFragment.newBuilder().setContractVersion(1)
                    .setTaskAttempt(attempt).setAllocationSha256(allocationDigest).setIssuedTask(issued)
                    .addObjects(retained).setRowsWritten(1).setInputBytes(2048).build();
            fragments.add(OriginalArrowInputReceiptCodec.require(request, fragment).toByteArray());
        }
        return new OriginalFixture(template.toByteArray(), List.copyOf(fragments), List.copyOf(seals));
    }

    private static Checksum checksum(byte[] digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest)).build();
    }
}
