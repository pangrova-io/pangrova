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
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real canonical task and elected-input framing; typed parent and FILE provider custody are fixture evidence only. */
class LanceOriginalInputExtentFileCohortTest {
    private static final String SCOPE = Sha256Digests.sha256Hex("scope");
    private static final String PREVIOUS = Sha256Digests.sha256Hex("parent");
    private static final String NEXT = Sha256Digests.sha256Hex("next");
    private static final ByteString SCHEMA = digest("schema");
    private static final long FILE_BYTES = 24;
    private static final long WINNER_BYTES = 2048;

    @Test
    void originalTypedDestinationKeepsTheSameSeparateFileAndSingletonWinner() {
        var f = fixture();
        var elected = reopen(f, List.of(f.winner().toByteArray()), grant(65536));
        var input = elected.request().wireRequest();
        assertThat(input.getRows()).isOne();
        assertThat(input.getWinnersList()).containsExactly(f.winner());
        assertThat(input.getAllocation().getRetainedFile()).isEqualTo(f.file().wire());
        assertThat(input.getAppendBase()).isEqualTo(f.parent().wire());
        assertThat(input.getClosureProfileValue()).isEqualTo(2);
        assertThat(input.hasCreateReservation()).isFalse();
        assertThat(elected.issuances()).hasSize(1);
        assertThat(LanceOriginalInputCohort.retainedFile(f.binding().toByteArray(), "execution", "tenant")
                .orElseThrow().revision()).isEqualTo(f.file().revision());
    }

    @Test
    void originalCohortRejectsDuplicateWinnerOrInsufficientCombinedReadBudget() {
        var f = fixture();
        var receipt = f.winner().toByteArray();
        assertThatThrownBy(() -> reopen(f, List.of(receipt, receipt), grant(65536)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> reopen(f, List.of(receipt), grant(WINNER_BYTES + FILE_BYTES - 1)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("singleton winner");
    }

    private static LanceOriginalInputCohort.ElectedInputs reopen(Fixture f, List<byte[]> receipts,
            LanceBlobStageEvidence.Expected grant) {
        return LanceOriginalInputCohort.reopenExtentSuccessor("tenant", "execution", "lake.db.media",
                f.binding().toByteArray(), receipts, f.reservation(), grant, f.parent());
    }

    private static LanceBlobStageEvidence.Expected grant(long bytes) {
        return new LanceBlobStageEvidence.Expected(UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f003"),
                1234, bytes, 65536);
    }

    private static Fixture fixture() {
        var deployment = new SourceCatalogDeployment("lake", "incarnation", 1);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider("lance").setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1}))
                .build();
        var destination = accepted(deployment, "media", PREVIOUS, "s3://bucket/media");
        var parent = parent(destination, catalog);
        var table = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")),
                destination.tableId(), destination.datasetUri(), destination.generation(),
                2, destination.version(), parent.rows(), SCHEMA.toByteArray(), new byte[]{1});
        var reservation = new SourcePublicationReservation(table, "execution", NEXT,
                "_pangrova/prepared/" + NEXT + ".manifest", Optional.of(destination), SCOPE,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var source = accepted(deployment, "source", Sha256Digests.sha256Hex("file source"), "s3://bucket/source");
        var file = file(source, catalog);
        var allocation = new NativeWriteAllocation(destination.datasetUri(), NativeWriteOperation.APPEND, 1,
                SCHEMA.toByteArray(), "write", "_pangrova/write-staging/write", "generation",
                List.of("id", "payload"));
        var schema = new Schema(List.of(
                new Field("id", FieldType.notNullable(new ArrowType.Int(64, true)), List.of()),
                new Field("payload", new FieldType(true, new ArrowType.Struct(), null,
                        Map.of("ARROW:extension:name", "lance.blob.v2")), List.of(
                            new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                            new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))),
                Map.of("lance.blob.managed", "true"));
        var original = OriginalArrowInputAllocationCodec.encode(
                OriginalArrowInputAllocationCodec.freeze(allocation, schema, 1, 4096, 8192, 1));
        var handle = SerializedConnectorOutputHandle.newBuilder()
                .setPayload(ByteString.copyFromUtf8("fixture handle")).addAllWriteColumnNames(allocation.writeColumnNames());
        handle.setPayloadChecksum(ProtocolChecksums.sha256(handle.getPayload()));
        var lance = LanceWriteBinding.newBuilder().setCatalog(catalog).setOutputHandle(handle)
                .setDatasetUri(allocation.datasetUri()).setWriteId(allocation.writeId()).setGeneration(allocation.generation())
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND).setExpectedReadVersion(1)
                .setSchemaFenceSha256(NativeDatasetReadReceiptCodec.checksum(
                        java.util.HexFormat.of().formatHex(SCHEMA.toByteArray())))
                .setAllocationStagingPrefix(allocation.stagingPrefix()).addAllWriteColumnNames(allocation.writeColumnNames())
                .setBaseSnapshot(SourceSnapshotCodec.encodeExtent(destination, catalog)).setOriginalInputAllocation(original);
        var binding = OriginalArrowInputAllocationCodec.attachRetainedFile(
                WriteOutputBinding.newBuilder().setLance(lance).build(), file);
        var winner = winner(binding, allocation, catalog);
        return new Fixture(reservation, parent, file, binding, winner);
    }

    private static LanceOriginalArrowInputFragment winner(WriteOutputBinding binding, NativeWriteAllocation owner,
            CatalogExecutionBinding catalog) {
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("execution").setTaskId("worker-task")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("process").setFencingToken(1)).build();
        var grant = StageResourceGrant.newBuilder().setSpillBytes(8192 + FILE_BYTES)
                .setObjectStoreReadBytes(FILE_BYTES).setObjectStoreWriteBytes(8192);
        var request = TaskRequest.newBuilder().setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("user"))
                .setResourceGrant(grant).setExecutionOptions(TaskExecutionOptions.newBuilder()
                        .setWrite(WriteTaskOptions.newBuilder().setOutputBinding(binding))).build();
        String root = owner.datasetUri() + "/" + NativeWriteBinder.attemptPrefix(owner.stagingPrefix(), attempt)
                + "/original-arrow";
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root)
                .setRequireS3Version(true).setExactRevisionScopeSha256(ByteString.fromHex(SCOPE)).build();
        var issued = OriginalArrowInputTaskPlan.require(OriginalArrowInputTaskPlan.bind(request,
                binding.getLance().getOriginalInputAllocation(), authority));
        String uri = issued.getObjectUris(0);
        var object = ArtifactObject.newBuilder().setObjectId("original-0").setOpaqueUri(uri)
                .setChecksum(ProtocolChecksums.sha256(new byte[]{2})).setRowCount(1).setSizeBytes(WINNER_BYTES)
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT).setObjectRole("TABULAR_DATA")
                .setSourceObjectId(attempt.getTaskId()).setS3VersionId("immutable")
                .setExactRevision(ExactObjectRevisionRef.newBuilder().setProvider(
                        ExactObjectRevisionRef.Provider.PROVIDER_S3).setScopeSha256(ByteString.fromHex(SCOPE))
                        .setObjectKey(URI.create(uri).getPath().substring(1)).setVersionId("immutable")
                        .setSizeBytes(WINNER_BYTES));
        return LanceOriginalArrowInputFragment.newBuilder().setContractVersion(1).setTaskAttempt(attempt)
                .setAllocationSha256(ProtocolChecksums.sha256(issued.toByteArray())).addObjects(object)
                .setRowsWritten(1).setInputBytes(WINNER_BYTES).setIssuedTask(issued).build();
    }

    private static LanceBlobExtentSuccessorParent parent(AcceptedSourceSnapshot snapshot,
            CatalogExecutionBinding catalog) {
        var packSha = digest("root pack");
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(1).setRows(2)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(snapshot)))
                .setPublicationIntentSha256(ByteString.fromHex(PREVIOUS)).setBlobFieldId(0)
                .setDataObjects(1).setDataBytes(2000).setRowRootSha256(digest("rows"))
                .setMemberRootSha256(digest("members")).setPackIndexSha256(digest("index"))
                .setPackIndexBytes(64).setPackBytes(100).setPackSha256(packSha).build();
        var manifest = exact(snapshot, snapshot.manifestRelativePath(), snapshot.manifestSize(), digest("manifest"));
        var pack = exact(snapshot, "_pangrova/blob-extents/" + PREVIOUS + "/"
                + Sha256Digests.sha256Hex("root pack") + ".bin", 100, packSha);
        return LanceBlobExtentSuccessorParent.original(snapshot,
                AcceptedSourceClosure.extentPack(snapshot, manifest, root, pack), digest("semantic"), catalog);
    }

    private static CatalogObjectMembership.ExactReceipt exact(AcceptedSourceSnapshot source, String path,
            long bytes, ByteString digest) {
        String uri = source.datasetUri() + "/" + path;
        return new CatalogObjectMembership.ExactReceipt(uri, new ExactObjectRevision(StorageType.S3,
                SCOPE, URI.create(uri).getPath().substring(1), "original", bytes),
                java.util.HexFormat.of().formatHex(digest.toByteArray()));
    }

    private static AcceptedSourceSnapshot accepted(SourceCatalogDeployment deployment, String table,
            String fingerprint, String uri) {
        return new AcceptedSourceSnapshot(deployment, "tenant", table, 1, uri, 1,
                "_pangrova/prepared/" + fingerprint + ".manifest", digest("manifest").toByteArray(),
                SCHEMA.toByteArray(), 64, "V2", fingerprint, deployment.revision(), SCOPE);
    }

    private static OriginalRetainedFile file(AcceptedSourceSnapshot source, CatalogExecutionBinding catalog) {
        var now = Instant.now();
        var owner = new ExecutionAnchor("execution", "coordinator", "process", 1, now, now.plusSeconds(60));
        var key = new SourceTableKey("tenant", new SchemaTableName("db", source.tableId()));
        var publication = UUID.randomUUID();
        var sha = Sha256Digests.sha256Hex("source bytes");
        var uri = "pangrova-blob://exact/" + Sha256Digests.sha256Hex("tenant") + "/" + publication + "/"
                + UUID.randomUUID() + "/" + Sha256Digests.sha256Hex("source path") + "/" + sha;
        var row = new StageFileSnapshotAuthority.Selection(key, source, owner, "content", publication,
                Sha256Digests.sha256Hex(uri), sha, FILE_BYTES, "application/octet-stream");
        var revision = new ExactObjectRevision(StorageType.S3, SCOPE, "files/original", "immutable", FILE_BYTES);
        return new StageFileSnapshotAuthority.Publication(key, source, owner, "content", publication, catalog,
                "payload").freeze(row, revision, uri);
    }

    private static ByteString digest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }

    private record Fixture(SourcePublicationReservation reservation, LanceBlobExtentSuccessorParent parent,
            OriginalRetainedFile file, WriteOutputBinding binding, LanceOriginalArrowInputFragment winner) {}
}
