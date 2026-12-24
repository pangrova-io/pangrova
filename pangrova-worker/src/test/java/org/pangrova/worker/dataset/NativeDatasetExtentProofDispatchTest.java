package org.pangrova.worker.dataset;

import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobExtentPackReference;
import org.pangrova.protocol.v2.LanceBlobExtentProofRequest;
import org.pangrova.protocol.v2.LanceBlobExtentProofResult;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceOssBlobReadTarget;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original Java Worker routing/response framing only; no SDK join or provider read is simulated as production. */
class NativeDatasetExtentProofDispatchTest {
    private static final String INTENT = Sha256Digests.sha256Hex("direct create");
    private static final String SCOPE = Sha256Digests.sha256Hex("provider scope");
    private static final ByteString SCHEMA = digest("schema");
    private static final UUID TX = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001");
    private static final ByteString TX_BYTES = ByteString.fromHex("102030405060708090a0b0c0d0e0f001");
    private static final LanceBlobStageEvidence.Expected GRANT =
            new LanceBlobStageEvidence.Expected(TX, 1234567, 65536, 2 * 1024 * 1024);
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setConnectorProvider("lance").setCatalogIncarnationId("incarnation")
            .setCatalogRevision(3).setConfigurationFingerprint(checksum(digest("configuration"))).build();

    @Test
    void originalPrivateOssProofUsesOnlyItsWorkerTargetAndExactResponseType() throws Exception {
        for (var provider : java.util.List.of(StorageType.S3, StorageType.OSS)) {
            var request = proofRequest(provider);
            var command = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF)
                    .setPayload(Any.pack(request)).build();
            assertThat(NativeOssBlobReadControl.isOriginal(command)).isEqualTo(provider == StorageType.OSS);
            var role = new org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment(
                    java.util.HexFormat.of().formatHex(request.getExtentRoleSha256().toByteArray()),
                    "a".repeat(64), "LANCE:" + provider.name() + ":BLOB_EXTENT_ABI49_V1:"
                            + java.util.HexFormat.of().formatHex(
                                    request.getCurrent().getRoot().getSourceScopeSha256().toByteArray()));

            assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(
                    command, java.util.Optional.empty())).isInstanceOf(IllegalStateException.class);
            NativeDatasetControlService.requireLocalExtentRole(command, java.util.Optional.of(role));
            var changed = command.toBuilder().setPayload(Any.pack(
                    request.toBuilder().setExtentRoleSha256(digest("different release")).build())).build();
            assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(
                    changed, java.util.Optional.of(role))).isInstanceOf(IllegalStateException.class);
            var foreignRole = new org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment(
                    role.acceptanceSha256(), role.inventorySha256(),
                    "LANCE:" + provider.name() + ":BLOB_EXTENT_ABI49_V1:" + "b".repeat(64));
            assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(
                    command, java.util.Optional.of(foreignRole))).isInstanceOf(IllegalStateException.class);
            // The same pre-provider gate is invoked for the selected descriptor and actual range.
            requirePlanAndReadRole(request, role);
            var result = LanceBlobExtentProofResult.newBuilder().setSdkJoined(true).setAbsent(true)
                    .setRequestSha256(ProtocolChecksums.sha256(request.toByteArray()).getDigest()).build();
            var response = RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(result)).build();
            NativeDatasetControlService.requireNativeResponse(response.toByteArray(), command);
            assertThatThrownBy(() -> NativeDatasetControlService.requireNativeResponse(response.toBuilder()
                    .setPayload(Any.pack(result.toBuilder().setRequestSha256(digest("wrong request")).build()))
                    .build().toByteArray(), command)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> NativeDatasetControlService.requireNativeResponse(response.toBuilder()
                    .setPayload(Any.pack(request)).build().toByteArray(), command)).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void originalExtentStageRequiresLocalSignedScopeForPrepareAndCandidate() throws Exception {
        for (var provider : java.util.List.of(StorageType.S3, StorageType.OSS)) {
            var proof = proofRequest(provider);
            var accepted = proof.getCurrent().getSnapshot();
            var role = new org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment(
                    "a".repeat(64), "b".repeat(64), "LANCE:" + provider.name() + ":BLOB_EXTENT_ABI49_V1:"
                            + java.util.HexFormat.of().formatHex(
                                    proof.getCurrent().getRoot().getSourceScopeSha256().toByteArray()));
            var parent = org.pangrova.protocol.v2.LanceBlobAppendBase.newBuilder()
                    .setClosureProfileValue(2).setSnapshot(accepted).build();
            var stage = org.pangrova.protocol.v2.LanceBlobStageControlRequest.newBuilder()
                    .setClosureProfileValue(2).setDatasetUri(accepted.getDatasetUri())
                    .setInput(org.pangrova.protocol.v2.LanceBlobStageInputRequest.newBuilder()
                            .setAppendBase(parent)).build();
            var prepare = RuntimeCommand.newBuilder()
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE)
                    .setPayload(Any.pack(stage)).build();
            var candidate = prepare.toBuilder()
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE)
                    .setPayload(Any.pack(org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest.newBuilder()
                            .setStage(stage.toBuilder().clearInput())
                            .setSelection(org.pangrova.protocol.v2.LanceBlobCandidateSelection.newBuilder()
                                    .setAppendBase(parent)).build())).build();
            var later = prepare.toBuilder()
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT)
                    .setPayload(Any.pack(stage.toBuilder().clearInput().build())).build();
            var wrongRole = new org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment(
                    role.acceptanceSha256(), role.inventorySha256(),
                    "LANCE:" + provider.name() + ":BLOB_EXTENT_ABI49_V1:" + "c".repeat(64));
            for (var command : java.util.List.of(prepare, candidate, later)) {
                NativeDatasetControlService.requireLocalExtentRole(command, java.util.Optional.of(role));
                assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(
                        command, java.util.Optional.empty())).isInstanceOf(IllegalStateException.class);
            }
            for (var command : java.util.List.of(prepare, candidate)) {
                assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(
                        command, java.util.Optional.of(wrongRole))).isInstanceOf(IllegalStateException.class);
            }
            var legacySource = SourceSnapshotCodec.decodeExtent(accepted, accepted.getCatalog());
            var first = parent.toBuilder().setClosureProfileValue(0)
                    .setSnapshot(SourceSnapshotCodec.encode(legacySource, accepted.getCatalog())).build();
            NativeDatasetControlService.requireLocalExtentRole(prepare.toBuilder().setPayload(Any.pack(
                    stage.toBuilder().setInput(stage.getInput().toBuilder().setAppendBase(first)).build())).build(),
                    java.util.Optional.of(role));
            NativeDatasetControlService.requireLocalExtentRole(prepare.toBuilder().setPayload(Any.pack(
                    stage.toBuilder().setClosureProfileValue(0).build())).build(), java.util.Optional.empty());
        }
    }

    private static void requirePlanAndReadRole(LanceBlobExtentProofRequest request,
            org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment role) throws Exception {
        var selection = org.pangrova.protocol.v2.LanceBlobSelection.newBuilder().setClosureProfileValue(2)
                .setAcceptedSnapshot(request.getCurrent().getSnapshot())
                .setExtentRoleSha256(request.getExtentRoleSha256()).build();
        var plan = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN)
                .setPayload(Any.pack(org.pangrova.protocol.v2.LanceBlobPlanRequest.newBuilder()
                        .setSelection(selection).build())).build();
        var read = plan.toBuilder().setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ)
                .setPayload(Any.pack(org.pangrova.protocol.v2.LanceBlobReadRequest.newBuilder()
                        .setSelection(selection).build())).build();
        for (var command : java.util.List.of(plan, read)) {
            NativeDatasetControlService.requireLocalExtentRole(command, java.util.Optional.of(role));
            assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(
                    command, java.util.Optional.empty())).isInstanceOf(IllegalStateException.class);
        }
    }

    private static LanceBlobExtentProofRequest proofRequest(StorageType provider) {
        String uri = provider.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/db/t";
        String intent = Sha256Digests.sha256Hex("intent");
        String scope = Sha256Digests.sha256Hex("provider");
        var deployment = new SourceCatalogDeployment("lake", "incarnation", 3);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider("lance").setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var snapshot = new AcceptedSourceSnapshot(deployment, "tenant", "table", 9, uri, 2,
                "_pangrova/prepared/" + intent + ".manifest", digest("manifest").toByteArray(),
                digest("schema").toByteArray(), 64, "V2", intent, 3, scope);
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(2).setRows(4096)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(snapshot)))
                .setPublicationIntentSha256(ByteString.fromHex(intent)).setDataObjects(1).setDataBytes(100)
                .setBlobFieldId(0).setRowRootSha256(digest("rows")).setMemberRootSha256(digest("members"))
                .setPackIndexSha256(digest("index")).setPackIndexBytes(12).setPackBytes(100)
                .setPackSha256(digest("pack")).build();
        String path = "_pangrova/blob-extents/" + intent + "/" + Sha256Digests.sha256Hex("pack") + ".bin";
        var pack = new ExactReceipt(uri + "/" + path, new ExactObjectRevision(provider, scope, "db/t/" + path,
                "fixture-pack-version", 100), Sha256Digests.sha256Hex("pack"));
        var request = LanceBlobExtentProofRequest.newBuilder().setCatalog(catalog)
                .setExtentRoleSha256(digest("extent role"))
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader"))
                .setExecutionId("query").setControlEpoch(1).setDeadlineEpochMs(1000)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("process").setFencingToken(1))
                .setCurrent(LanceBlobExtentPackReference.newBuilder().setSnapshot(
                        SourceSnapshotCodec.encodeExtent(snapshot, catalog)).setRoot(root)
                        .setPack(org.pangrova.protocol.v2.LanceReadObjectReceipt.newBuilder().setRelativePath(path)
                                .setRevision(ObjectRevisionCodec.encode(pack.revision()))
                                .setContentSha256(ProtocolChecksums.sha256("pack".getBytes(
                                        java.nio.charset.StandardCharsets.UTF_8)))))
                .setRelativePath("data/carrier.lance");
        if (provider == StorageType.OSS) {
            request.setOriginalOssBlobTarget(LanceOssBlobReadTarget.newBuilder().setWorkerId("worker")
                    .setWorker(WorkerExecutionIdentity.newBuilder()
                            .setAdmissionDomainId("00000000-0000-0000-0000-000000000005")
                            .setIncarnationId("00000000-0000-0000-0000-000000000006")));
        }
        return request.build();
    }

    private static ByteString digest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }

    @Test
    void directCreateRequiresExactSignedGenesisBeforeProviderAccess() throws Exception {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var reservation = reservation(provider);
            var origin = LanceBlobExtentProfile.genesis(reservation, CATALOG);
            var input = input(origin);
            var stage = prepare(reservation, input);
            var role = new org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment(
                    "a".repeat(64), "b".repeat(64), "LANCE:" + provider.name()
                    + ":BLOB_EXTENT_ABI49_V1:" + java.util.HexFormat.of().formatHex(origin.stableScope().toByteArray()));
            var command = RuntimeCommand.newBuilder()
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE)
                    .setPayload(Any.pack(stage)).build();
            NativeDatasetControlService.requireLocalExtentRole(command, Optional.of(role));
            assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(
                    command, Optional.empty())).isInstanceOf(IllegalStateException.class);
            for (var bad : List.of(
                    stage.toBuilder().clearInput().build(),
                    stage.toBuilder().setClosureProfileValue(0).build(),
                    stage.toBuilder().setInput(input.toBuilder().setAppendBase(
                            org.pangrova.protocol.v2.LanceBlobAppendBase.getDefaultInstance())).build(),
                    stage.toBuilder().setInput(input.toBuilder().setCreateReservation(
                            origin.reservation().toBuilder().setTableId("wrong"))).build(),
                    stage.toBuilder().setInput(input.toBuilder().setCreateReservation(
                            origin.reservation().toBuilder().setTenantId("wrong"))).build(),
                    stage.toBuilder().setInput(input.toBuilder().setAllocation(input.getAllocation().toBuilder()
                            .setDatasetSchemaFenceSha256(checksum(digest("wrong schema"))))).build(),
                    stage.toBuilder().setCatalog(CATALOG.toBuilder().setCatalogIncarnationId("wrong")).build(),
                    stage.toBuilder().setDatasetUri((provider == StorageType.S3 ? "oss" : "s3")
                            + "://bucket/db/t").build())) {
                assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(
                        command.toBuilder().setPayload(Any.pack(bad)).build(), Optional.of(role)))
                        .isInstanceOf(RuntimeException.class);
            }
            var wrongRole = new org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.ExtentEnrollment(
                    role.acceptanceSha256(), role.inventorySha256(),
                    "LANCE:" + provider.name() + ":BLOB_EXTENT_ABI49_V1:" + "c".repeat(64));
            assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(
                    command, Optional.of(wrongRole))).isInstanceOf(IllegalStateException.class);
            var observer = command.toBuilder()
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE)
                    .setPayload(Any.pack(org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest.newBuilder()
                            .setStage(stage.toBuilder().clearInput())
                            .setSelection(org.pangrova.protocol.v2.LanceBlobCandidateSelection.newBuilder()
                                    .setCreateReservation(origin.reservation())
                                    .setInventory(org.pangrova.protocol.v2.LanceBlobStageInventory.newBuilder()
                                            .setPhysicalSchemaSha256(SCHEMA))).build())).build();
            NativeDatasetControlService.requireLocalExtentRole(observer, Optional.of(role));
            assertThatThrownBy(() -> NativeDatasetControlService.requireLocalExtentRole(observer, Optional.empty()))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    private static LanceBlobStageInputRequest input(LanceBlobExtentStageSeal.Genesis origin) {
        return LanceBlobStageInputRequest.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(INTENT)).setTransactionUuid(TX_BYTES)
                .setTimestampNanos(GRANT.timestampNanos()).setStageBytes(GRANT.stageBytes())
                .setMetadataBytes(GRANT.metadataBytes()).setRows(2).setInputObjectBytes(16)
                .setCreateReservation(origin.reservation()).setAllocation(OriginalArrowInputAllocation.newBuilder()
                        .setMaximumRows(4096).setDatasetSchemaFenceSha256(checksum(SCHEMA))).build();
    }

    private static LanceBlobStageControlRequest prepare(SourcePublicationReservation reservation,
            LanceBlobStageInputRequest input) {
        return LanceBlobStageControlRequest.newBuilder().setClosureProfileValue(2).setCatalog(CATALOG)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("fixture"))
                .setExecutionId("execution").setControlEpoch(1).setDeadlineEpochMs(9999999999999L)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("incarnation").setFencingToken(1))
                .setInvocationId("b".repeat(32)).setRequestSha256(ProtocolChecksums.sha256(input.toByteArray()).getDigest())
                .setPublicationIntentSha256(ByteString.fromHex(INTENT)).setExactRevisionScopeSha256(ByteString.fromHex(SCOPE))
                .setDatasetUri(reservation.base().datasetUri()).setInput(input).build();
    }

    private static SourcePublicationReservation reservation(StorageType provider) {
        String uri = provider.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/db/t";
        var base = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")),
                "table", uri, 9, 1, 0, 0, SCHEMA.toByteArray(), new byte[]{1});
        return new SourcePublicationReservation(base, "execution", INTENT, "_pangrova/prepared/" + INTENT + ".manifest",
                Optional.empty(), SCOPE, SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    private static Checksum checksum(ByteString value) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(value).build();
    }
}
