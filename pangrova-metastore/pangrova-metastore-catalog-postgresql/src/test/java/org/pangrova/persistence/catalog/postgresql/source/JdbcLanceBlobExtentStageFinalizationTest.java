package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.LanceBlobExtentInventory;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobLegacyMemberOrigin;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.catalog.LanceBlobStageMemberCodec;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL original stage-owner operations; provider receipt bytes here are a synthetic fixture. */
class JdbcLanceBlobExtentStageFinalizationTest {
    @Test
    void originalS3StageFinalizesExactlyOneTerminalPack() throws Exception {
        verify(MigratedPostgres.create(), false);
    }

    @Test
    void originalOssStageFinalizesExactlyOneTerminalPack() throws Exception {
        verify(MigratedPostgres.create(), true);
    }

    static void verify(DataSource source, boolean oss) throws Exception {
        String legacy = JdbcSourceJoinedPreparationIntegrationTest.createAcceptedLegacyBlobFixture(source, oss);
        try (var connection = source.getConnection()) {
            var reference = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(connection, legacy);
            String intent = Sha256Digests.sha256Hex("actual DAO extent fixture " + oss);
            var candidate = JdbcLanceBlobExtentClosureMigrationTest.reserve(connection, legacy, intent,
                    "actual-dao-finalization-" + oss, 1);
            JdbcLanceBlobExtentClosureMigrationTest.enroll(connection, candidate, 2);
            var reservation = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(connection, reference,
                    candidate.id(), candidate.execution());
            var invocation = issue(connection, candidate);
            connection.setAutoCommit(false);
            var origins = JdbcLanceBlobExtentParents.originalLegacyOrigins(connection, reservation);
            var prior = origins.prior();
            var stage = JdbcLanceBlobStages.reopenExtentStage(connection, reservation).orElseThrow();
            assertThat(stage.invocation()).usingRecursiveComparison().isEqualTo(invocation);
            var initial = initial(candidate, prior, reservation.base().schemaSha256());
            var proof = JdbcLanceBlobStages.observeExtentInitial(connection, reservation, invocation, prior,
                    initial.toByteArray());
            assertThat(JdbcLanceBlobStages.observeExtentInitial(connection, reservation, invocation, prior,
                    initial.toByteArray()).rawSha256()).isEqualTo(proof.rawSha256());
            assertThatThrownBy(() -> JdbcLanceBlobStages.verifiedExtentPrefix(connection, reservation, invocation, prior))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(JdbcLanceBlobStages.progress(connection, reservation, 0).state())
                    .isEqualTo(CatalogWriteObjectState.RESERVED);
            var receipts = new ArrayList<ExactReceipt>();
            for (int ordinal = 0; ordinal < initial.getMembersCount(); ordinal++) {
                receipts.add(verifyMember(connection, reservation, initial.getMembers(ordinal), ordinal));
            }
            var prefix = JdbcLanceBlobStages.verifiedExtentPrefix(connection, reservation, invocation, prior);
            assertThat(prefix.verified()).containsExactlyElementsOf(receipts);
            assertThat(prefix.terminal()).isEmpty();
            var terminal = terminal(candidate, prior, proof, receipts, reservation);
            var finalResult = JdbcLanceBlobStages.finalizeExtent(connection, reservation, invocation, prior,
                    terminal.toByteArray());
            assertThat(finalResult.inventory()).isEqualTo(terminal);
            assertThat(JdbcLanceBlobStages.finalizeExtent(connection, reservation, invocation, prior,
                    terminal.toByteArray()).inventory()).isEqualTo(terminal);
            assertThat(JdbcLanceBlobStages.observeExtentInitial(connection, reservation, invocation, prior,
                    initial.toByteArray()).rawSha256()).isEqualTo(proof.rawSha256());
            assertThatThrownBy(() -> JdbcLanceBlobStages.finalizeExtent(connection, reservation, invocation, prior,
                    terminal.toBuilder().setVerifiedPrefixReceiptsSha256(digest("changed")).build().toByteArray()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(JdbcLanceBlobStages.reopenExtentInventory(connection, reservation)
                    .map(LanceBlobExtentInventory::inventory)).contains(terminal);
            assertThat(JdbcLanceBlobStages.progress(connection, reservation, 3).state())
                    .isEqualTo(CatalogWriteObjectState.RESERVED);
            var retirement = LanceBlobStageControlResult.newBuilder()
                    .setInvocationId(invocation.invocationId()).setRequestSha256(
                            ByteString.copyFrom(invocation.requestSha256()))
                    .setState(LanceBlobStageControlResult.State.RETIRED).build().toByteArray();
            assertThatThrownBy(() -> JdbcLanceBlobStages.retireExtent(connection, reservation,
                    invocation, prior, retirement)).isInstanceOf(IllegalStateException.class);
            verifyMember(connection, reservation, terminal.getMembers(3), 3);
            assertThat(JdbcLanceBlobStages.retireExtent(connection, reservation, invocation, prior, retirement))
                    .isEqualTo(retirement);
            assertThat(JdbcLanceBlobStages.retireExtent(connection, reservation, invocation, prior, retirement))
                    .isEqualTo(retirement);
            assertThatThrownBy(() -> JdbcLanceBlobStages.finalizeExtent(connection, reservation, invocation,
                    prior, terminal.toByteArray())).isInstanceOf(IllegalStateException.class);
            verifyObserverAndPreparation(connection, reservation, stage, origins, terminal);
            connection.commit();
        }
    }

    /** Actual original SQL owner and canonical selected observer protocol; deliberately synthetic provider/SDK ACK. */
    private static void verifyObserverAndPreparation(Connection c,
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
            LanceBlobStageAuthority.StageGrant stage, JdbcLanceBlobExtentParents.LegacyOrigins origins,
            LanceBlobStageInventory terminal) throws SQLException {
        var reference = reservation.baseSnapshot().orElseThrow();
        var deployment = reference.deployment();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setConnectorProvider("lance").setCatalogIncarnationId(deployment.incarnation())
                .setCatalogRevision(deployment.revision()).setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1}))
                .build();
        var allocation = OriginalArrowInputAllocation.newBuilder().setMaximumRows(1).build();
        var binding = WriteOutputBinding.newBuilder().setLance(LanceWriteBinding.newBuilder().setCatalog(catalog)
                .setDatasetUri(reference.datasetUri()).setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setExpectedReadVersion(reference.version()).setBaseSnapshot(SourceSnapshotCodec.encode(reference, catalog))
                .setSchemaFenceSha256(ProtocolChecksums.sha256(reference.schemaSha256()).toBuilder()
                        .setDigest(ByteString.copyFrom(reference.schemaSha256())))
                .setOriginalInputAllocation(allocation)).build();
        var parent = JdbcLanceBlobParents.original(c, reservation, binding.toByteArray()).orElseThrow();
        var wireParent = parent.wire().toBuilder();
        for (int i = 0; i < origins.members().size(); i++) {
            var origin = origins.members().get(i);
            wireParent.addLegacyOrigins(LanceBlobLegacyMemberOrigin.newBuilder()
                    .setRelativePath(parent.wire().getReceipts().getObjects(i).getRelativePath())
                    .setRole(origin.roleNumber()).setCreatedVersion(origin.version())
                    .setCreatedIntentSha256(ByteString.copyFrom(java.util.HexFormat.of().parseHex(origin.membershipId()))));
        }
        var input = new LanceBlobStageAuthority.ExtentInput(new LanceOriginalInputCohort.InputRequest(
                LanceBlobStageInputRequest.newBuilder().setClosureProfileValue(2).setRows(1)
                        .setAppendBase(wireParent).setAllocation(allocation).build(), reference.datasetUri()), origins.prior());
        var selection = JdbcLanceBlobStages.extentSelection(c, reservation, input);
        var invocation = stage.invocation();
        var control = LanceBlobStageControlRequest.newBuilder().setClosureProfileValue(2).setCatalog(catalog)
                .setSecurity(SecurityContext.newBuilder().setTenantId(reference.tenant()).setPrincipal("fixture"))
                .setExecutionId(reservation.executionId()).setControlEpoch(1).setDeadlineEpochMs(9999999999999L)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("process").setFencingToken(1))
                .setInvocationId(invocation.invocationId()).setRequestSha256(ByteString.copyFrom(invocation.requestSha256()))
                .setDatasetUri(reference.datasetUri()).setExactRevisionScopeSha256(ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(reservation.exactRevisionScopeSha256())))
                .setPublicationIntentSha256(ByteString.copyFrom(java.util.HexFormat.of().parseHex(reservation.fingerprint()))).build();
        var request = LanceBlobCandidateObserveRequest.newBuilder().setStage(control)
                .setSelection(selection.wireSelection()).build();
        var call = LanceBlobCandidateCodec.observerCall(request, WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                .setIncarnationId("00000000-0000-0000-0000-000000000002").build());
        var owner = new ExecutionAnchor(reservation.executionId(), "coordinator", "process", 1,
                java.time.Instant.now(), java.time.Instant.now().plusSeconds(120));
        assertThatThrownBy(() -> JdbcLanceBlobPublication.prepareExtent(c, deployment, reservation, stage, input))
                .isInstanceOf(IllegalStateException.class);
        var grant = JdbcLanceBlobStages.issueExtentObserver(c, reservation, owner, call, "https://observer.invalid", input);
        assertThat(grant.firstDispatch()).isTrue();
        assertThat(JdbcLanceBlobStages.issueExtentObserver(c, reservation, owner, call, "https://observer.invalid", input)
                .firstDispatch()).isFalse();
        var issued = call.issue(grant.invocation());
        var result = LanceBlobCandidateObserveResult.newBuilder().setClosureProfileValue(2).setSdkJoined(true)
                .setOriginalObserver(issued.getOriginalObserver())
                .setSelectionSha256(ProtocolChecksums.sha256(selection.wireSelection().toByteArray()).getDigest())
                .setInventorySha256(terminal.getInventorySha256()).setPhysicalSchemaSha256(terminal.getPhysicalSchemaSha256())
                .setSemanticSchemaSha256(terminal.getSemanticSchemaSha256()).setRows(terminal.getRows())
                .addFieldRows(LanceBlobCandidateObserveResult.FieldRows.newBuilder()
                        .setFieldId(terminal.getBlobFieldIds(0)).setExtentRoot(terminal.getProducerExtentRoot())).build();
        var wrong = result.toBuilder().setFieldRows(0, result.getFieldRows(0).toBuilder().setExtentRoot(
                terminal.getProducerExtentRoot().toBuilder().setMemberRootSha256(digest("wrong root")))).build();
        assertThatThrownBy(() -> JdbcLanceBlobStages.observeExtentCandidate(c, reservation, grant.invocation(),
                call, wrong.toByteArray(), input)).isInstanceOf(IllegalArgumentException.class);
        assertThat(JdbcLanceBlobStages.extentCandidate(c, reservation, input)).isEmpty();
        assertThat(JdbcLanceBlobStages.observeExtentCandidate(c, reservation, grant.invocation(), call,
                result.toByteArray(), input).result()).isEqualTo(result);
        assertThat(JdbcLanceBlobStages.observeExtentCandidate(c, reservation, grant.invocation(), call,
                result.toByteArray(), input).result()).isEqualTo(result);
        var prepared = JdbcLanceBlobPublication.prepareExtent(c, deployment, reservation, stage, input);
        assertThat(prepared.rows()).isEqualTo(terminal.getRows());
        assertThat(JdbcLanceBlobPublication.prepareExtent(c, deployment, reservation, stage, input).candidate())
                .usingRecursiveComparison().isEqualTo(prepared.candidate());
    }

    private static SourcePrepareInvocation issue(Connection c,
            JdbcLanceBlobExtentClosureMigrationTest.ExtentCandidate candidate) throws SQLException {
        byte[] requestDigest = Sha256Digests.sha256().digest("same original request".getBytes(StandardCharsets.UTF_8));
        execute(c, """
                INSERT INTO managed_source_prepare_invocations(invocation_id,fingerprint,execution_id,page_index,
                    after_path,worker_endpoint,request_sha256,issued_owner_id,issued_owner_incarnation,
                    issued_owner_token,state,issued_at)
                VALUES(?,?,?,0,'','https://producer.invalid',?,'coordinator','process',1,'ISSUED',clock_timestamp())
                """, candidate.producer(), candidate.id(), candidate.execution(), requestDigest);
        execute(c, """
                INSERT INTO managed_lance_blob_stages(fingerprint,invocation_id,transaction_uuid,timestamp_nanos,
                    stage_bytes,metadata_bytes) VALUES(?,?,?,1,65536,2097152)
                """, candidate.id(), candidate.producer(), candidate.txn());
        return new SourcePrepareInvocation(candidate.execution(), candidate.id(), candidate.producer(), 0, "",
                "https://producer.invalid", requestDigest);
    }

    private static ExactReceipt verifyMember(Connection c,
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation, Member member, int ordinal)
            throws SQLException {
        var target = LanceBlobStageMemberCodec.target(reservation.base().datasetUri(),
                reservation.exactRevisionScopeSha256(), member);
        var version = target.acknowledged("actual-fixture-version-" + ordinal);
        JdbcLanceBlobStages.start(c, reservation, ordinal);
        assertThatThrownBy(() -> JdbcLanceBlobStages.start(c, reservation, ordinal))
                .isInstanceOf(IllegalStateException.class);
        JdbcLanceBlobStages.acknowledge(c, reservation, ordinal, version);
        assertThat(JdbcLanceBlobStages.acknowledged(c, reservation, ordinal)).contains(version);
        assertThatThrownBy(() -> JdbcLanceBlobStages.confirm(c, reservation, ordinal,
                target.acknowledged("other-version"), java.util.HexFormat.of().formatHex(member.getSha256().toByteArray())))
                .isInstanceOf(IllegalStateException.class);
        return JdbcLanceBlobStages.confirm(c, reservation, ordinal, version,
                java.util.HexFormat.of().formatHex(member.getSha256().toByteArray()));
    }

    private static LanceBlobStageInventory initial(JdbcLanceBlobExtentClosureMigrationTest.ExtentCandidate candidate,
            LanceBlobExtentStageSeal.PriorExtent prior, byte[] schema) {
        var b = LanceBlobStageInventory.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(candidate.id()))
                .setTransactionUuid(ByteString.copyFrom(ByteBuffer.allocate(16)
                        .putLong(candidate.txn().getMostSignificantBits())
                        .putLong(candidate.txn().getLeastSignificantBits()).array()))
                .setTimestampNanos(1).setVersion(prior.version() + 1).setRows(candidate.rows())
                .addBlobFieldIds(prior.field()).setPhysicalSchemaSha256(ByteString.copyFrom(schema))
                .setSemanticSchemaSha256(prior.semanticSchema()).setProducerExtentRowRootSha256(digest("row root"))
                .addMembers(member(Member.Role.MANIFEST, candidate.manifest(), 3))
                .addMembers(member(Member.Role.TRANSACTION, "_transactions/" + prior.version() + "-"
                        + candidate.txn() + ".txn", 2))
                .addMembers(member(Member.Role.DATA, "data/" + candidate.id() + ".lance", 123)).setTotalBytes(128);
        return b.setInventorySha256(inventoryDigest(b.getMembersList(), false)).build();
    }

    private static LanceBlobStageInventory terminal(JdbcLanceBlobExtentClosureMigrationTest.ExtentCandidate candidate,
            LanceBlobExtentStageSeal.PriorExtent prior, LanceBlobExtentStageSeal.Initial initial,
            List<ExactReceipt> receipts, org.pangrova.connector.api.metadata.SourcePublicationReservation reservation) {
        var packSha = digest("bounded fixture pack");
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(prior.version() + 1)
                .setRows(candidate.rows()).setSourceScopeSha256(prior.stableScope())
                .setPublicationIntentSha256(ByteString.fromHex(candidate.id())).setBlobFieldId(prior.field())
                .setDataObjects(prior.objects() + 1).setDataBytes(prior.bytes() + 123).setRowRootSha256(digest("row root"))
                .setMemberRootSha256(digest("member root")).setPackIndexSha256(digest("index"))
                .setPackIndexBytes(20).setPackBytes(100).setPackSha256(packSha).setParentPackSha256(prior.packSha256());
        var b = initial.inventory().toBuilder().addMembers(Member.newBuilder().setRole(Member.Role.EXTENT_PACK)
                .setRelativePath("_pangrova/blob-extents/" + candidate.id() + "/"
                        + Sha256Digests.sha256Hex("bounded fixture pack") + ".bin").setSizeBytes(100).setSha256(packSha))
                .setProducerExtentRoot(root).setOriginalInitialInventorySha256(initial.rawSha256())
                .setVerifiedPrefixReceiptsSha256(LanceBlobExtentStageSeal.receiptDigest(
                        LanceBlobExtentStageSeal.request(reservation, initial, receipts)))
                .setTotalBytes(initial.inventory().getTotalBytes() + 100);
        return b.setInventorySha256(inventoryDigest(b.getMembersList(), true)).build();
    }

    private static Member member(Member.Role role, String path, long size) {
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(size).setSha256(digest(path)).build();
    }

    private static ByteString inventoryDigest(List<Member> members, boolean terminal) {
        var hash = Sha256Digests.sha256();
        hash.update((terminal ? "pangrova.lance.managed-blob.members.v2\0"
                : "pangrova.lance.managed-blob.members.v1\0").getBytes(StandardCharsets.UTF_8));
        hash.update(ByteBuffer.allocate(4).putInt(members.size()).array());
        for (var member : members) {
            var path = member.getRelativePathBytes();
            hash.update(ByteBuffer.allocate(8).putInt(member.getRoleValue()).putInt(path.size()).array());
            hash.update(path.asReadOnlyByteBuffer());
            hash.update(ByteBuffer.allocate(8).putLong(member.getSizeBytes()).array());
            hash.update(member.getSha256().asReadOnlyByteBuffer());
        }
        return ByteString.copyFrom(hash.digest());
    }

    private static ByteString digest(String value) { return ByteString.fromHex(Sha256Digests.sha256Hex(value)); }

    private static void execute(Connection c, String sql, Object... params) throws SQLException {
        try (var statement = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) statement.setObject(i + 1, params[i]);
            assertThat(statement.executeUpdate()).isOne();
        }
    }
}
