package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication.Winner;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DistributedWriteFragment;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND;
import static org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_MERGE;
import static org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE;

class LanceOrdinaryRowMutationTest {
    private static final String ROOT = "s3://bucket/db/table";
    private static final String SCOPE = "ab".repeat(32);
    private static final String PARENT = "12".repeat(32);
    private static final String CHILD = "34".repeat(32);
    private static final String MANIFEST = "_pangrova/prepared/" + PARENT + ".manifest";
    private static final String QUERY = "mutation";

    @Test
    void generatedCandidateSerializesThroughProtobufWithNonemptyRemovedPaths() throws Exception {
        var paths = List.of("data/first.lance", "data/second.lance");
        OrdinaryInitialCandidate candidate = OrdinaryPublicationWire.encodeCandidate(
                new byte[]{1}, new byte[]{2}, 2, ByteString.EMPTY, paths);
        var bytes = new ByteArrayOutputStream();
        // GeneratedMessage.writeReplace serializes the protobuf payload, including repeated strings.
        try (var output = new ObjectOutputStream(bytes)) {
            output.writeObject(candidate);
        }
        try (var input = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            var restored = (OrdinaryInitialCandidate) input.readObject();
            assertThat(restored.toByteString()).isEqualTo(candidate.toByteString());
            assertThat(restored).isEqualTo(OrdinaryInitialCandidate.parseFrom(candidate.toByteArray()));
            assertThat(LanceOrdinaryFinalObjects.Candidate.from(restored).removedDataPaths())
                    .containsExactlyElementsOf(paths);
        }
    }

    @Test
    void onlyAnExistingStandardTableWithItsOriginalStorageScopeMayIssueTheMatchingMutation() {
        var binding = LanceWriteBinding.newBuilder().setDatasetUri(ROOT).setExpectedReadVersion(1)
                .setOperation(LANCE_WRITE_OPERATION_UPDATE);
        assertThat(LanceOrdinaryFilePlan.matchesMode(binding.build(), "UPDATE")).isTrue();
        assertThat(LanceOrdinaryFilePlan.matchesMode(binding.build(), "MERGE")).isFalse();
        assertThat(LanceOrdinaryFilePlan.matchesMode(binding.build(), "INSERT")).isFalse();
        binding.setOperation(LANCE_WRITE_OPERATION_MERGE);
        assertThat(LanceOrdinaryFilePlan.matchesMode(binding.build(), "MERGE")).isTrue();
        assertThat(LanceOrdinaryFilePlan.existingOperation(binding.clone().setExpectedReadVersion(0).build())).isFalse();
        assertThat(LanceOrdinaryFilePlan.existingOperation(binding.clone()
                .setDatasetUri("oss://bucket/db/table").build())).isFalse();
        var oss = binding.clone().setDatasetUri("oss://bucket/db/table");
        var parent = oss.getBaseSnapshotBuilder().setDatasetUri(oss.getDatasetUri()).setVersion(1)
                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(new byte[32]));
        assertThat(LanceOrdinaryFilePlan.matchesMode(oss.build(), "MERGE")).isTrue();
        parent.setVersion(2);
        assertThat(LanceOrdinaryFilePlan.matchesMode(oss.build(), "MERGE")).isFalse();
        parent.setVersion(1).clearExactRevisionScopeSha256();
        assertThat(LanceOrdinaryFilePlan.matchesMode(oss.build(), "MERGE")).isFalse();
        assertThat(LanceOrdinaryFilePlan.existingOperation(binding.clone().setSchemaProfile(
                LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR).build())).isFalse();
    }

    @Test
    void winnerReplacementPrefixCannotRepeatAnIdWithinOrAcrossAttempts() {
        var ids = new HashSet<Long>();
        var fragment = LanceWriteFragment.newBuilder().setOperation(LANCE_WRITE_OPERATION_UPDATE)
                .setRowsWritten(2).addUpdatedRowIds(90);
        assertThatThrownBy(() -> LanceOrdinaryTerminalWinners.requireUpdatedRows(fragment.build(), ids))
                .isInstanceOf(IllegalArgumentException.class);
        fragment.setOperation(LANCE_WRITE_OPERATION_MERGE);
        assertThat(LanceOrdinaryTerminalWinners.requireUpdatedRows(fragment.build(), ids)).isOne();
        assertThatThrownBy(() -> LanceOrdinaryTerminalWinners.requireUpdatedRows(fragment.build(), ids))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceOrdinaryTerminalWinners.requireUpdatedRows(
                fragment.addUpdatedRowIds(90).build(), new HashSet<>())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> publication(LANCE_WRITE_OPERATION_UPDATE, winner(0, 1, -1L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> publication(LANCE_WRITE_OPERATION_APPEND, winner(0, 1, 2L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> publication(LANCE_WRITE_OPERATION_MERGE, winner(0, 4096), winner(1, 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> publication(LANCE_WRITE_OPERATION_MERGE, winner(0, 2, 0L, 1L), winner(1, 1, 2L)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void onlyInsertsIncrementTheAcceptedRowCount() {
        var update = publication(LANCE_WRITE_OPERATION_UPDATE, winner(0, 2, 902L, 0L), winner(1, 0));
        assertThat(update.rows()).isEqualTo(2);
        assertThat(update.appendedRows()).isZero();
        assertThat(update.inheritedMembership()).isEqualTo(PARENT);
        var merge = publication(LANCE_WRITE_OPERATION_MERGE, winner(0, 2, 902L), winner(1, 1));
        assertThat(merge.rows()).isEqualTo(4);
        assertThat(merge.appendedRows()).isEqualTo(2);
        assertThat(merge.inheritedMembership()).isEqualTo(PARENT);
    }

    @Test
    void onlyACommittedReplacementCanExcludeAnOrderedParentDataObject() {
        var update = publication(LANCE_WRITE_OPERATION_UPDATE, winner(0, 1, 0L));
        var removed = candidate("data/parent.lance");
        assertThat(removed.outputs(update)).hasSize(2);
        assertThat(removed.joinedSha256()).isNotEqualTo(candidate().joinedSha256());
        assertThat(removed.joinedSha256()).containsExactly(candidate("data/parent.lance").joinedSha256());
        assertThatThrownBy(() -> removed.outputs(publication(LANCE_WRITE_OPERATION_MERGE, winner(0, 0))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> candidate("data/a.lance", "data/b.lance").outputs(update))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> candidate("data/b.lance", "data/a.lance")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> candidate("data/a.lance", "data/a.lance")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> candidate("_transactions/a.lance")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> candidate("data/../a.lance")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void originalProofRestoresTheCorrectReplacementPrefixByAttemptAcrossCatalogSorting() {
        var publication = publication(LANCE_WRITE_OPERATION_MERGE, winner(0, 2, 90L), winner(1, 1, 3L));
        var request = request(publication);
        var invocation = new SourcePrepareInvocation(QUERY, CHILD, request.getInvocationId(), 0, "",
                "https://worker", OrdinaryPublicationWire.requestDigest(request));
        var proof = OrdinaryPublicationWire.encodeProof(new LanceOrdinaryPublicationInvocation(invocation, publication));
        var restored = OrdinaryPublicationWire.decodeProof(request, proof).publication();
        assertThat(restored.winners()).containsExactlyElementsOf(publication.winners());
        assertThat(restored.rows()).isEqualTo(3);
        var substituted = proof.toBuilder();
        substituted.getWinnersBuilder(0).setTransaction(proof.getWinners(1).getTransaction());
        assertThatThrownBy(() -> OrdinaryPublicationWire.decodeProof(request, substituted.build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original winner");
    }

    private static PrepareDistributedWriteRequest request(LanceOrdinaryPublication publication) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("id").setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var snapshot = SourceSnapshotCodec.encode(publication.reservation().baseSnapshot().orElseThrow(), catalog);
        var request = PrepareDistributedWriteRequest.newBuilder().setExecutionId(QUERY).setCommitFingerprint(CHILD)
                .setInvocationId("f".repeat(32));
        request.getSecurityBuilder().setTenantId("tenant");
        request.getReservationBuilder().setTableId("id").setTableGeneration(1).setBaseSnapshot(snapshot)
                .setManifestRelativePath(publication.reservation().manifestRelativePath())
                .setExactRevisionScopeSha256(snapshot.getExactRevisionScopeSha256());
        var output = request.getOutputBindingBuilder().getLanceBuilder().setDatasetUri(ROOT)
                .setOperation(publication.operation()).setExpectedReadVersion(1).setCatalog(catalog)
                .setBaseSnapshot(snapshot).setWriteId("write").setSchemaFenceSha256(snapshot.getPhysicalSchemaSha256());
        output.getOrdinaryFileBuilder().getBaseManifestBuilder().setRelativePath(MANIFEST)
                .setRevision(ObjectRevisionCodec.encode(publication.baseManifest().orElseThrow().revision()))
                .setContentSha256(snapshot.getManifestSha256());
        for (int index = publication.winners().size() - 1; index >= 0; index--) {
            var winner = publication.winners().get(index);
            var fragment = LanceWriteFragment.newBuilder().setContractVersion(2).setWriteId("write").setReadVersion(1)
                    .setTaskAttempt(winner.attempt()).setOperation(publication.operation()).setDatasetUri(ROOT)
                    .setSchemaFenceSha256(snapshot.getPhysicalSchemaSha256().getDigest())
                    .setRowsWritten(winner.rows()).setInputBytes(winner.inputBytes())
                    .addAllUpdatedRowIds(winner.updatedRowIds());
            fragment.getTransactionBuilder().setRelativeObjectKey(winner.transaction().uri().substring(ROOT.length() + 1))
                    .setExactRevision(ObjectRevisionCodec.encode(winner.transaction().revision()))
                    .setSha256(snapshot.getManifestSha256());
            var bytes = fragment.build().toByteString();
            request.addFragments(DistributedWriteFragment.newBuilder().setTaskAttempt(winner.attempt())
                    .setCommitMetadata(bytes).setSha256(ProtocolChecksums.sha256(bytes)));
        }
        return request.build();
    }

    private static LanceOrdinaryFinalObjects.Candidate candidate(String... removed) {
        return LanceOrdinaryFinalObjects.Candidate.from(OrdinaryPublicationWire.encodeCandidate(
                new byte[]{1}, new byte[]{2}, 2, ByteString.EMPTY, List.of(removed)));
    }

    private static Winner winner(int partition, long rows, Long... ids) {
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(QUERY).setTaskId("task" + partition)
                .setPartitionId(partition).build();
        return new Winner(attempt, rows == 0 ? List.of() : List.of(receipt("data/" + partition + ".lance")),
                receipt("txn/" + partition), rows, rows, List.of(ids));
    }

    private static LanceOrdinaryPublication publication(LanceWriteOperation operation, Winner... winners) {
        var base = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "table")),
                "id", ROOT, 1, 1, 1, 2, new byte[32], new byte[]{1});
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "id", 1), "tenant",
                "id", 1, ROOT, 1, MANIFEST, new byte[32], new byte[32], 1, "V2", PARENT, 1, SCOPE);
        var reservation = new SourcePublicationReservation(base, QUERY, CHILD,
                "_pangrova/prepared/" + CHILD + ".manifest", Optional.of(snapshot), SCOPE,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        return new LanceOrdinaryPublication(reservation, List.of(winners), 1, Optional.of(receipt(MANIFEST)), operation);
    }

    private static ExactReceipt receipt(String path) {
        return new ExactReceipt(ROOT + "/" + path,
                new ExactObjectRevision(StorageType.S3, SCOPE, "db/table/" + path, "v1", 1),
                HexFormat.of().formatHex(new byte[32]));
    }
}
