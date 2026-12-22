package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceOrdinaryPreparationRequest;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.protocol.http.OriginalOrdinaryPublicationProof;
import org.pangrova.protocol.http.OriginalOrdinaryPublicationWinner;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** Bounded typed data conversion for a trusted original publication callback, not an authenticator. */
public final class OrdinaryPublicationWire {
    public static final int MAX_REQUEST_BYTES = LanceOrdinaryPreparationRequest.MAX_REQUEST_BYTES;
    public static final int MAX_PROOF_BYTES = 8 * 1024 * 1024;
    public static final int MAX_CANDIDATE_BYTES = LanceOrdinaryFinalObjects.MAX_CANDIDATE_BYTES;
    public static final int MAX_SUBMISSION_BYTES = MAX_REQUEST_BYTES + MAX_CANDIDATE_BYTES + 1024;

    private OrdinaryPublicationWire() {}

    /** The actual persisted invocation hashes the command before inserting its invocation ID. */
    public static byte[] requestDigest(PrepareDistributedWriteRequest original) {
        return LanceOrdinaryPreparationRequest.from(original).digest();
    }

    /** Encode only the actual retained catalog invocation and original exact cohort. */
    public static OriginalOrdinaryPublicationProof encodeProof(LanceOrdinaryPublicationInvocation confirmed) {
        var original = confirmed.publication();
        var reservation = original.reservation();
        var base = reservation.base();
        var issue = confirmed.issuance();
        var proof = OriginalOrdinaryPublicationProof.newBuilder()
                .setWorkerEndpoint(issue.workerEndpoint())
                .setOriginalRequestSha256(ByteString.copyFrom(issue.requestSha256()))
                .setInvocationId(issue.invocationId()).setCommitFingerprint(reservation.fingerprint())
                .setExecutionId(reservation.executionId()).setTenantId(base.key().tenant())
                .setSchemaName(base.key().table().schema()).setTableName(base.key().table().table())
                .setTableId(base.tableId()).setDatasetUri(base.datasetUri()).setGeneration(base.generation())
                .setBaseRevision(base.revision()).setBaseRows(base.rows())
                .setSchemaSha256(ByteString.copyFrom(base.schemaSha256()))
                .setSourcePayload(ByteString.copyFrom(base.payload()))
                .setExactRevisionScopeSha256(digestBytes(reservation.exactRevisionScopeSha256()))
                .setTimestampMs(original.timestampMs());
        original.baseManifest().ifPresent(receipt -> proof.setBaseManifest(encodeReceipt(base.datasetUri(), receipt)));
        for (var winner : original.winners()) {
            var encoded = OriginalOrdinaryPublicationWinner.newBuilder().setAttempt(winner.attempt())
                    .setTransaction(encodeReceipt(base.datasetUri(), winner.transaction()))
                    .setRows(winner.rows()).setInputBytes(winner.inputBytes());
            winner.data().forEach(receipt -> encoded.addData(encodeReceipt(base.datasetUri(), receipt)));
            proof.addWinners(encoded);
        }
        var result = proof.build();
        if (result.getSerializedSize() > MAX_PROOF_BYTES) {
            throw new IllegalArgumentException("Original ordinary proof exceeds its bounded metadata extent");
        }
        return result;
    }

    /** Decode only a reply from the actual trusted original publication owner. */
    public static LanceOrdinaryPublicationInvocation decodeProof(PrepareDistributedWriteRequest request,
            OriginalOrdinaryPublicationProof proof) {
        byte[] requestSha = requestDigest(request);
        if (proof.getSerializedSize() > MAX_PROOF_BYTES || !proof.getUnknownFields().asMap().isEmpty()
                || !proof.getInvocationId().equals(request.getInvocationId())
                || !proof.getCommitFingerprint().equals(request.getCommitFingerprint())
                || !proof.getExecutionId().equals(request.getExecutionId())
                || !proof.getTenantId().equals(request.getSecurity().getTenantId())
                || !proof.getDatasetUri().equals(request.getOutputBinding().getLance().getDatasetUri())
                || !proof.getTableId().equals(request.getReservation().getTableId())
                || proof.getGeneration() != request.getReservation().getTableGeneration()
                || !proof.getSchemaSha256().equals(request.getOutputBinding().getLance().getSchemaFenceSha256()
                        .getDigest())
                || !proof.getExactRevisionScopeSha256().equals(request.getReservation().getExactRevisionScopeSha256())
                || !proof.getOriginalRequestSha256().equals(ByteString.copyFrom(requestSha))) {
            throw new IllegalArgumentException("Ordinary publication proof differs from its exact issued request");
        }
        var source = new SourceTableState(new SourceTableKey(proof.getTenantId(),
                new SchemaTableName(proof.getSchemaName(), proof.getTableName())), proof.getTableId(),
                proof.getDatasetUri(), proof.getGeneration(), proof.getBaseRevision(),
                request.getOutputBinding().getLance().getExpectedReadVersion(), proof.getBaseRows(),
                proof.getSchemaSha256().toByteArray(), proof.getSourcePayload().toByteArray());
        var output = request.getOutputBinding().getLance();
        var baseReference = request.getReservation().hasBaseSnapshot()
                ? Optional.of(SourceSnapshotCodec.decode(
                        request.getReservation().getBaseSnapshot(), output.getCatalog()))
                : Optional.<org.pangrova.connector.api.metadata.AcceptedSourceSnapshot>empty();
        if (proof.hasBaseManifest() != output.getOrdinaryFile().hasBaseManifest()
                || (proof.hasBaseManifest()
                        && !proof.getBaseManifest().equals(output.getOrdinaryFile().getBaseManifest()))) {
            throw new IllegalArgumentException("Ordinary proof differs from its original parent manifest");
        }
        var reservation = new SourcePublicationReservation(source, proof.getExecutionId(), proof.getCommitFingerprint(),
                request.getReservation().getManifestRelativePath(), baseReference,
                HexFormat.of().formatHex(proof.getExactRevisionScopeSha256().toByteArray()),
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        boolean mutation = LanceOrdinaryPublication.updatesStableRows(output.getOperation());
        if (mutation && (request.getFragmentsCount() != proof.getWinnersCount()
                || !org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.existingOperation(output))) {
            throw new IllegalArgumentException("Ordinary mutation differs from its accepted winner cohort");
        }
        // Catalog order is stage/partition order. The original request can be in a different order.
        var byAttempt = new HashMap<TaskAttemptId, Integer>();
        if (mutation) {
            for (int index = 0; index < request.getFragmentsCount(); index++) {
                if (byAttempt.put(request.getFragments(index).getTaskAttempt(), index) != null) {
                    throw new IllegalArgumentException("Duplicate original ordinary mutation winner");
                }
            }
        }
        var winners = new ArrayList<LanceOrdinaryPublication.Winner>();
        for (var value : proof.getWinnersList()) {
            var index = byAttempt.remove(value.getAttempt());
            if (mutation && index == null) {
                throw new IllegalArgumentException("Missing original ordinary mutation winner");
            }
            winners.add(winner(source.datasetUri(), value,
                    mutation ? updatedRows(request, index, value) : List.of()));
        }
        var publication = new LanceOrdinaryPublication(reservation, winners, proof.getTimestampMs(),
                proof.hasBaseManifest() ? Optional.of(decodeReceipt(source.datasetUri(), proof.getBaseManifest()))
                        : Optional.empty(), output.getOperation());
        var issue = new SourcePrepareInvocation(proof.getExecutionId(), proof.getCommitFingerprint(),
                proof.getInvocationId(), request.getObjectPageIndex(), request.getAfterObjectPath(),
                proof.getWorkerEndpoint(), requestSha);
        return new LanceOrdinaryPublicationInvocation(issue, publication);
    }

    /** Capture the actual joined SDK output and its independently bounded byte identity. */
    public static OrdinaryInitialCandidate encodeCandidate(byte[] transaction, byte[] manifest, long rows) {
        return encodeCandidate(transaction, manifest, rows, ByteString.EMPTY);
    }

    /** Captures the original Native observation, if present, in the joined candidate identity. */
    public static OrdinaryInitialCandidate encodeCandidate(byte[] transaction, byte[] manifest, long rows,
            ByteString observedStageProjection) {
        return encodeCandidate(transaction, manifest, rows, observedStageProjection, List.of());
    }

    /** Removed parent DATA members are part of the original SDK response and recovery digest. */
    public static OrdinaryInitialCandidate encodeCandidate(byte[] transaction, byte[] manifest, long rows,
            ByteString observedStageProjection, List<String> removedDataPaths) {
        return requireCandidate(OrdinaryInitialCandidate.newBuilder().addAllRemovedDataPaths(removedDataPaths)
                .setManifest(ByteString.copyFrom(manifest))
                .setTransaction(ByteString.copyFrom(transaction))
                .setManifestSha256(ProtocolChecksums.sha256(manifest).getDigest())
                .setTransactionSha256(ProtocolChecksums.sha256(transaction).getDigest()).setRows(rows)
                .setObservedStageProjectionSha256(observedStageProjection).build());
    }

    /** Raw metadata bytes are returned only by the synchronous, actual SDK producer. */
    public static OrdinaryInitialCandidate requireCandidate(OrdinaryInitialCandidate candidate) {
        return LanceOrdinaryFinalObjects.Candidate.requireValue(candidate);
    }

    /** Restore the ordered replacement prefix only from the exact original request bound to this proof. */
    private static List<Long> updatedRows(PrepareDistributedWriteRequest request, int index,
            OriginalOrdinaryPublicationWinner winner) {
        var supplied = request.getFragments(index);
        var output = request.getOutputBinding().getLance();
        try {
            var fragment = LanceWriteFragment.parseFrom(supplied.getCommitMetadata());
            var transaction = fragment.getTransaction();
            if (!supplied.getUnknownFields().asMap().isEmpty() || !fragment.getUnknownFields().asMap().isEmpty()
                    || !ProtocolChecksums.sha256(supplied.getCommitMetadata()).equals(supplied.getSha256())
                    || !supplied.getTaskAttempt().equals(winner.getAttempt())
                    || !fragment.getTaskAttempt().equals(winner.getAttempt())
                    || fragment.getOperation() != output.getOperation()
                    || !fragment.getWriteId().equals(output.getWriteId())
                    || !fragment.getDatasetUri().equals(output.getDatasetUri())
                    || fragment.getReadVersion() != output.getExpectedReadVersion()
                    || !fragment.getSchemaFenceSha256().equals(output.getSchemaFenceSha256().getDigest())
                    || fragment.getRowsWritten() != winner.getRows()
                    || fragment.getInputBytes() != winner.getInputBytes()
                    || !transaction.getRelativeObjectKey().equals(winner.getTransaction().getRelativePath())
                    || !transaction.getSha256().equals(winner.getTransaction().getContentSha256())
                    || !transaction.getExactRevision().equals(winner.getTransaction().getRevision())) {
                throw new IllegalArgumentException("Ordinary mutation proof differs from its original winner");
            }
            return fragment.getUpdatedRowIdsList();
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original ordinary mutation winner", malformed);
        }
    }

    private static LanceOrdinaryPublication.Winner winner(String root, OriginalOrdinaryPublicationWinner value,
            List<Long> updatedRowIds) {
        if (!value.getUnknownFields().asMap().isEmpty() || !value.hasAttempt()
                || !value.hasTransaction() || (value.getRows() == 0) != (value.getDataCount() == 0)) {
            throw new IllegalArgumentException("Ordinary winner differs from its actual closed receipt cohort");
        }
        return new LanceOrdinaryPublication.Winner(value.getAttempt(),
                value.getDataList().stream().map(receipt -> decodeReceipt(root, receipt)).toList(),
                decodeReceipt(root, value.getTransaction()), value.getRows(), value.getInputBytes(), updatedRowIds);
    }

    private static LanceReadObjectReceipt encodeReceipt(String root, ExactReceipt receipt) {
        return LanceReadObjectReceipt.newBuilder().setRelativePath(receipt.uri().substring(root.length() + 1))
                .setRevision(ObjectRevisionCodec.encode(receipt.revision()))
                .setContentSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(digestBytes(receipt.sha256()))).build();
    }

    private static ExactReceipt decodeReceipt(String root, LanceReadObjectReceipt receipt) {
        var checksum = receipt.getContentSha256();
        if (!receipt.getUnknownFields().asMap().isEmpty() || !receipt.hasRevision()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32) {
            throw new IllegalArgumentException("Ordinary exact receipt has no original immutable byte identity");
        }
        return new ExactReceipt(root + "/" + receipt.getRelativePath(),
                ObjectRevisionCodec.decode(receipt.getRevision()),
                HexFormat.of().formatHex(checksum.getDigest().toByteArray()));
    }

    private static ByteString digestBytes(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }
}
