package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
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
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.security.DigestOutputStream;
import java.util.HexFormat;
import java.util.Optional;

/** Bounded typed data conversion for a trusted original publication callback, not an authenticator. */
public final class OrdinaryPublicationWire {
    public static final int MAX_REQUEST_BYTES = 2 * 1024 * 1024;
    public static final int MAX_PROOF_BYTES = 8 * 1024 * 1024;
    public static final int MAX_CANDIDATE_BYTES = 8 * 1024 * 1024;
    public static final int MAX_SUBMISSION_BYTES = MAX_REQUEST_BYTES + MAX_CANDIDATE_BYTES + 1024;

    private OrdinaryPublicationWire() {}

    /** The actual persisted invocation hashes the command before inserting its invocation ID. */
    public static byte[] requestDigest(PrepareDistributedWriteRequest original) {
        var digest = Sha256Digests.sha256();
        try (var stream = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            original.toBuilder().clearInvocationId().build().writeTo(stream);
            return digest.digest();
        } catch (IOException failed) {
            throw new UncheckedIOException(failed);
        }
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
            throw new IllegalArgumentException("Ordinary proof differs from its original APPEND manifest");
        }
        var reservation = new SourcePublicationReservation(source, proof.getExecutionId(), proof.getCommitFingerprint(),
                request.getReservation().getManifestRelativePath(), baseReference,
                HexFormat.of().formatHex(proof.getExactRevisionScopeSha256().toByteArray()),
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var winners = proof.getWinnersList().stream().map(value -> winner(source.datasetUri(), value)).toList();
        var publication = new LanceOrdinaryPublication(reservation, winners, proof.getTimestampMs(),
                proof.hasBaseManifest() ? Optional.of(decodeReceipt(source.datasetUri(), proof.getBaseManifest()))
                        : Optional.empty());
        var issue = new SourcePrepareInvocation(proof.getExecutionId(), proof.getCommitFingerprint(),
                proof.getInvocationId(), request.getObjectPageIndex(), request.getAfterObjectPath(),
                proof.getWorkerEndpoint(), requestSha);
        return new LanceOrdinaryPublicationInvocation(issue, publication);
    }

    /** Capture the actual joined SDK output and its independently bounded byte identity. */
    public static OrdinaryInitialCandidate encodeCandidate(byte[] transaction, byte[] manifest, long rows) {
        return requireCandidate(OrdinaryInitialCandidate.newBuilder().setManifest(ByteString.copyFrom(manifest))
                .setTransaction(ByteString.copyFrom(transaction))
                .setManifestSha256(ProtocolChecksums.sha256(manifest).getDigest())
                .setTransactionSha256(ProtocolChecksums.sha256(transaction).getDigest()).setRows(rows).build());
    }

    /** Raw metadata bytes are returned only by the synchronous, actual SDK producer. */
    public static OrdinaryInitialCandidate requireCandidate(OrdinaryInitialCandidate candidate) {
        if (!candidate.getUnknownFields().asMap().isEmpty() || candidate.getManifest().isEmpty()
                || candidate.getTransaction().isEmpty() || candidate.getRows() < 0
                || (long) candidate.getManifest().size() + candidate.getTransaction().size() > MAX_CANDIDATE_BYTES
                || !ProtocolChecksums.sha256(candidate.getManifest()).getDigest().equals(candidate.getManifestSha256())
                || !ProtocolChecksums.sha256(candidate.getTransaction()).getDigest()
                        .equals(candidate.getTransactionSha256())) {
            throw new IllegalArgumentException("Ordinary SDK candidate has no complete bounded byte identity");
        }
        return candidate;
    }

    private static LanceOrdinaryPublication.Winner winner(String root, OriginalOrdinaryPublicationWinner value) {
        if (!value.getUnknownFields().asMap().isEmpty() || !value.hasAttempt()
                || !value.hasTransaction() || (value.getRows() == 0) != (value.getDataCount() == 0)) {
            throw new IllegalArgumentException("Ordinary winner differs from its actual closed receipt cohort");
        }
        return new LanceOrdinaryPublication.Winner(value.getAttempt(),
                value.getDataList().stream().map(receipt -> decodeReceipt(root, receipt)).toList(),
                decodeReceipt(root, value.getTransaction()), value.getRows(), value.getInputBytes());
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
