package org.pangrova.protocol.source;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.SourceCleanupAbsenceProof;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.CleanupSourceObjectsRequest;
import org.pangrova.protocol.v2.CleanupSourceObjectsResult;
import org.pangrova.protocol.v2.SourceExactCleanupAbsence;
import org.pangrova.protocol.v2.SourceExactCleanupReceipt;

import java.util.ArrayList;
import java.util.HexFormat;

/** Pure canonical wire codec for original winner-sidecar typed retirement receipts. */
public final class SourceCleanupCodec {
    private SourceCleanupCodec() {}

    /** Attach the durable typed proof without changing the legacy Native object hash. */
    public static void attachExact(SourceCleanupBatch batch,
            CleanupSourceObjectsRequest.Builder request) {
        if (batch.exactRevisionScopeSha256().isEmpty()) return;
        var hex = HexFormat.of();
        request.setExactRevisionScopeSha256(ByteString.copyFrom(hex.parseHex(batch.exactRevisionScopeSha256())))
                .setExactReceiptSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(hex.parseHex(batch.exactReceiptSha256()))));
        for (int i = 0; i < batch.objects().size(); i++) {
            request.addExactRevisions(SourceExactCleanupReceipt.newBuilder()
                    .setRevision(ObjectRevisionCodec.encode(batch.exactRevisions().get(i)))
                    .setWinnerSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(
                                    hex.parseHex(batch.objects().get(i).winnerChecksumSha256())))));
        }
    }

    /** All typed fields are additive; partial typed evidence must not fall back to legacy cleanup. */
    public static boolean isTyped(CleanupSourceObjectsRequest request) {
        return !request.getExactRevisionScopeSha256().isEmpty() || request.getExactRevisionsCount() != 0
                || request.hasExactReceiptSha256()
                || request.getObjectsList().stream().anyMatch(object -> object.hasExactRevision());
    }

    /** Validates the exact durable typed cleanup batch independently of current storage credentials. */
    public static SourceCleanupBatch decodeExact(CleanupSourceObjectsRequest request) {
        if (request.getExactRevisionScopeSha256().size() != 32
                || request.getObjectsCount() != request.getExactRevisionsCount()
                || request.getObjectsCount() > SourceCleanupBatch.MAX_EXACT_OBJECTS
                || !request.hasExactReceiptSha256() || !request.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Incomplete original typed source cleanup receipt");
        }
        var scope = HexFormat.of().formatHex(request.getExactRevisionScopeSha256().toByteArray());
        var objects = new ArrayList<SourceObjectPage.ObjectReference>();
        var revisions = new ArrayList<org.pangrova.common.file.ExactObjectRevision>();
        for (int i = 0; i < request.getObjectsCount(); i++) {
            var object = request.getObjects(i);
            SourceWinnerWireShape.requireLegacy(object);
            var exact = request.getExactRevisions(i);
            if (object.getPurpose() != org.pangrova.protocol.v2.SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_WINNER_SIDECAR
                    || !object.getUnknownFields().asMap().isEmpty() || !exact.getUnknownFields().asMap().isEmpty()
                    || !exact.hasRevision() || !exact.hasWinnerSha256()) {
                throw new IllegalArgumentException("Typed cleanup requires the exact winning sidecar only");
            }
            objects.add(new SourceObjectPage.ObjectReference(object.getRelativePath(), object.getSizeBytes(),
                    SourceObjectPurpose.WINNER_SIDECAR, object.getS3VersionId(), digest(exact.getWinnerSha256())));
            revisions.add(ObjectRevisionCodec.decode(exact.getRevision()));
        }
        digest(request.getObjectsSha256());
        return new SourceCleanupBatch(request.getExecutionId(), request.getCommitFingerprint(), request.getCleanupId(),
                request.getDatasetUri(), objects, request.getObjectsSha256().getDigest().toByteArray(),
                scope, revisions, digest(request.getExactReceiptSha256()));
    }

    /** Encode only provider observations already joined by the current Worker. */
    public static void attachAbsence(SourceCleanupBatch batch, SourceCleanupAbsenceProof proof,
            CleanupSourceObjectsResult.Builder result) {
        proof.requireMatches(batch);
        result.setExactAbsenceSha256(checksum(proof.sha256()));
        for (var evidence : proof.observations()) {
            result.addExactAbsences(encodeObservation(evidence));
        }
    }

    private static SourceExactCleanupAbsence encodeObservation(ExactObjectReclaimEvidence evidence) {
        var observation = switch (evidence.observation()) {
            case ALREADY_ABSENT -> SourceExactCleanupAbsence.Observation.OBSERVATION_ALREADY_ABSENT;
            case AFTER_DELETE_REQUEST -> SourceExactCleanupAbsence.Observation.OBSERVATION_AFTER_DELETE_REQUEST;
        };
        var reason = switch (evidence.absenceReason()) {
            case NO_SUCH_VERSION -> SourceExactCleanupAbsence.AbsenceReason.ABSENCE_NO_SUCH_VERSION;
            case NO_SUCH_KEY -> SourceExactCleanupAbsence.AbsenceReason.ABSENCE_NO_SUCH_KEY;
        };
        return SourceExactCleanupAbsence.newBuilder()
                .setRetiredObject(SourceExactCleanupReceipt.newBuilder()
                        .setRevision(ObjectRevisionCodec.encode(evidence.revision()))
                        .setWinnerSha256(checksum(evidence.checksumSha256())))
                .setObservation(observation).setAbsenceReason(reason).build();
    }

    public static boolean hasAbsence(CleanupSourceObjectsResult result) {
        return result.hasExactAbsenceSha256() || result.getExactAbsencesCount() != 0;
    }

    /** A typed result cannot acknowledge cleanup by simply echoing the original request digest. */
    public static SourceCleanupAbsenceProof decodeAbsence(SourceCleanupBatch batch,
            CleanupSourceObjectsResult result) {
        if (!result.hasExactAbsenceSha256() || result.getExactAbsencesCount() != batch.exactRevisions().size()
                || !result.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Missing exact provider absence observations");
        }
        if (!batch.cleanupId().equals(result.getCleanupId()) || !result.getSdkJoined()
                || result.getDeletedCount() != batch.objects().size() || !result.hasExactReceiptSha256()
                || !Sha256Digests.equalSha256(batch.exactReceiptSha256(), digest(result.getExactReceiptSha256()))
                || !Sha256Digests.equalSha256(HexFormat.of().formatHex(batch.sha256()),
                        digest(result.getObjectsSha256()))) {
            throw new IllegalArgumentException("Source absence result differs from its original joined retirement");
        }
        var observations = new ArrayList<ExactObjectReclaimEvidence>();
        for (var actual : result.getExactAbsencesList()) {
            observations.add(decodeObservation(actual));
        }
        var proof = SourceCleanupAbsenceProof.of(batch, observations);
        if (!Sha256Digests.equalSha256(proof.sha256(), digest(result.getExactAbsenceSha256()))) {
            throw new IllegalArgumentException("Source absence observations differ from their receipt digest");
        }
        return proof;
    }

    private static ExactObjectReclaimEvidence decodeObservation(SourceExactCleanupAbsence actual) {
        var retired = actual.getRetiredObject();
        if (!actual.getUnknownFields().asMap().isEmpty() || !actual.hasRetiredObject()
                || !retired.getUnknownFields().asMap().isEmpty() || !retired.hasRevision()
                || !retired.hasWinnerSha256()) {
            throw new IllegalArgumentException("Incomplete exact provider absence observation");
        }
        var observation = switch (actual.getObservation()) {
            case OBSERVATION_ALREADY_ABSENT -> ExactObjectReclaimObservation.ALREADY_ABSENT;
            case OBSERVATION_AFTER_DELETE_REQUEST -> ExactObjectReclaimObservation.AFTER_DELETE_REQUEST;
            default -> throw new IllegalArgumentException("Unknown exact absence observation");
        };
        var reason = switch (actual.getAbsenceReason()) {
            case ABSENCE_NO_SUCH_VERSION -> ExactObjectAbsenceReason.NO_SUCH_VERSION;
            case ABSENCE_NO_SUCH_KEY -> ExactObjectAbsenceReason.NO_SUCH_KEY;
            default -> throw new IllegalArgumentException("Unknown exact provider absence reason");
        };
        return new ExactObjectReclaimEvidence(ObjectRevisionCodec.decode(retired.getRevision()),
                digest(retired.getWinnerSha256()), observation, reason);
    }

    private static Checksum checksum(String sha256) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(sha256))).build();
    }

    private static String digest(Checksum checksum) {
        if (!checksum.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32) {
            throw new IllegalArgumentException("Typed cleanup requires canonical SHA-256 receipts");
        }
        return HexFormat.of().formatHex(checksum.getDigest().toByteArray());
    }
}
