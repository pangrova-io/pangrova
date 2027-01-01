package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintResult;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceEventGenesisResult;

import java.util.UUID;

/** Closed, in-memory Lance event genesis. No location grant or publication authority is conveyed. */
public final class NativeRealtimeGenesisCodec {
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;
    private static final ByteString ZERO = ByteString.copyFrom(new byte[32]);

    private NativeRealtimeGenesisCodec() {}

    /** Derive the transaction name from the original intent, independent of retries and Worker selection. */
    public static String transactionUuid(ByteString intent) {
        if (intent.size() != 32 || ZERO.equals(intent)) {
            throw new IllegalArgumentException("Missing realtime CREATE intent");
        }
        var buffer = intent.asReadOnlyByteBuffer();
        long high = (buffer.getLong() & 0xffffffffffff0fffL) | 0x8000L;
        long low = (buffer.getLong() & 0x3fffffffffffffffL) | Long.MIN_VALUE;
        return new UUID(high, low).toString();
    }

    public static void requireRequest(DatasetSchemaFingerprintRequest request) {
        var input = request.getEventGenesis();
        var owner = input.getExecutionOwner();
        var worker = input.getTargetWorker();
        if (!request.hasEventGenesis() || !request.getUnknownFields().asMap().isEmpty()
                || !input.getUnknownFields().asMap().isEmpty()
                || request.getSchemaProfile() != LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT
                || request.getIncludeInputArrowSchema() || request.getManagedBlobColumnsCount() != 0
                || request.getSecurity().getTenantId().isBlank() || request.getSecurity().getPrincipal().isBlank()
                || input.getExecutionId().isBlank() || input.getControlEpoch() <= 0
                || owner.getOwnerId().isBlank() || owner.getOwnerIncarnation().isBlank() || owner.getFencingToken() <= 0
                || input.getTargetWorkerId().isBlank() || worker.getAdmissionDomainId().isBlank()
                || worker.getIncarnationId().isBlank()
                || input.getSchemaSha256().size() != 32 || ZERO.equals(input.getSchemaSha256())
                || !transactionUuid(input.getIntentSha256()).equals(input.getTransactionUuid())
                || input.getTimestampMillis() <= 0 || input.getTimestampMillis() > Long.MAX_VALUE / 1_000_000
                || input.getTimestampMillis() >= request.getDeadlineEpochMs()
                || input.getMetadataBudgetBytes() <= 0 || input.getMetadataBudgetBytes() > MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Expected a fenced empty Lance event CREATE");
        }
    }

    public static LanceEventGenesisResult requireCandidate(
            DatasetSchemaFingerprintRequest request, DatasetSchemaFingerprintResult result) {
        requireRequest(request);
        var candidate = result.getEventGenesis();
        var digest = result.getPhysicalSchemaSha256();
        if (!result.getUnknownFields().asMap().isEmpty() || !candidate.getUnknownFields().asMap().isEmpty()
                || !result.getInputArrowSchemaIpc().isEmpty() || result.hasInputArrowSchemaSha256()
                || result.hasManagedBlobTargetSchemaSha256()
                || digest.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || !digest.getDigest().equals(request.getEventGenesis().getSchemaSha256())
                || candidate.getTransactionBytes().isEmpty() || candidate.getManifestBytes().isEmpty()
                || (long) candidate.getTransactionBytes().size() + candidate.getManifestBytes().size()
                        > request.getEventGenesis().getMetadataBudgetBytes()) {
            throw new IllegalArgumentException("Expected the complete event transaction and manifest for this schema");
        }
        return candidate;
    }
}
