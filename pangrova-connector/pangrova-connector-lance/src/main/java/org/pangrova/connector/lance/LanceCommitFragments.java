package org.pangrova.connector.lance;

import org.pangrova.protocol.write.LanceWriteOperationCodec;
import org.pangrova.protocol.source.SourceWinnerWireShape;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.protocol.catalog.OriginalArrowInputReceiptCodec;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.HexFormat;

/** Validates bounded winner metadata against one immutable connector write intent. */
final class LanceCommitFragments {
    private static final int MAX_FRAGMENTS = 4096;
    private static final int MAX_FRAGMENT_BYTES = 64 * 1024;

    private LanceCommitFragments() {}

    record RowCounts(long written, long updated) {
        long inserted() { return written - updated; }
    }

    static RowCounts validate(LanceOutputHandle output, List<byte[]> fragments, DistributedWriteCommitContext context) {
        if (fragments.isEmpty() || fragments.size() > MAX_FRAGMENTS) {
            throw new IllegalArgumentException("Lance write requires bounded nonempty winner fragments");
        }
        var binding = validateHandle(output, context);
        LanceOrdinaryFilePlan.requireConnectorProfile(binding, output);
        if (binding.hasOriginalInputAllocation() != output.nativeOriginalArrowInputAllocation().isPresent()
                || binding.hasOriginalInputTask()) {
            throw new IllegalArgumentException("Lance winner differs from the original input allocation");
        }
        if (binding.hasOriginalInputAllocation()) {
            return new RowCounts(validateOriginalInput(output, binding, fragments, context), 0);
        }
        boolean ordinary = binding.hasOrdinaryFile();
        boolean mutation = output.allocation().operation().updatesStableRows();
        if (mutation && !ordinary) {
            throw new IllegalArgumentException("Stable row replacement requires ordinary winner evidence");
        }
        Set<Long> updated = new HashSet<>();
        if (ordinary && !binding.getOrdinaryFile().equals(LanceOrdinaryFilePlan.template(
                output.nativeDatasetFileLimits().orElseThrow(), binding, output.nativeDatasetFileBaseRevision()))) {
            throw new IllegalArgumentException("Original ordinary winner differs from its exact output allocation");
        }
        if (ordinary && fragments.size() > org.pangrova.protocol.catalog.LanceOrdinaryPublication.MAX_WINNERS) {
            throw new IllegalArgumentException("Ordinary original winner cohort exceeds its bounded metadata contract");
        }
        Set<String> workUnits = new HashSet<>();
        long rows = 0;
        for (byte[] bytes : fragments) {
            if (bytes == null || bytes.length == 0 || bytes.length > MAX_FRAGMENT_BYTES) {
                throw new IllegalArgumentException("Lance fragment exceeds metadata size limit");
            }
            LanceWriteFragment fragment = parse(bytes);
            validateFragment(output, fragment, context, binding, ordinary);
            LanceOrdinaryTerminalWinners.requireUpdatedRows(fragment, updated);
            var attempt = fragment.getTaskAttempt();
            if (!workUnits.add(attempt.getStageId() + ":" + attempt.getPartitionId())) {
                throw new IllegalArgumentException("Lance winner fragments repeat a logical work unit");
            }
            rows = Math.addExact(rows, fragment.getRowsWritten());
            if (updated.size() > output.table().rowCount()
                    || mutation && rows > LanceOrdinaryPublication.MAX_MUTATION_ROWS) {
                throw new IllegalArgumentException("Lance mutation exceeds parent cardinality or cohort limit");
            }
        }
        return new RowCounts(rows, updated.size());
    }

    private static LanceWriteBinding validateHandle(LanceOutputHandle output, DistributedWriteCommitContext context) {
        try {
            var binding = WriteOutputBinding.parseFrom(context.writeOutputBinding());
            var handle = binding.getLance().getOutputHandle();
            var codec = new LanceOutputHandleCodec();
            byte[] bytes = codec.serialize(output);
            if (!binding.hasLance()
                    || !binding.getLance().getCatalog().getCatalogName().equals(output.table().catalog())) {
                throw new IllegalArgumentException("Lance output handle differs from durable intent");
            }
            validateEnvelope(codec, bytes, handle);
            return binding.getLance();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed Lance durable write binding", malformed);
        }
    }

    private static long validateOriginalInput(LanceOutputHandle output, LanceWriteBinding binding,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        var original = output.nativeOriginalArrowInputAllocation().orElseThrow();
        if (!OriginalArrowInputAllocationCodec.matchesConnectorAllocation(original, binding)) {
            throw new IllegalArgumentException("Managed Blob write differs from its original retained allocation");
        }
        var input = binding.getOriginalInputAllocation();
        if (input.hasRetainedFile()) {
            OriginalArrowInputAllocationCodec.requireRetainedFile(
                    binding, context.executionId(), binding.getBaseSnapshot().getTenantId());
        }
        if (input.hasRetainedMedia() && !context.executionId().equals(input.getRetainedMedia().getExecutionId())) {
            throw new IllegalArgumentException("Retained Blob input differs from the original commit execution");
        }
        Set<String> workUnits = new HashSet<>();
        Set<String> locations = new HashSet<>();
        long rows = 0;
        long bytes = 0;
        for (byte[] receipt : fragments) {
            var winner = OriginalArrowInputReceiptCodec.reopen(binding, receipt);
            var attempt = winner.getTaskAttempt();
            if (!attempt.getQueryOrJobId().equals(context.executionId())
                    || !workUnits.add(attempt.getStageId() + ":" + attempt.getPartitionId())
                    || winner.getRowsWritten() > original.maximumRows() - rows
                    || winner.getInputBytes() > original.maximumTotalBytes() - bytes) {
                throw new IllegalArgumentException("Managed Blob original winners differ from the allocated cohort");
            }
            for (var object : winner.getObjectsList()) {
                if (!locations.add(object.getOpaqueUri()) || locations.size() > original.maximumObjects()) {
                    throw new IllegalArgumentException("Managed Blob original winner objects are not a bounded cohort");
                }
            }
            rows += winner.getRowsWritten();
            bytes += winner.getInputBytes();
        }
        return rows;
    }

    private static void validateEnvelope(LanceOutputHandleCodec codec, byte[] bytes,
            SerializedConnectorOutputHandle handle) {
        if (!codec.typeUrl().equals(handle.getTypeUrl()) || codec.codecVersion() != handle.getCodecVersion()
                || !MessageDigest.isEqual(bytes, handle.getPayload().toByteArray())
                || !ProtocolChecksums.sha256(bytes).equals(handle.getPayloadChecksum())) {
            throw new IllegalArgumentException("Lance output handle differs from durable intent");
        }
    }

    private static LanceWriteFragment parse(byte[] bytes) {
        try {
            return LanceWriteFragment.parseFrom(bytes);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed Lance fragment", malformed);
        }
    }

    private static void validateFragment(LanceOutputHandle output, LanceWriteFragment fragment,
            DistributedWriteCommitContext context, LanceWriteBinding binding, boolean ordinary) {
        var allocation = output.allocation();
        validateAllocation(allocation, fragment);
        validateReferenceIdentity(allocation, fragment, context);
        validateReferenceLocation(allocation, fragment, binding, ordinary);
    }

    private static void validateAllocation(NativeWriteAllocation allocation, LanceWriteFragment fragment) {
        if (fragment.getContractVersion() != 2 || !allocation.datasetUri().equals(fragment.getDatasetUri())
                || !allocation.writeId().equals(fragment.getWriteId())
                || !LanceWriteOperationCodec.matches(allocation.operation(), fragment.getOperation())
                || allocation.readVersion() != fragment.getReadVersion()
                || !MessageDigest.isEqual(allocation.schemaFenceSha256(),
                        fragment.getSchemaFenceSha256().toByteArray())) {
            throw new IllegalArgumentException("Lance fragment differs from fenced winner allocation");
        }
    }

    private static void validateReferenceIdentity(NativeWriteAllocation allocation, LanceWriteFragment fragment,
            DistributedWriteCommitContext context) {
        LanceTransactionReference reference = fragment.getTransaction();
        if (!context.executionId().equals(fragment.getTaskAttempt().getQueryOrJobId())
                || !reference.getTaskAttempt().equals(fragment.getTaskAttempt())
                || !reference.getTenantId().equals(context.tenantId())
                || !reference.getWriteId().equals(allocation.writeId())
                || !reference.getGeneration().equals(allocation.generation())) {
            throw new IllegalArgumentException("Lance fragment reference identity differs from durable intent");
        }
    }

    private static void validateReferenceLocation(NativeWriteAllocation allocation, LanceWriteFragment fragment,
            LanceWriteBinding binding, boolean ordinary) {
        LanceTransactionReference reference = fragment.getTransaction();
        if (ordinary) {
            validateOrdinaryReference(binding, fragment, reference);
        } else {
            SourceWinnerWireShape.requireLegacy(reference);
        }
        String prefix = NativeWriteBinder.attemptPrefix(
                allocation.stagingPrefix(), fragment.getTaskAttempt());
        String expected = prefix + "/transaction-"
                + HexFormat.of().formatHex(reference.getSha256().getDigest().toByteArray()) + ".pb";
        if (reference.getSizeBytes() <= 0 || reference.getSizeBytes() > 64 * 1024 * 1024
                || reference.getSha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || reference.getSha256().getDigest().size() != 32
                || (!reference.getS3VersionId().isEmpty() && (!allocation.datasetUri().startsWith("s3://")
                        || reference.getS3VersionId().equals("null") || reference.getS3VersionIdBytes().size() > 1024))
                || !reference.getRelativeObjectKey().equals(expected)) {
            throw new IllegalArgumentException("Lance fragment reference location or bounds are invalid");
        }
        if (fragment.getRowsWritten() < 0 || fragment.getInputBytes() < 0) {
            throw new IllegalArgumentException("Lance fragment usage exceeds signed control-plane bounds");
        }
    }

    private static void validateOrdinaryReference(LanceWriteBinding binding, LanceWriteFragment fragment,
            LanceTransactionReference reference) {
        if (!reference.hasExactRevision() || !reference.getS3VersionId().isEmpty()
                || !reference.getUnknownFields().asMap().isEmpty() || fragment.getRowsWritten() < 0
                || (fragment.getRowsWritten() == 0 && fragment.getInputBytes() != 0)
                || reference.getSizeBytes() > binding.getOrdinaryFile().getMaximumTransactionBytes()) {
            throw new IllegalArgumentException("Ordinary winner requires its exact original typed receipt");
        }
        var revision = org.pangrova.protocol.storage.ObjectRevisionCodec.decode(reference.getExactRevision());
        if (org.pangrova.common.file.StorageObjectScope.remoteProvider(binding.getDatasetUri())
                .filter(revision.provider()::equals).isEmpty()
                || revision.sizeBytes() != reference.getSizeBytes()) {
            throw new IllegalArgumentException("Ordinary winner differs from its original provider version");
        }
        new org.pangrova.connector.api.metadata.SourceWinnerReceipt(reference.getRelativeObjectKey(), revision,
                HexFormat.of().formatHex(reference.getSha256().getDigest().toByteArray()))
                .requireOriginal(binding.getDatasetUri(), revision.scopeSha256());
        // The Catalog owner independently joins this exact receipt against its original V156/V192 slots.
    }

}
