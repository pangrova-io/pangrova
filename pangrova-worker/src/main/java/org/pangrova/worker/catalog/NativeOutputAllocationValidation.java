package org.pangrova.worker.catalog;

import org.pangrova.protocol.write.LanceWriteOperationCodec;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.write.PhysicalFileWriteBindingFactory;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.PhysicalFileWriteBinding;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import java.security.MessageDigest;

/** Compares canonical Native bindings to the connector's exact decoded allocation. */
final class NativeOutputAllocationValidation {
    private NativeOutputAllocationValidation() {}

    static void validateTask(TaskRequest request, ConnectorOutputTableHandle handle) {
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        if (output.hasPhysical()) {
            var physical = output.getPhysical();
            validate(physical, handle);
            if (request.getExecutionOptions().getWrite().getFileFormat() != physical.getFileFormat()
                    || physical.getFilesList().stream()
                            .anyMatch(file -> !file.getTaskAttempt().equals(request.getAttempt()))
                    || !NativeWriteBinder.attemptPrefix(
                                    physical.getAllocationPrefix(), request.getAttempt())
                            .equals(physical.getAttemptPrefix())) {
                throw mismatch();
            }
            return;
        }
        var binding = output.getLance();
        validate(binding, handle);
        var allocation = handle.nativeWriteAllocation().orElseThrow();
        if (handle.nativeOriginalArrowInputAllocation().isPresent()) {
            OriginalArrowInputTaskPlan.require(request);
        }
        if (request.getExecutionOptions().getWrite().getFileFormat() != FileFormat.FILE_FORMAT_LANCE
                || !NativeWriteBinder.attemptPrefix(
                                allocation.stagingPrefix(), request.getAttempt())
                        .equals(binding.getTransactionStagingPrefix())) {
            throw mismatch();
        }
    }

    static void validate(PhysicalFileWriteBinding binding, ConnectorOutputTableHandle handle) {
        var allocation =
                handle.nativePhysicalWriteAllocation()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "Physical binding requires the exact connector "
                                                        + "physical output handle"));
        var expected =
                PhysicalFileWriteBindingFactory.template(allocation).toBuilder()
                        .setCatalog(binding.getCatalog())
                        .setOutputHandle(binding.getOutputHandle())
                        .build();
        if (!binding.getAttemptPrefix().isEmpty()) {
            if (binding.getFilesCount() == 0 || !binding.getFiles(0).hasTaskAttempt()) {
                throw mismatch();
            }
            expected =
                    NativeWriteBinder.bindPhysical(
                            expected, binding.getFiles(0).getTaskAttempt());
        }
        if (!expected.equals(binding)) {
            throw mismatch();
        }
    }

    static void validate(LanceWriteBinding binding, ConnectorOutputTableHandle handle) {
        requireQualifiedInput(binding, handle);
        validateLanceAllocation(binding, handle);
    }

    static void validateLanceAllocation(LanceWriteBinding binding, ConnectorOutputTableHandle handle) {
        var allocation =
                handle.nativeWriteAllocation()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "Native binding requires a Native connector output handle"));
        if (!allocation.datasetUri().equals(binding.getDatasetUri())
                || !LanceWriteOperationCodec.matches(allocation.operation(), binding.getOperation())
                || allocation.readVersion() != binding.getExpectedReadVersion()
                || !allocation.writeId().equals(binding.getWriteId())
                || !allocation.generation().equals(binding.getGeneration())) {
            throw mismatch();
        }
        var accepted = handle.acceptedWriteBaseSnapshot();
        if (handle.acceptedWriteBaseExtent() && (accepted.isEmpty() || !binding.hasOriginalInputAllocation()
                || binding.hasOrdinaryFile()
                || binding.getOperation() != org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                || (binding.getOriginalInputAllocation().hasRetainedMedia()
                        && binding.getOriginalInputAllocation().hasRetainedFile())
                || (binding.getOriginalInputAllocation().hasRetainedFile()
                        && !binding.getDatasetUri().startsWith("s3://")))) {
            throw mismatch();
        }
        if (binding.hasBaseSnapshot() != accepted.isPresent()
                || (accepted.isPresent()
                        && !(handle.acceptedWriteBaseExtent()
                                ? org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(
                                        accepted.orElseThrow(), binding.getCatalog())
                                : org.pangrova.protocol.source.SourceSnapshotCodec.encode(
                                        accepted.orElseThrow(), binding.getCatalog()))
                                .equals(binding.getBaseSnapshot()))) {
            throw mismatch();
        }
        if (handle.acceptedWriteBaseExtent() && binding.getOriginalInputAllocation().hasRetainedMedia()) {
            org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalInput(
                    binding.getOriginalInputAllocation().getRetainedMedia(), binding);
        }
        if (handle.acceptedWriteBaseExtent() && binding.getOriginalInputAllocation().hasRetainedFile()) {
            // Actual task admission independently compares this selected execution to its sealed attempt.
            org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.requireRetainedFile(binding,
                    binding.getOriginalInputAllocation().getRetainedFile().getExecutionId(),
                    accepted.orElseThrow().tenant());
        }
        validateSchemaAndStaging(binding, allocation);
        org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.requireConnectorProfile(binding, handle);
    }

    private static void requireQualifiedInput(LanceWriteBinding binding, ConnectorOutputTableHandle handle) {
        if (binding.hasOrdinaryFile()) {
            throw new UnsupportedOperationException("Ordinary Dataset file staging is not qualified");
        }
        var original = handle.nativeOriginalArrowInputAllocation();
        if (original.isEmpty() && (binding.hasOriginalInputAllocation() || binding.hasOriginalInputTask())) {
            throw new UnsupportedOperationException("Original Arrow input requires its private retained producer host");
        }
        if (original.isPresent() && !OriginalArrowInputAllocationCodec.matchesConnectorAllocation(
                original.orElseThrow(), binding)) {
            throw mismatch();
        }
    }

    private static void validateSchemaAndStaging(
            LanceWriteBinding binding, NativeWriteAllocation allocation) {
        if (!allocation.stagingPrefix().equals(binding.getAllocationStagingPrefix())
                || !allocation.writeColumnNames().equals(binding.getWriteColumnNamesList())
                || binding.getSchemaFenceSha256().getAlgorithm()
                        != Checksum.Algorithm.ALGORITHM_SHA256
                || !MessageDigest.isEqual(
                        allocation.schemaFenceSha256(),
                        binding.getSchemaFenceSha256().getDigest().toByteArray())) {
            throw mismatch();
        }
    }

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException(
                "Native output binding differs from connector allocation");
    }
}
