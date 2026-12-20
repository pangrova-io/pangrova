package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.pangrova.coordinator.file.importing.RetainedStageFileIssuer;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;
import org.pangrova.protocol.catalog.LanceOssOverwriteQualification;
import org.pangrova.protocol.catalog.LanceOssStableMutationQualification;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.scheduler.placement.WorkerCapabilityMatcher;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;

/** Placement for independently qualified original Native output routes. */
public final class NativeWritePlacement {
    private volatile LanceOssOverwriteQualification ossOverwrite;
    private volatile LanceOssStableMutationQualification ossMutation;

    synchronized void installOssStableMutation(LanceOssStableMutationQualification proof) {
        if (ossMutation != null) {
            throw new IllegalStateException("Original OSS stable mutation placement already installed");
        }
        ossMutation = Objects.requireNonNull(proof);
    }

    private volatile RetainedStageFileIssuer.Installed retainedFile;

    synchronized void installRetainedFile(RetainedStageFileIssuer.Installed proof) {
        if (retainedFile != null) throw new IllegalStateException("Original FILE role already installed");
        retainedFile = Objects.requireNonNull(proof);
    }

    /** Install the independent verified role once for this Coordinator. */
    public synchronized void installOssOverwrite(LanceOssOverwriteQualification proof) {
        if (ossOverwrite != null) {
            throw new IllegalStateException("Original OSS overwrite placement already installed");
        }
        ossOverwrite = Objects.requireNonNull(proof);
    }

    Optional<Predicate<WorkerInfo>> forTask(WriteConfig config, String tenant, List<OperatorBinding> operators) {
        if (config == null) return Optional.empty();
        if ("INSERT".equals(config.writeMode()) && "LANCE".equalsIgnoreCase(config.fileFormat())
                && config.outputBindingBase64() != null && !config.outputBindingBase64().isBlank()) {
            var binding = config.decodeOutputBinding().getLance();
            var input = binding.getOriginalInputAllocation();
            if (input.hasRetainedFile()) {
                var role = retainedFile;
                if (role == null || !operators.isEmpty()) {
                    throw new IllegalStateException("Retained FILE needs the installed source-free writer");
                }
                var source = input.getRetainedFile();
                OriginalArrowInputAllocationCodec.requireRetainedFile(binding, source.getExecutionId(), tenant);
                var scope = java.util.HexFormat.of().formatHex(source.getRevision().getScopeSha256().toByteArray());
                return Optional.of(worker -> {
                    if (!role.workerId().equals(worker.workerId())
                            || !role.identity().equals(worker.workerExecutionIdentity())
                            || worker.healthState() != HealthState.ACTIVE
                            || worker.copyTaskTlsPort() <= 0) {
                        return false;
                    }
                    role.role().requireMatches(scope, worker.capabilityInventory());
                    return true;
                });
            }
        }
        if (("UPDATE".equals(config.writeMode()) || "MERGE".equals(config.writeMode()))
                && "LANCE".equalsIgnoreCase(config.fileFormat())) {
            var binding = config.decodeOutputBinding().getLance();
            if (!LanceOrdinaryFilePlan.matchesMode(binding, config.writeMode()) || !binding.hasOrdinaryFile()
                    || !binding.hasBaseSnapshot() || !binding.getOrdinaryFile().hasBaseManifest()
                    || binding.hasOriginalInputAllocation() || binding.hasOriginalInputTask()) {
                throw new IllegalArgumentException("Stable row mutation requires its ordinary accepted parent");
            }
            var accepted = SourceSnapshotCodec.decode(binding.getBaseSnapshot(), binding.getCatalog());
            if (!tenant.equals(accepted.tenant()) || !binding.getDatasetUri().equals(accepted.datasetUri())
                    || binding.getExpectedReadVersion() != accepted.version()
                    || !binding.getSchemaFenceSha256().equals(binding.getBaseSnapshot().getPhysicalSchemaSha256())) {
                throw new IllegalArgumentException("Stable row mutation differs from its original source");
            }
            if (accepted.datasetUri().startsWith("oss://")) {
                LanceOrdinaryFilePlan.requireStableMutationParent(binding);
                var role = ossMutation;
                if (role == null) {
                    throw new IllegalStateException("Original OSS stable mutation placement is unavailable");
                }
                return Optional.of(worker -> worker.healthState() == HealthState.ACTIVE
                        && role.supports(accepted, binding.getCatalog(), binding.getOperation(), worker.workerId(),
                                worker.workerExecutionIdentity(), worker.capabilityInventory())
                        && WorkerCapabilityMatcher.supports(worker.capabilityInventory(), operators));
            }
            // The ordinary S3 terminal writer retains its regular task admission and custody.
            return Optional.empty();
        }
        if (!"OVERWRITE".equals(config.writeMode())) return Optional.empty();
        var output = config.decodeOutputBinding();
        if (!output.hasLance() || !output.getLance().getDatasetUri().startsWith("oss://")) return Optional.empty();
        var binding = output.getLance();
        var role = ossOverwrite;
        if (role == null || !binding.hasOrdinaryFile() || !binding.hasBaseSnapshot()
                || binding.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE) {
            throw new IllegalStateException("Original Lance OSS overwrite placement is unavailable");
        }
        var accepted = SourceSnapshotCodec.decode(binding.getBaseSnapshot(), binding.getCatalog());
        if (!tenant.equals(accepted.tenant()) || !binding.getDatasetUri().equals(accepted.datasetUri())
                || binding.getExpectedReadVersion() != accepted.version()) {
            throw new IllegalArgumentException("Ordinary OSS write placement differs from the original source");
        }
        return Optional.of(worker -> worker.healthState() == HealthState.ACTIVE
                && role.supports(accepted, binding.getCatalog(), worker.workerId(),
                        worker.workerExecutionIdentity(), worker.capabilityInventory())
                && WorkerCapabilityMatcher.supports(worker.capabilityInventory(), operators));
    }
}
