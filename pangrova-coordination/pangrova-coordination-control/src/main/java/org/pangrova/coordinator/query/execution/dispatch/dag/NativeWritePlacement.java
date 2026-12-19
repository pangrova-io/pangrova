package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;
import org.pangrova.protocol.catalog.LanceOssOverwriteQualification;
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

    /** Install the independent verified role once for this Coordinator. */
    public synchronized void installOssOverwrite(LanceOssOverwriteQualification proof) {
        if (ossOverwrite != null) {
            throw new IllegalStateException("Original OSS overwrite placement already installed");
        }
        ossOverwrite = Objects.requireNonNull(proof);
    }

    Optional<Predicate<WorkerInfo>> forTask(WriteConfig config, String tenant, List<OperatorBinding> operators) {
        if (config == null) return Optional.empty();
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
