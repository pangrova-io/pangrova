package org.pangrova.worker.bootstrap.membership;

import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;

import java.util.Optional;

/**
 * Hard Worker registration, lease and task-selection authority. The production implementation is
 * MetaServer's typed WorkerRegistryService; HTTP registration is never used when this authority
 * is installed, and task admission uses the same selected channel and exact Ready lease.
 */
public interface WorkerMembership extends TaskAdmissionAuthority, AutoCloseable {
    void register(WorkerRegistrationRequest request, Optional<WorkerProcessFence> predecessor);

    void startRenewal(Runnable permanentFence);

    boolean admissionOpen();

    /** May wait for an in-flight renewal. Only the independent soft telemetry sender may use this snapshot. */
    Optional<WorkerLease> sampleLease();

    /** Exact current Ready lease/fence, or throws when not Ready/live. */
    WorkerLease currentReadyLease();

    /** Advisory bounded soft telemetry for the exact current Ready lease/fence. */
    ReportWorkerSoftTelemetryRequest reportSoftTelemetry(WorkerLease expected, WorkerSoftTelemetry sample);

    void requireLive();

    /** Private pre-plan metadata role; an unenrolled or ordinary implementation cannot authorize it. */
    default java.util.Map<String,Integer> verifyProtectedManifest(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        throw new SecurityException("Original protected Lance manifest verification is not installed");
    }
    default com.google.protobuf.ByteString verifyOrdinaryScalarManifest(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        throw new SecurityException("Original protected Lance manifest verification is not installed");
    }

    default com.google.protobuf.ByteString verifyQualityManifest(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        throw new SecurityException("Original Lance quality manifest verification is not installed");
    }

    default void advanceOriginalBlobReadControl(org.pangrova.protocol.catalog.OriginalBlobReadControlCommand c,
            com.google.protobuf.ByteString ticket,com.google.protobuf.ByteString joined){
        throw new SecurityException("No enrolled original Native read authority");
    }

    void beginDrain();

    void unregisterAfterDrain();

    @Override
    void close();
}
