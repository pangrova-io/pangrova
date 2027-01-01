package org.pangrova.server.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.IcebergWriteTaskContract.Head;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.metastore.client.WorkerExecutionAuthorityClient;
import org.pangrova.metastore.client.WorkerMetaMembershipDeployment;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Owns the authenticated transport, hard membership and selected task reads for one Worker process.
 * The caller owns the renewal scheduler, process ledger and physical task drain.
 */
public final class WorkerMetaSession implements AutoCloseable {
    private final MetaClientDeployment deployment;
    private final WorkerMetaMembershipDeployment membership;
    private final WorkerExecutionAuthorityClient executionAuthority;

    /** Pin the enrolled leaf before the first Worker registry route read. */
    public WorkerMetaSession(MetaDeploymentSettings.WorkerIdentity selected, ProcessIncarnationStore process,
            Duration lease, Duration callCap, Duration renewal, ScheduledExecutorService scheduler) {
        Objects.requireNonNull(callCap, "callCap");
        Objects.requireNonNull(selected, "selected");
        Objects.requireNonNull(process, "process");
        Objects.requireNonNull(scheduler, "scheduler");
        this.deployment = new MetaClientDeployment(selected.deployment());
        try {
            deployment.client().requireLocalLeafSha256(selected.leafSha256());
            this.membership = new WorkerMetaMembershipDeployment(deployment.client(), deployment.route(),
                    process, lease, callCap, renewal, scheduler);
            this.executionAuthority = deployment.client().workerExecutionAuthority(
                    deployment.route(), membership.workerRegistryRoute());
        } catch (RuntimeException failure) {
            try {
                deployment.close();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /** Register the actual listeners once, preserving an uncertain result for receipt resolution. */
    public void register(WorkerRegistrationRequest request, Optional<WorkerProcessFence> predecessor) {
        membership.register(request, predecessor);
    }

    /** Start one renewal owner for this process after Ready has committed. */
    public void startRenewal(Runnable permanentFence) {
        membership.startRenewal(permanentFence);
    }

    /** Test the local hard lease without blocking on an in-flight renewal. */
    public boolean admissionOpen() {
        return membership.admissionOpen();
    }

    /** Observe the committed lease for advisory sampling after an in-flight renewal. */
    public Optional<WorkerLease> sampleLease() {
        return membership.sampleLease();
    }

    /** The existing Worker mTLS session, not a coordinator or component-wide reader. */
    public java.util.Map<String,Integer> verifyProtectedManifest(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        var before=membership.currentReadyLease().getFence();
        var deadline=Instant.ofEpochMilli(request.getDeadlineEpochMs());
        var cut=org.pangrova.metastore.client.MetaCallDeadline.start(deadline,Duration.ofSeconds(5));
        var fields=org.pangrova.metastore.client.LanceProtectedPreplan.verify(deployment.client(),deployment.route(),before,request,cut);
        if(!before.equals(membership.currentReadyLease().getFence()))throw new SecurityException("Protected manifest Worker changed");
        return fields;
    }
    public com.google.protobuf.ByteString verifyOrdinaryScalarManifest(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        var before=membership.currentReadyLease().getFence();
        var deadline=Instant.ofEpochMilli(request.getDeadlineEpochMs());
        var cut=org.pangrova.metastore.client.MetaCallDeadline.start(deadline,Duration.ofSeconds(5));
        var fields=org.pangrova.metastore.client.LanceScalarPreplan.verify(deployment.client(),deployment.route(),before,request,cut);
        if(!before.equals(membership.currentReadyLease().getFence()))throw new SecurityException("Scalar manifest Worker changed");
        return fields;
    }


    public com.google.protobuf.ByteString verifyQualityManifest(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        var before=membership.currentReadyLease().getFence();
        var deadline=Instant.ofEpochMilli(request.getDeadlineEpochMs());
        var cut=org.pangrova.metastore.client.MetaCallDeadline.start(deadline,Duration.ofSeconds(5));
        var pin=org.pangrova.metastore.client.LanceQualityPreplan.verify(deployment.client(),deployment.route(),before,request,cut);
        if(!before.equals(membership.currentReadyLease().getFence()))throw new SecurityException("Lance quality manifest Worker changed");
        return pin;
    }

    /** Return the current Ready lease or reject admission. */
    public WorkerLease currentReadyLease() {
        return membership.currentReadyLease();
    }

    /** Report advisory telemetry for the exact Ready lease that sampled it. */
    public ReportWorkerSoftTelemetryRequest reportSoftTelemetry(WorkerLease expected, WorkerSoftTelemetry sample) {
        return membership.reportSoftTelemetry(expected, sample);
    }

    /** Only the evidence belonging to the verified task purpose crosses into the execution runtime.
     * Routes, the client and the mutable workflow budget stay in the membership service. */
    public static final class TaskSelection {
        private final WorkerExecutionAuthorityClient.SelectedTask selected;

        private TaskSelection(WorkerExecutionAuthorityClient.SelectedTask selected) {
            this.selected = Objects.requireNonNull(selected);
        }

        public long originalControlEpoch() { return selected.originalControlEpoch(); }
        public Instant expiresAt() { return selected.expiresAt(); }
        public Optional<Head> writeHead() { return selected.writeHead(); }
        public Optional<WorkerExecutionAuthorityClient.MaterializationReaderEvidence> materializationReader() {
            return selected.materializationReader();
        }
        public Optional<ByteString> materializationEmptyDeclaration() {
            return selected.materializationEmptyDeclaration();
        }
        public Optional<ByteString> shuffleIcebergNativeInput() { return selected.shuffleIcebergNativeInput(); }
        public Optional<ByteString> materializationNativeInput() { return selected.materializationNativeInput(); }
        public Optional<ByteString> ordinaryScalarInput() { return selected.ordinaryScalarInput(); }
        public Optional<ByteString> lanceQualityInput() { return selected.lanceQualityInput(); }
        public Optional<ByteString> protectedLanceInput() { return selected.protectedLanceInput(); }
    }

    /** Require the same Ready membership around the exact original task selection. */
    public TaskSelection readSelection(TaskAdmissionSealRequest seal, ByteString approval) {
        return new TaskSelection(membership.readSelection(executionAuthority, seal, approval));
    }

    /** Only the local exit registry may consume this observation. */
    public void requireCompactionSeal(TaskAdmissionSealRequest seal) {
        membership.requireCompactionSeal(executionAuthority, seal);
    }

    public WorkerExecutionAuthorityClient.SelectedTask selectOriginalTerminal(TaskAdmissionSealRequest seal) {
        var selected = membership.readSelection(executionAuthority, seal, ByteString.EMPTY);
        if (selected.originalFramePolicy().size() != 32) throw new IllegalStateException("Not an issued original source task");
        return selected;
    }

    public org.pangrova.metastore.client.SourcePublicationAuthorityClient terminalClient(
            WorkerExecutionAuthorityClient.SelectedTask selected) {
        return membership.terminalClient(selected);
    }

    public void advanceOriginalBlobReadControl(org.pangrova.protocol.catalog.OriginalBlobReadControlCommand c,ByteString ticket,ByteString joined){
        membership.advanceOriginalBlobReadControl(c,ticket,joined);
    }
    public void recordOriginalStageResult(String execution, ByteString fingerprint, String invocation, int action,
            Integer ordinal, ByteString bytes, Instant deadline) {
        membership.recordOriginalStageResult(execution, fingerprint, invocation, action, ordinal, bytes, deadline);
    }

    public void requireSameMembership(WorkerLease selected) { membership.requireSameMembership(selected); }

    /** Require the original hard membership to remain live. */
    public void requireLive() {
        membership.requireLive();
    }

    /** Fence new work while maintaining the hard lease during the physical drain. */
    public void beginDrain() {
        membership.beginDrain();
    }

    /** Retire the same process after the host has joined all physical work. */
    public void unregisterAfterDrain() {
        membership.unregisterAfterDrain();
    }

    /** An unresolved operation still owns the channel and its lease maintenance. */
    @Override
    public void close() {
        membership.close();
        deployment.close();
    }
}
