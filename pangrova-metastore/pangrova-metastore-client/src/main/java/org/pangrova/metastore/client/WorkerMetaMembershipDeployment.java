package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.protocol.meta.v1.WorkerMemberObservation;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerShuffleDeployment;
import org.pangrova.protocol.meta.v1.WorkerStagePreparation;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

/** Actual Worker listener registration through a single selected root Meta connection. */
@Internal
public final class WorkerMetaMembershipDeployment implements AutoCloseable {
    private static final ByteString WORKERS = ByteString.copyFromUtf8("system/worker-registry/v1");
    private final MetaClient client;
    private final ProcessIncarnationStore process;
    private final MetaRoute workers;
    private final MetaRoute root;
    private final Duration lease;
    private final Duration cap;
    private final Duration renewal;
    private final ScheduledExecutorService scheduler;
    private volatile WorkerHardMembership hard;

    /** Resolve only this original Worker registry on the sole already authenticated connection. */
    public WorkerMetaMembershipDeployment(MetaClient client, MetaRoute root, ProcessIncarnationStore process,
            Duration lease, Duration cap, Duration renewal, ScheduledExecutorService scheduler) {
        this.client = Objects.requireNonNull(client);
        this.process = Objects.requireNonNull(process);
        this.lease = Objects.requireNonNull(lease);
        this.cap = Objects.requireNonNull(cap);
        this.renewal = Objects.requireNonNull(renewal);
        this.scheduler = Objects.requireNonNull(scheduler);
        if (cap.isZero() || cap.isNegative() || cap.compareTo(Duration.ofSeconds(5)) > 0) {
            throw new IllegalArgumentException("Invalid Worker control cap");
        }
        Instant deadline = Instant.now().plus(cap).truncatedTo(ChronoUnit.MICROS);
        this.root = root;
        workers = client.resolveScopeRoute(root, WORKERS, deadline);
    }

    /** Fresh route discovery on this original enrolled Worker channel; server selects the exact producer/observer. */
    public void advanceOriginalBlobReadControl(org.pangrova.protocol.catalog.OriginalBlobReadControlCommand c,ByteString ticket,ByteString joined){
        var lease=currentReadyLease();var report=joined.isEmpty()?c.deadline():Instant.now().plus(cap).truncatedTo(ChronoUnit.MILLIS);
        var workflow=MetaCallDeadline.start(report,cap);
        var route=client.resolveScopeRoute(root,ByteString.copyFromUtf8("system/security-source-publication/v1"),
            Instant.now().plusNanos(workflow.remainingNanos()).truncatedTo(ChronoUnit.MICROS));
        requireSameMembership(lease);client.sourcePublicationAuthority(route).advanceOriginalBlobReadControl(c,ticket,joined,report,workflow);requireSameMembership(lease);
    }
    public void recordOriginalStageResult(String execution, ByteString fingerprint, String invocation, int action,
            Integer ordinal, ByteString bytes, Instant deadline) {
        var lease = currentReadyLease();
        var workflow = MetaCallDeadline.start(deadline, cap);
        var route = client.resolveScopeRoute(root, ByteString.copyFromUtf8("system/security-source-publication/v1"),
                Instant.now().plusNanos(workflow.remainingNanos()).truncatedTo(ChronoUnit.MICROS));
        requireSameMembership(lease);
        client.sourcePublicationAuthority(route).recordOriginalStageResult(execution, fingerprint, invocation, action,
                ordinal, bytes, deadline, workflow);
        requireSameMembership(lease);
    }

    /** The route comes from this original Worker selection, never an external endpoint. */
    public SourcePublicationAuthorityClient terminalClient(WorkerExecutionAuthorityClient.SelectedTask selected) {
        selected.requireFresh();
        if (selected.originalFramePolicy().size() != 32) throw new IllegalStateException("No original source task authority");
        return client.sourcePublicationAuthority(selected.sourceRoute());
    }

    /** The only selected current registry route owned by this Worker. */
    public MetaRoute workerRegistryRoute() { return workers; }

    /** Exact physical local process and actual published listeners. No old HTTP request is sent. */
    public synchronized WorkerLease register(WorkerRegistrationRequest original, Optional<WorkerProcessFence> prior) {
        Objects.requireNonNull(original, "original");
        Objects.requireNonNull(prior, "prior");
        var registration = project(original);
        if (hard != null) throw new IllegalStateException("Original Worker host already registered");
        if (prior.isPresent() || process.retiredIncarnations().isEmpty()) {
            return registerInternal(registration, prior, false);
        }
        var resolved = resolveMetaPredecessor(registration);
        return registerInternal(registration, resolved.fence(), resolved.metaAbsent());
    }

    synchronized WorkerLease registerSelected(WorkerRegistration registration, Optional<WorkerProcessFence> prior) {
        return registerInternal(registration, prior, false);
    }

    private WorkerLease registerInternal(WorkerRegistration registration, Optional<WorkerProcessFence> prior,
            boolean metaAbsent) {
        if (hard != null) throw new IllegalStateException("Original Worker host already registered");
        var local = process.identity();
        if (!registration.getIdentity().getAdmissionDomainId().equals(local.ownershipDomainId())
                || !registration.getIdentity().getIncarnationId().equals(local.incarnationId())) {
            throw new IllegalArgumentException("Worker registration differs from actual local process");
        }
        if (prior.isPresent()) {
            var predecessor = prior.orElseThrow();
            var id = predecessor.getIdentity();
            if (!id.getWorkerId().equals(registration.getIdentity().getWorkerId())
                    || !process.isRetired(new ProcessIncarnationStore.Identity(
                            id.getAdmissionDomainId(), id.getIncarnationId()))
                    || !predecessor.hasGeneration() || !predecessor.hasFencingToken()
                    || predecessor.getGeneration() == 0 || predecessor.getFencingToken() <= 0) {
                throw new IllegalArgumentException("No exact independently supplied retired local predecessor");
            }
        } else if (!process.retiredIncarnations().isEmpty() && !metaAbsent) {
            throw new IllegalArgumentException("Prior local process exists; exact Meta predecessor recovery required");
        }
        var session = client.workerMembership(workers, registration, lease);
        // Preserve same entered session on unknown startup; never construct a new one to retry Register.
        hard = new WorkerHardMembership(session, lease, cap, renewal, scheduler);
        return hard.registerReady(prior);
    }

    /**
     * Exact selected Meta current-member fence for a restarted local Worker directory.
     * Known absence is authoritative and permits an initial registration; every member,
     * malformed response, denial or outage must resolve to a retired local predecessor or fail closed.
     * The selected MetaServer must authorize this Worker's own current-member point read.
     */
    private ResolvedPredecessor resolveMetaPredecessor(WorkerRegistration registration) {
        var response = client.getWorker(workers, GetWorkerRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(workers))
                .setWorkerId(registration.getIdentity().getWorkerId())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(
                        Instant.now().plus(cap).truncatedTo(ChronoUnit.MICROS)))
                .build());
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Meta current Worker member read unavailable: "
                    + response.getUnavailable().getReason());
        }
        if (!response.hasObservation()) {
            throw new IllegalStateException("Meta current Worker member read returned no observation");
        }
        return switch (response.getObservation().getValueCase()) {
            case ABSENT -> new ResolvedPredecessor(Optional.empty(), true);
            case MEMBER -> new ResolvedPredecessor(
                    Optional.of(exactPredecessor(response.getObservation().getMember(), registration)), false);
            case FENCED -> throw new IllegalStateException("Meta current Worker member read was fenced");
            default -> throw new IllegalStateException("Meta current Worker member read is incomplete");
        };
    }

    private WorkerProcessFence exactPredecessor(WorkerMemberObservation member, WorkerRegistration registration) {
        var fence = member.getLease().getFence();
        var id = fence.getIdentity();
        var local = process.identity();
        if (!id.getWorkerId().equals(registration.getIdentity().getWorkerId())
                || !id.getAdmissionDomainId().equals(local.ownershipDomainId())
                || !process.isRetired(new ProcessIncarnationStore.Identity(
                        id.getAdmissionDomainId(), id.getIncarnationId()))
                || !fence.hasGeneration() || !fence.hasFencingToken()
                || fence.getGeneration() == 0 || fence.getFencingToken() <= 0) {
            throw new IllegalArgumentException("Meta current Worker is not an exact retired local predecessor");
        }
        return fence;
    }

    private record ResolvedPredecessor(Optional<WorkerProcessFence> fence, boolean metaAbsent) {
        private ResolvedPredecessor {
            Objects.requireNonNull(fence, "fence");
            if (fence.isPresent() && metaAbsent) {
                throw new IllegalArgumentException("Meta absence cannot carry a predecessor fence");
            }
        }
    }

    /**
     * Report one bounded advisory sample for the exact same ongoing Ready lease.
     * Failures are surfaced to the advisory sender, never to hard fencing or admission.
     */
    public ReportWorkerSoftTelemetryRequest reportSoftTelemetry(WorkerLease expected, WorkerSoftTelemetry sample) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(sample, "sample");
        var current = requireHard().requireSameMembership(expected);
        if (current.getLifecycle() != WorkerLifecycle.WORKER_READY) {
            throw new IllegalStateException("Worker hard Meta lease is not Ready for soft telemetry");
        }
        var request = ReportWorkerSoftTelemetryRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(workers))
                .setExpected(current.getFence())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(
                        Instant.now().plus(cap).truncatedTo(ChronoUnit.MICROS)))
                .setSample(sample)
                .build();
        var response = client.reportWorkerSoftTelemetry(workers, request);
        if (response.hasUnavailable()) {
            var reason = response.getUnavailable().getReason();
            var status = reason == WorkerUnavailable.Reason.PERMISSION_DENIED
                    ? io.grpc.Status.PERMISSION_DENIED : io.grpc.Status.UNAVAILABLE;
            throw status.withDescription("Worker soft telemetry not accepted: " + reason).asRuntimeException();
        }
        if (!response.hasAccepted()) {
            throw new IllegalStateException("Worker soft telemetry returned no acceptance");
        }
        return request;
    }

    public void startRenewal(Runnable permanentFence) { requireHard().startRenewal(permanentFence); }
    /** Snapshot under the renewal owner, releasing it before sampling resources or calling the provider. */
    public Optional<WorkerLease> sampleLease() { return requireHard().sampleLease(); }

    public boolean admissionOpen() {
        var value = hard;
        return value != null && value.admissionOpen();
    }

    /** Select a task once under the original process membership and a single caller budget. */
    public WorkerExecutionAuthorityClient.SelectedTask readSelection(WorkerExecutionAuthorityClient authority,
            TaskAdmissionSealRequest seal, ByteString approval) {
        return requireHard().readSelection(authority, seal, approval);
    }

    /** Check an exit-only observation under this membership's original Ready fence. */
    public void requireCompactionSeal(WorkerExecutionAuthorityClient authority, TaskAdmissionSealRequest seal) {
        requireHard().requireCompactionSeal(authority, seal);
    }

    /** Latest actual committed Ready lease after renewal. */
    public WorkerLease currentReadyLease() { return requireHard().currentReadyLease(); }

    /** Only the same existing Ready/Draining process, never a new task grant. */
    public WorkerLease requireSameMembership(WorkerLease originallyReady) {
        return requireHard().requireSameMembership(originallyReady);
    }

    public void requireLive() { requireHard().requireLive(); }
    public void beginDrain() {
        var value = hard;
        if (value != null) value.beginDrain();
    }
    public void unregisterAfterDrain() {
        var value = hard;
        if (value != null) value.unregisterAfterDrain();
    }
    @Override public void close() {
        var value = hard;
        if (value != null) value.close();
    }

    private WorkerHardMembership requireHard() {
        var value = hard;
        if (value == null) throw new IllegalStateException("Original Worker hard Meta registration not ready");
        return value;
    }

    static WorkerRegistration project(WorkerRegistrationRequest original) {
        var identity = original.workerExecutionIdentity();
        var registration = WorkerRegistration.newBuilder().setIdentity(WorkerProcessIdentity.newBuilder()
                .setWorkerId(original.workerId()).setAdmissionDomainId(identity.admissionDomainId())
                .setIncarnationId(identity.incarnationId())).setHost(original.httpHost())
                .setHttpPort(original.httpPort()).setTransportPort(original.transportPort())
                .setResultPort(original.resultServerPort()).setCopyTlsPort(original.copyTaskTlsPort())
                .setProtocolVersion(original.protocolVersion()).setCdcIngestSupported(original.cdcIngestSupported())
                .setCapabilityInventory(ByteString.copyFrom(
                        Base64.getDecoder().decode(original.capabilityInventory())));
        if (original.rackId() != null) registration.setRackId(original.rackId());
        if (original.dataLocality() != null) registration.addAllDataLocality(original.dataLocality());
        if (original.shuffleMode() != null) {
            var shuffle = WorkerShuffleDeployment.newBuilder()
                    .setMode(WorkerShuffleDeployment.Mode.valueOf(original.shuffleMode()));
            if (original.shuffleProvider() != null) shuffle.setProvider(original.shuffleProvider());
            registration.setShuffle(shuffle);
        }
        if (original.stagePreparation() != null) {
            var stage = original.stagePreparation();
            registration.setStage(WorkerStagePreparation.newBuilder()
                    .setMode(WorkerStagePreparation.Mode.valueOf(stage.mode().name()))
                    .setBackendScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(stage.backendSha256())))
                    .setMaxSourceBytes(stage.maxSourceBytes())
                    .addAllAllowedMimeTypes(stage.allowedMimeTypes().stream().sorted().toList()));
        }
        return registration.build();
    }
}
