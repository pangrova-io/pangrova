package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.coordination.api.heartbeat.CacheCatalogSummary;
import org.pangrova.coordination.api.heartbeat.HeartbeatSnapshot;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.RegistryDiscovery;
import org.pangrova.metastore.client.WorkerPrivatePeerVerification;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Member;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Lifecycle;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Snapshot;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.WorkerPrivatePeerPurpose;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerStagePreparation;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;
import org.pangrova.protocol.rest.worker.HeartbeatRequest;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.server.coordinator.http.endpoint.FileCustodyPeerAuthority;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Read-only Coordinator Worker discovery backed by the authoritative Meta
 * WorkerRegistry view. A fixed-cut List starts the projection. Watch can
 * replace it only after the SDK has checked and acknowledged every page.
 */
@org.pangrova.common.concurrency.ThreadSafe
final class MetaWorkerRegistry implements FileCustodyPeerAuthority, WorkerManager.LivePlacement {

    private static final Logger LOG = LoggerFactory.getLogger(MetaWorkerRegistry.class);

    @javax.annotation.concurrent.GuardedBy("this")
    private RegistryDiscovery discovery;
    private final WorkerShuffleDeployment shuffleDeployment;
    @javax.annotation.concurrent.GuardedBy("this")
    private List<CachedWorker> active = List.of();
    @javax.annotation.concurrent.GuardedBy("this")
    private Snapshot activeView;

    private final Supplier<CoordinatorProcessFence> readyCoordinator;
    private final Duration callBudget;

    MetaWorkerRegistry(WorkerShuffleDeployment shuffleDeployment, Supplier<CoordinatorProcessFence> readyCoordinator,
            Duration callBudget) {
        this.shuffleDeployment = Objects.requireNonNull(shuffleDeployment, "shuffleDeployment");
        this.readyCoordinator = Objects.requireNonNull(readyCoordinator, "readyCoordinator");
        this.callBudget = Objects.requireNonNull(callBudget, "callBudget");
    }

    /** The private transport supplies the original peer leaf, independent of FILE authorization. */
    boolean observeTelemetry(byte[] peer, org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest report) {
        RegistryDiscovery selected;
        synchronized (this) {
            selected = discovery;
        }
        if (selected == null) return false;
        var coordinator = readyCoordinator.get();
        return selected.recordWorkerTelemetry(ByteString.copyFrom(peer), report,
                MetaCallDeadline.absoluteAfter(callBudget)) && coordinator.equals(readyCoordinator.get());
    }

    /** No registration or discovery lock is held while Meta verifies the presented certificate. */
    @Override
    public boolean verifyFileCustodyPeer(byte[] originalLeafSha256, WorkerRegistrationIdentity expected) {
        RegistryDiscovery selected;
        synchronized (this) {
            selected = discovery;
        }
        if (selected == null) throw new IllegalStateException("Worker discovery unavailable");
        var coordinator = readyCoordinator.get();
        var identity = WorkerProcessIdentity.newBuilder().setWorkerId(expected.workerId())
                .setAdmissionDomainId(expected.admissionDomainId()).setIncarnationId(expected.incarnationId()).build();
        var result = selected.verifyWorkerPrivatePeer(ByteString.copyFrom(originalLeafSha256), coordinator,
                Optional.of(identity), WorkerPrivatePeerPurpose.WORKER_PRIVATE_PEER_PURPOSE_EXISTING_FILE_CUSTODY,
                MetaCallDeadline.absoluteAfter(callBudget));
        if (result instanceof WorkerPrivatePeerVerification.Unavailable unavailable) {
            if (unavailable.reason().getReason() == WorkerUnavailable.Reason.PERMISSION_DENIED) return false;
            throw new IllegalStateException("Worker FILE custody peer authority unavailable");
        }
        if (!coordinator.equals(readyCoordinator.get())) return false;
        var view = selected.selected().orElseThrow(() -> new IllegalStateException("Worker view expired"));
        var member = view.members().get(expected.workerId());
        if (member == null || member.transportFenced() || member.lease().lifecycle() != Lifecycle.READY
                || !member.lease().expiresAt().isAfter(Instant.now())) return false;
        var observed = ((WorkerPrivatePeerVerification.Verified) result).claim();
        var lease = observed.getLease();
        var inventory = member.registration().registration().getCapabilityInventory();
        return observed.getCut().getGeneration() == view.cut().generation()
                && observed.getCut().getActivationVersion() == view.cut().activation()
                && lease.getFence().equals(member.lease().fence().wireFence())
                && lease.getRegistrationRevision() == member.lease().staticRevision()
                && lease.getRegistrationRecordSha256().equals(member.lease().staticSha256())
                && Long.compareUnsigned(lease.getRevision(), member.lease().revision()) >= 0
                && observed.getCapabilityInventorySha256().equals(
                        ByteString.copyFrom(Sha256Digests.sha256().digest(inventory.toByteArray())));
    }

    /** A still registered original Native-stage peer. A proof here is never permission to dispatch. */
    org.pangrova.metastore.client.SourcePublicationIntentCodec.StageWorker existingNativeStage(
            ByteString leaf, WorkerRegistrationIdentity expected, ByteString requiredInventory, Instant deadline) {
        RegistryDiscovery selected;
        synchronized (this) { selected = discovery; }
        if (selected == null || leaf.size() != 32 || requiredInventory.size() != 32) {
            throw new IllegalStateException("Missing Native stage discovery or inventory");
        }
        var coordinator = readyCoordinator.get();
        var identity = WorkerProcessIdentity.newBuilder().setWorkerId(expected.workerId())
                .setAdmissionDomainId(expected.admissionDomainId()).setIncarnationId(expected.incarnationId()).build();
        var purpose = WorkerPrivatePeerPurpose.WORKER_PRIVATE_PEER_PURPOSE_EXISTING_NATIVE_STAGE;
        var result = selected.verifyWorkerPrivatePeer(leaf, coordinator, Optional.of(identity), purpose, deadline);
        if (!(result instanceof WorkerPrivatePeerVerification.Verified verified) || !coordinator.equals(readyCoordinator.get())) {
            throw new SecurityException("Original Native stage peer is no longer current");
        }
        var observed = verified.claim();
        var view = selected.selected().orElseThrow();
        var member = view.members().get(expected.workerId());
        var lease = observed.getLease();
        if (member == null || member.transportFenced() || member.lease().lifecycle() != Lifecycle.READY
                || !member.lease().expiresAt().isAfter(Instant.now()) || observed.getPurpose() != purpose
                || !observed.getCoordinator().equals(coordinator) || !observed.getOriginalLeafSha256().equals(leaf)
                || !observed.getCapabilityInventorySha256().equals(requiredInventory)
                || !requiredInventory.equals(ByteString.copyFrom(Sha256Digests.sha256().digest(
                        member.registration().registration().getCapabilityInventory().toByteArray())))
                || observed.getCut().getGeneration() != view.cut().generation()
                || observed.getCut().getActivationVersion() != view.cut().activation()
                || !lease.getFence().equals(member.lease().fence().wireFence())
                || !identity.equals(lease.getFence().getIdentity())
                || lease.getRegistrationRevision() != member.lease().staticRevision()
                || !lease.getRegistrationRecordSha256().equals(member.lease().staticSha256())
                || Long.compareUnsigned(lease.getRevision(), member.lease().revision()) < 0) {
            throw new SecurityException("Native stage peer changed in the selected discovery view");
        }
        return new org.pangrova.metastore.client.SourcePublicationIntentCodec.StageWorker(expected.workerId(),
                java.util.UUID.fromString(expected.admissionDomainId()), java.util.UUID.fromString(expected.incarnationId()),
                lease.getFence().getGeneration(), lease.getFence().getFencingToken(),
                HexFormat.of().formatHex(leaf.toByteArray()), observed.getRootEnrollmentRevision(), lease.getRegistrationRevision());
    }

    /** Installs the sole selected discovery only after the current Ready membership can resolve its route. */
    synchronized void install(RegistryDiscovery selected) {
        Objects.requireNonNull(selected, "discovery");
        if (discovery != null) {
            throw new IllegalStateException("Coordinator Meta Worker discovery is already installed");
        }
        discovery = selected;
    }

    /** After a failed or expired Watch the next scheduled refresh starts a new List. */
    void refresh(Instant deadline) {
        RegistryDiscovery selected;
        Snapshot previous;
        synchronized (this) {
            selected = discovery;
            previous = activeView;
        }
        if (selected == null) {
            throw new IllegalStateException("Coordinator Meta Worker discovery is not installed");
        }
        try {
            Objects.requireNonNull(deadline, "deadline");
            // An authenticated empty roster still has a cursor. A missing or
            // expired view does not, even if the converted Worker list survives.
            Snapshot snapshot = previous != null && selected.selected().orElse(null) == previous
                    ? selected.follow(deadline) : selected.resync(deadline);
            Instant now = Instant.now();
            // Advisory telemetry reads use at most half of the remaining
            // selected view lifetime so a slow read cannot consume the
            // authoritative roster cut before publication.
            Instant expiry = snapshot.cut().expiresAt();
            Instant telemetryDeadline = deadline.isBefore(expiry) ? deadline : expiry;
            Duration remaining = Duration.between(now, telemetryDeadline);
            if (remaining.isNegative() || remaining.isZero() || remaining.dividedBy(2).isZero()) {
                telemetryDeadline = now;
            } else if (remaining.dividedBy(2).compareTo(Duration.ofMillis(1)) < 0) {
                telemetryDeadline = now.plusMillis(1);
            } else {
                telemetryDeadline = now.plus(remaining.dividedBy(2)).truncatedTo(java.time.temporal.ChronoUnit.MICROS);
            }
            var published = convert(snapshot, now, Optional.of(new TelemetryRead(selected, telemetryDeadline)));
            if (selected.selected().orElse(null) != snapshot) {
                throw new IllegalStateException("Worker registry view expired before publication");
            }
            synchronized (this) {
                active = published;
                activeView = snapshot;
            }
        } catch (RuntimeException failure) {
            synchronized (this) {
                active = List.of();
                activeView = null;
            }
            throw failure;
        }
    }

    /** Point on the same current registry cut used for actual protected manifest dispatch.
     * No cached HTTP endpoint or placement hint can establish this physical fence. */
    synchronized org.pangrova.protocol.meta.v1.WorkerProcessFence protectedManifestFence(WorkerInfo selected) {
        var now=Instant.now();
        var present=activeWorkerInfos(now).stream().filter(w->w.workerId().equals(selected.workerId())
                && w.workerExecutionIdentity().equals(selected.workerExecutionIdentity())
                && w.host().equals(selected.host()) && w.httpPort()==selected.httpPort()).findFirst().orElseThrow();
        var view=discovery.selected().orElseThrow();
        var member=view.members().get(present.workerId());
        if(view!=activeView || !view.cut().expiresAt().isAfter(now) || member==null || member.transportFenced()
                || member.lease().lifecycle()!=Lifecycle.READY || !member.lease().expiresAt().isAfter(now))throw new SecurityException("Worker is not Ready");
        var fence=member.lease().fence().wireFence();var identity=fence.getIdentity();
        if(!identity.getWorkerId().equals(present.workerId()) || !identity.getAdmissionDomainId().equals(present.workerExecutionIdentity().admissionDomainId())
                || !identity.getIncarnationId().equals(present.workerExecutionIdentity().incarnationId()) || !fence.hasFencingToken() || fence.getFencingToken()<=0)
            throw new SecurityException("Different original metadata Worker");
        return fence;
    }

    /** Current live authoritative ready Workers for placement. */
    @Override
    public List<WorkerInfo> activeWorkerInfos() {
        return activeWorkerInfos(Instant.now());
    }

    synchronized List<WorkerInfo> activeWorkerInfos(Instant now) {
        Snapshot current = activeView == null ? null : discovery.selected().orElse(null);
        if (current == null || !current.cut().expiresAt().isAfter(now)) {
            active = List.of();
            activeView = null;
            return List.of();
        }
        if (current != activeView) {
            // Watch has committed a complete new cut while refresh is fetching advisory samples.
            // Materialize only that cut, with no network calls or telemetry from the previous lease.
            var roster = convert(current, now, Optional.empty());
            if (discovery.selected().orElse(null) != current) {
                active = List.of();
                activeView = null;
                return List.of();
            }
            active = roster;
            activeView = current;
        }
        List<WorkerInfo> result = new ArrayList<>(active.size());
        for (CachedWorker cached : active) {
            if (cached.member().lease().expiresAt().isAfter(now)) {
                var latest = discovery.placementTelemetry(cached.member());
                result.add(cached.placement(latest));
            }
        }
        return discovery.selected().orElse(null) == current ? List.copyOf(result) : List.of();
    }

    @Override
    public void register(WorkerSnapshot worker) {
        throw readOnly();
    }

    @Override
    public boolean refreshRegistration(WorkerSnapshot worker) {
        throw readOnly();
    }

    @Override
    public Optional<WorkerSnapshot> heartbeat(WorkerRegistrationIdentity expected, HeartbeatSnapshot snapshot) {
        throw readOnly();
    }

    @Override
    public boolean unregister(WorkerRegistrationIdentity expected) {
        throw readOnly();
    }

    @Override
    public List<WorkerSnapshot> getActiveWorkers(Duration staleThreshold) {
        Objects.requireNonNull(staleThreshold, "staleThreshold");
        long nowMs = System.currentTimeMillis();
        return activeWorkerInfos(Instant.ofEpochMilli(nowMs)).stream()
                .map(info -> snapshot(info, nowMs))
                .toList();
    }

    @Override
    public Optional<WorkerSnapshot> getWorker(String workerId) {
        Objects.requireNonNull(workerId, "workerId");
        long nowMs = System.currentTimeMillis();
        Instant now = Instant.ofEpochMilli(nowMs);
        return activeWorkerInfos(now).stream()
                .filter(info -> info.workerId().equals(workerId))
                .findFirst()
                .map(info -> snapshot(info, nowMs));
    }

    @Override
    public int expireStale(Duration threshold) {
        // Meta owns Worker lease expiry; this Coordinator never deletes Meta registry state.
        Objects.requireNonNull(threshold, "threshold");
        return 0;
    }

    /** Only the unlocked refresh path reads advisory samples from its own selected registry. */
    private record TelemetryRead(RegistryDiscovery selected, Instant deadline) {}

    private List<CachedWorker> convert(Snapshot snapshot, Instant now, Optional<TelemetryRead> samples) {
        List<CachedWorker> converted = new ArrayList<>(snapshot.members().size());
        for (Member member : snapshot.members().values()) {
            if (member.transportFenced() || member.lease().lifecycle() != Lifecycle.READY
                    || !member.lease().expiresAt().isAfter(now)) continue;
            var polled = samples.flatMap(read -> telemetry(member, read));
            convert(member, now, polled).ifPresent(worker -> converted.add(new CachedWorker(worker, member, polled)));
        }
        return List.copyOf(converted);
    }

    private Optional<WorkerInfo> convert(Member member, Instant now, Optional<HeartbeatRequest> samples) {
        var lease = member.lease();
        if (lease.lifecycle() != Lifecycle.READY || member.transportFenced()
                || !lease.expiresAt().isAfter(now)) {
            return Optional.empty();
        }
        WorkerRegistration registration = member.registration().registration();
        WorkerShuffleDeployment reportedShuffle = shuffle(registration);
        if (!acceptsShuffle(reportedShuffle)) {
            return Optional.empty();
        }
        CapabilityInventory inventory;
        try {
            inventory = CapabilityInventory.parseFrom(registration.getCapabilityInventory());
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Meta Worker capability inventory cannot be decoded", invalid);
        }
        CapabilityInventoryCodec.validate(inventory);
        SoftSample sample = samples.map(MetaWorkerRegistry::softSample).orElse(SoftSample.empty());
        return Optional.of(new WorkerInfo(
                member.workerId(), registration.getHost(), registration.getHttpPort(),
                registration.getTransportPort(), registration.getResultPort(),
                HealthState.ACTIVE, sample.pressure(), sample.cpuUtilization(),
                sample.inFlightTaskCount(), sample.availableMemoryBytes(), now,
                0.0, null, registration.getProtocolVersion(),
                registration.hasRackId() ? registration.getRackId() : null,
                registration.getDataLocalityList(), sample.cacheSummary(), inventory,
                registration.getCopyTlsPort(),
                new WorkerExecutionIdentity(registration.getIdentity().getAdmissionDomainId(),
                        registration.getIdentity().getIncarnationId()),
                reportedShuffle, registration.getCdcIngestSupported(), stagePreparation(registration)));
    }

    private boolean acceptsShuffle(WorkerShuffleDeployment reported) {
        if (shuffleDeployment == null) {
            return true;
        }
        return shuffleDeployment.equals(reported);
    }

    private static WorkerShuffleDeployment shuffle(WorkerRegistration registration) {
        if (!registration.hasShuffle()) {
            return null;
        }
        org.pangrova.protocol.meta.v1.WorkerShuffleDeployment.Mode mode = registration.getShuffle().getMode();
        if (mode == org.pangrova.protocol.meta.v1.WorkerShuffleDeployment.Mode.MODE_UNSPECIFIED) {
            throw new IllegalArgumentException("Meta Worker registration lacks an installed shuffle mode");
        }
        return new WorkerShuffleDeployment(mode.name(),
                registration.getShuffle().hasProvider() ? registration.getShuffle().getProvider() : null);
    }

    private static StagePreparationCapability stagePreparation(WorkerRegistration registration) {
        if (!registration.hasStage()) {
            return null;
        }
        WorkerStagePreparation stage = registration.getStage();
        if (!stage.hasMaxSourceBytes() || stage.getMaxSourceBytes() <= 0) {
            throw new IllegalArgumentException("Meta Worker registration lacks bounded Stage preparation limits");
        }
        StagePublicationMode mode = switch (stage.getMode()) {
            case EXACT_VERSIONED -> StagePublicationMode.EXACT_VERSIONED;
            case GOVERNED_CONTENT -> StagePublicationMode.GOVERNED_CONTENT;
            default -> throw new IllegalArgumentException("Meta Worker registration lacks a Stage preparation mode");
        };
        return new StagePreparationCapability(mode,
                HexFormat.of().formatHex(stage.getBackendScopeSha256().toByteArray()),
                stage.getMaxSourceBytes(), Set.copyOf(stage.getAllowedMimeTypesList()));
    }

    private static Optional<HeartbeatRequest> telemetry(Member member, TelemetryRead read) {
        try {
            Optional<HeartbeatRequest> current = read.selected().readWorkerTelemetry(member, read.deadline());
            if (current.isEmpty()) {
                return Optional.empty();
            }
            HeartbeatRequest sample = current.orElseThrow();
            WorkerRegistration registration = member.registration().registration();
            var protoIdentity = sample.workerExecutionIdentity();
            if (!sample.workerId().equals(member.workerId())
                    || !protoIdentity.admissionDomainId().equals(registration.getIdentity().getAdmissionDomainId())
                    || !protoIdentity.incarnationId().equals(registration.getIdentity().getIncarnationId())
                    || sample.availableMemoryBytes() < 0 || sample.inFlightTaskCount() < 0
                    || !Double.isFinite(sample.cpuUtilization())
                    || sample.cpuUtilization() < 0.0 || sample.cpuUtilization() > 1.0) {
                return Optional.empty();
            }
            return current;
        } catch (RuntimeException invalid) {
            LOG.warn("event=meta_worker_telemetry_ignored workerId={} reason={}",
                    member.workerId(), invalid.getMessage());
            return Optional.empty();
        }
    }

    private static WorkerSnapshot snapshot(WorkerInfo info, long nowMs) {
        return new WorkerSnapshot(
                info.workerId(), info.host(), info.httpPort(), info.transportPort(),
                info.protocolVersion(), info.rackId(), info.dataLocality(),
                info.memoryPressure().name(), info.cpuUtilization(), info.inFlightTaskCount(),
                info.availableMemoryBytes(), nowMs, info.lastHeartbeat().toEpochMilli(),
                info.resultServerPort(), info.cacheSummary(),
                CapabilityInventoryCodec.encode(info.capabilityInventory()),
                info.copyTaskTlsPort(), info.workerExecutionIdentity().admissionDomainId(),
                info.workerExecutionIdentity().incarnationId(), info.shuffleDeployment(),
                info.cdcIngestSupported(), info.stagePreparation());
    }

    private static UnsupportedOperationException readOnly() {
        return new UnsupportedOperationException(
                "Meta WorkerRegistry is read-only; Workers register and renew directly with MetaServer");
    }

    private record SoftSample(MemoryPressure pressure, double cpuUtilization, int inFlightTaskCount,
                              long availableMemoryBytes, CacheCatalogSummary cacheSummary) {
        private static SoftSample empty() {
            return new SoftSample(MemoryPressure.NONE, 0.0, 0, 0L, null);
        }
    }

    private static SoftSample softSample(HeartbeatRequest sample) {
        CacheCatalogSummary cache = sample.cachedFilePaths().isEmpty()
                ? null : new CacheCatalogSummary(sample.cachedFilePaths());
        return new SoftSample(MemoryPressure.valueOf(sample.memoryPressure()), sample.cpuUtilization(),
                sample.inFlightTaskCount(), sample.availableMemoryBytes(), cache);
    }

    private record CachedWorker(WorkerInfo info, Member member, Optional<HeartbeatRequest> polled) {
        WorkerInfo placement(Optional<HeartbeatRequest> latest) {
            if (latest.equals(polled)) return info;
            var sample = latest.map(MetaWorkerRegistry::softSample).orElse(SoftSample.empty());
            return new WorkerInfo(info.workerId(), info.host(), info.httpPort(), info.transportPort(),
                    info.resultServerPort(), info.healthState(), sample.pressure(), sample.cpuUtilization(),
                    sample.inFlightTaskCount(), sample.availableMemoryBytes(), info.lastHeartbeat(),
                    info.performanceScore(), info.resourcePoolId(), info.protocolVersion(), info.rackId(),
                    info.dataLocality(), sample.cacheSummary(), info.admittedInventory(), info.copyTaskTlsPort(),
                    info.workerExecutionIdentity(), info.shuffleDeployment(), info.cdcIngestSupported(),
                    info.stagePreparation());
        }
    }
}
