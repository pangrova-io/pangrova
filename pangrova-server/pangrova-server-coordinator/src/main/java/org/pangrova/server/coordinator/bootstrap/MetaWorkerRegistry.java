package org.pangrova.server.coordinator.bootstrap;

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
import org.pangrova.metastore.client.RegistryDiscovery;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Member;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Lifecycle;
import org.pangrova.metastore.client.WorkerRegistryWatchProjection.Snapshot;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerStagePreparation;
import org.pangrova.protocol.rest.worker.HeartbeatRequest;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.scheduler.api.enums.HealthState;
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

/**
 * Read-only Coordinator Worker discovery backed by the authoritative Meta
 * WorkerRegistry view. A fixed-cut List starts the projection. Watch can
 * replace it only after the SDK has checked and acknowledged every page.
 */
@org.pangrova.common.concurrency.ThreadSafe
final class MetaWorkerRegistry implements WorkerManager.ExternalWorkerRegistry {

    private static final Logger LOG = LoggerFactory.getLogger(MetaWorkerRegistry.class);

    private RegistryDiscovery discovery;
    private final WorkerShuffleDeployment shuffleDeployment;
    @javax.annotation.concurrent.GuardedBy("this")
    private List<CachedWorker> active = List.of();
    @javax.annotation.concurrent.GuardedBy("this")
    private Snapshot activeView;

    /** Binds the installed shuffle policy before the selected Worker route is resolved after Ready. */
    MetaWorkerRegistry(WorkerShuffleDeployment shuffleDeployment) {
        this.shuffleDeployment = Objects.requireNonNull(shuffleDeployment, "shuffleDeployment");
    }

    /** Binds one selected Meta discovery stream to the Coordinator's installed shuffle policy. */
    MetaWorkerRegistry(RegistryDiscovery discovery, WorkerShuffleDeployment shuffleDeployment) {
        this(shuffleDeployment);
        install(discovery);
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
            List<CachedWorker> converted = new ArrayList<>(snapshot.members().size());
            for (Member member : snapshot.members().values()) {
                convert(member, now, telemetryDeadline).ifPresent(worker ->
                        converted.add(new CachedWorker(worker, member.lease().expiresAt())));
            }
            List<CachedWorker> published = List.copyOf(converted);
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

    /** Current live authoritative ready Workers for placement. */
    List<WorkerInfo> activeWorkerInfos() {
        return activeWorkerInfos(Instant.now());
    }

    synchronized List<WorkerInfo> activeWorkerInfos(Instant now) {
        if (activeView == null || !activeView.cut().expiresAt().isAfter(now)
                || discovery.selected().orElse(null) != activeView) {
            active = List.of();
            activeView = null;
            return List.of();
        }
        List<WorkerInfo> result = new ArrayList<>(active.size());
        for (CachedWorker cached : active) {
            if (cached.leaseExpiresAt().isAfter(now)) {
                result.add(cached.info());
            }
        }
        return List.copyOf(result);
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

    private Optional<WorkerInfo> convert(Member member, Instant now, Instant deadline) {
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
        SoftSample sample = telemetry(member, deadline).orElse(SoftSample.empty());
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

    private Optional<SoftSample> telemetry(Member member, Instant deadline) {
        try {
            Optional<HeartbeatRequest> current = discovery.readWorkerTelemetry(member, deadline);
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
            CacheCatalogSummary cache = sample.cachedFilePaths().isEmpty()
                    ? null : new CacheCatalogSummary(sample.cachedFilePaths());
            return Optional.of(new SoftSample(MemoryPressure.valueOf(sample.memoryPressure()),
                    sample.cpuUtilization(), sample.inFlightTaskCount(),
                    sample.availableMemoryBytes(), cache));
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

    private record CachedWorker(WorkerInfo info, Instant leaseExpiresAt) {}
}
