package org.pangrova.coordinator.query.statement;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonStageExchange;
import org.pangrova.protocol.catalog.PaimonStageMessages;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CompactionStageReceipt;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;

/** Coordinator-only original-task lookup. The service transport supplies an independently authenticated Worker peer. */
@Internal
public final class PaimonWorkerStageOperations implements AutoCloseable {
    public record Peer(String id, WorkerExecutionIdentity identity) {
        public Peer {
            if (id == null || id.isBlank() || identity == null) {
                throw new IllegalArgumentException("Invalid Worker peer");
            }
        }

        public Peer(String id, org.pangrova.protocol.v2.WorkerExecutionIdentity identity) {
            this(id, WorkerExecutionIdentity.from(identity));
        }
    }

    private static final long SESSION_METADATA_BUDGET = 16L * 1024 * 1024;
    private static final int MIN_SESSION_WEIGHT = 16 * 1024;

    private record Key(Peer peer, PaimonStageExchange.Ref ref) {}

    private record Opened(CompactionStageCodec.Work work, PaimonCompactionAuthority.StageReservations stage,
            int metadataWeight) {}

    // Cache immutable original-source metadata only. Every operation still re-enters the
    // live original issuance transaction; eviction or process restart always reopens from PostgreSQL.
    private final Cache<Key, Opened> sessions = Caffeine.newBuilder()
            .maximumWeight(SESSION_METADATA_BUDGET)
            .weigher((Key key, Opened opened) -> opened.metadataWeight())
            .expireAfterAccess(Duration.ofMinutes(1)).build();
    private final ReentrantReadWriteLock lifetime = new ReentrantReadWriteLock(true);
    private boolean closed;
    private final CompactionWorkerTaskAuthority tasks;
    private final Function<SourceCatalogDeployment, PaimonCompactionAuthority.WorkerAccess> authorities;

    public PaimonWorkerStageOperations(CompactionWorkerTaskAuthority tasks,
            Function<SourceCatalogDeployment, PaimonCompactionAuthority.WorkerAccess> authorities) {
        this.tasks = Objects.requireNonNull(tasks);
        this.authorities = Objects.requireNonNull(authorities);
    }

    /** Run one bounded stage operation after resolving its original request and authenticated owner. */
    public PaimonStageMessages.Frame execute(Peer authenticated, PaimonStageMessages.Call call) throws IOException {
        var active = lifetime.readLock();
        active.lock();
        try {
            if (closed) throw new IllegalStateException("Compaction stage control is closed");
            var key = new Key(Objects.requireNonNull(authenticated), call.ref());
            var opened = sessions.getIfPresent(key);
            if (opened == null) {
                opened = reopen(key);
                sessions.put(key, opened);
            }
            return PaimonStageMessages.encode(apply(opened.stage(), opened.work(), call),
                    PaimonStageExchange.MAX_REPLY_BYTES);
        } finally {
            active.unlock();
        }
    }

    /** Drain admitted control calls before retiring the shared catalog and persistence owners. */
    @Override
    public void close() {
        var drain = lifetime.writeLock();
        drain.lock();
        try {
            closed = true;
            sessions.invalidateAll();
            sessions.cleanUp();
        } finally {
            drain.unlock();
        }
    }

    private Opened reopen(Key key) throws IOException {
        var ref = key.ref();
        var authenticated = key.peer();
        var original = tasks.original(ref.run(), ref.page(), ref.group(), ref.attempt()).orElseThrow();
        var event = original.issuance().orElseThrow();
        if (original.drained() || !event.workerId().equals(authenticated.id())) {
            throw new IllegalStateException("Worker does not own the original stage");
        }
        var bytes = tasks.originalRequest(ref.run(), ref.page(), ref.group(), ref.attempt()).orElseThrow().bytes();
        var request = TaskRequest.parseFrom(bytes);
        if (!request.getAttempt().getWorkerExecutionIdentity().equals(authenticated.identity().toProto())
                || !ref.equals(PaimonStageExchange.Ref.of(request))
                || !Arrays.equals(event.issuance().admissionSeal(), CanonicalTaskAdmissionSeals.create(request)
                        .toByteArray())) {
            throw new IllegalStateException("Original stage request or Worker incarnation differs");
        }
        var work = CompactionStageCodec.decodeTask(request);
        var catalog = work.catalog();
        var stage = authorities.apply(new SourceCatalogDeployment(catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), catalog.getCatalogRevision())).openIssuedStage(request);
        var source = PaimonStageExchange.Source.of(stage.recorded());
        var weight = Math.addExact(MIN_SESSION_WEIGHT, bytes.length
                + PaimonStageMessages.encode(source, PaimonStageExchange.MAX_REPLY_BYTES).size());
        return new Opened(work, stage, weight);
    }

    private static Object apply(PaimonCompactionAuthority.StageReservations stage, CompactionStageCodec.Work work,
            PaimonStageMessages.Call call) throws IOException {
        var data = call.value();
        return switch (call.operation()) {
            case OPEN -> {
                stage.requireActive();
                yield PaimonStageExchange.Source.of(stage.recorded());
            }
            case ACTIVE -> {
                stage.requireActive();
                yield true;
            }
            case MEMBERS -> {
                var page = PaimonStageMessages.read(data, PaimonStageExchange.Page.class);
                yield stage.originalMembers(page.start(), page.limit());
            }
            case BEGIN -> {
                stage.beginStage();
                yield true;
            }
            case RESERVE -> {
                var slot = PaimonStageMessages.read(data, PaimonStageExchange.Reserve.class);
                yield stage.reserve(slot.plan(), slot.uri(), slot.bytes(), slot.sha256());
            }
            case START -> {
                stage.start(PaimonStageMessages.read(data, PaimonStagedObject.class));
                yield true;
            }
            case ACKNOWLEDGE -> {
                var mutation = PaimonStageMessages.read(data, PaimonStageExchange.Acknowledged.class);
                stage.acknowledge(mutation.slot(), mutation.revision());
                yield true;
            }
            case OBSERVED -> stage.observed(PaimonStageMessages.read(data, PaimonStagedObject.class));
            case CONFIRM -> {
                var mutation = PaimonStageMessages.read(data, PaimonStageExchange.Confirmed.class);
                yield stage.confirm(mutation.slot(), mutation.revision(), mutation.sha256());
            }
            case SEAL -> {
                var seal = PaimonStageMessages.read(data, PaimonStageExchange.Seal.class);
                stage.sealOutputs(CompactionStageCodec.decodeReceipt(work, CompactionStageReceipt.parseFrom(
                        seal.receipt())), seal.outputs());
                yield true;
            }
        };
    }
}
