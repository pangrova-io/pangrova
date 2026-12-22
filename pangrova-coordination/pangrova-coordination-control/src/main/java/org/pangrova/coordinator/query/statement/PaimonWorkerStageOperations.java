package org.pangrova.coordinator.query.statement;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.PaimonStageExchange;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.PaimonStageMessages;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.CompactionStageReceipt;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;

/** Coordinator-only original-task lookup. The service transport supplies an independently authenticated Worker peer. */
@Internal
public final class PaimonWorkerStageOperations implements AutoCloseable {
    private static final long SESSION_METADATA_BUDGET = 16L * 1024 * 1024;
    private static final int MIN_SESSION_WEIGHT = 16 * 1024;

    private record Key(IssuedCompactionStages.Peer peer, CompactionStageLocator ref) {}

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
    private final IssuedCompactionStages issued;
    private final Function<SourceCatalogDeployment, PaimonCompactionAuthority.WorkerAccess> authorities;

    public PaimonWorkerStageOperations(CompactionWorkerTaskAuthority tasks,
            Function<SourceCatalogDeployment, PaimonCompactionAuthority.WorkerAccess> authorities) {
        this.issued = new IssuedCompactionStages(tasks);
        this.authorities = Objects.requireNonNull(authorities);
    }

    /** Run one bounded stage operation after resolving its original request and authenticated owner. */
    public CompactionStageFrames.Frame execute(IssuedCompactionStages.Peer authenticated,
            PaimonStageMessages.Call call) throws IOException {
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
            return CompactionStageFrames.encode(apply(opened.stage(), opened.work(), call),
                    CompactionStageFrames.MAX_REPLY_BYTES);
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
        var request = issued.reopen(authenticated, ref);
        var work = CompactionStageCodec.decodeTask(request);
        var catalog = work.catalog();
        var stage = authorities.apply(new SourceCatalogDeployment(catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), catalog.getCatalogRevision())).openIssuedStage(request);
        var source = PaimonStageExchange.Source.of(stage.recorded());
        var weight = Math.addExact(MIN_SESSION_WEIGHT, request.getSerializedSize()
                + CompactionStageFrames.encode(source, CompactionStageFrames.MAX_REPLY_BYTES).size());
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
                var page = CompactionStageFrames.read(data, PaimonStageExchange.Page.class);
                yield stage.originalMembers(page.start(), page.limit());
            }
            case MEMBER -> {
                var key = CompactionStageFrames.read(data, PaimonStageExchange.MemberKey.class);
                yield stage.originalMember(key.uri()).stream().toList();
            }
            case BEGIN -> {
                stage.beginStage();
                yield true;
            }
            case RESERVE -> {
                var slot = CompactionStageFrames.read(data, PaimonStageExchange.Reserve.class);
                yield stage.reserve(slot.plan(), slot.uri(), slot.bytes(), slot.sha256());
            }
            case RESERVE_MOW_INDEX -> {
                var slot = CompactionStageFrames.read(data, PaimonStageExchange.Reserve.class);
                yield stage.reserveMowIndex(slot.plan(), slot.uri(), slot.bytes(), slot.sha256());
            }
            case RESERVE_LOOKUP_OUTPUT -> {
                var output = CompactionStageFrames.read(data, PaimonStageExchange.LookupReserve.class);
                var group = PaimonLookupMorCompactionReference.fromOriginalGroup(work.attempt().group());
                if (group.filter(ref -> ref.ownsOutput(output.object().plan(), output.object().uri(), output.role()))
                        .isEmpty()) {
                    throw new IllegalArgumentException("LOOKUP output differs from its original typed group");
                }
                var object = output.object();
                yield stage.reserveLookupOutput(
                        object.plan(), object.uri(), object.bytes(), object.sha256(), output.role());
            }
            case START -> {
                stage.start(CompactionStageFrames.read(data, PaimonStagedObject.class));
                yield true;
            }
            case ACKNOWLEDGE -> {
                var mutation = CompactionStageFrames.read(data, PaimonStageExchange.Acknowledged.class);
                stage.acknowledge(mutation.slot(), mutation.revision());
                yield true;
            }
            case OBSERVED -> stage.observed(CompactionStageFrames.read(data, PaimonStagedObject.class));
            case CONFIRM -> {
                var mutation = CompactionStageFrames.read(data, PaimonStageExchange.Confirmed.class);
                yield stage.confirm(mutation.slot(), mutation.revision(), mutation.sha256());
            }
            case SEAL -> {
                var seal = CompactionStageFrames.read(data, PaimonStageExchange.Seal.class);
                stage.sealOutputs(CompactionStageCodec.decodeReceipt(work, CompactionStageReceipt.parseFrom(
                        seal.receipt())), seal.outputs());
                yield true;
            }
        };
    }
}
