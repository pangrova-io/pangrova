package org.pangrova.worker.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.rest.task.RealtimeEventCustodyWire;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts.Fragment;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;

import java.util.Optional;

/** One Worker-local borrowed slot observation; the existing Coordinator ledger owns all durable transitions. */
final class WorkerRealtimeEventSession implements RealtimeEventStageAuthority.Session {
    private final RemoteTaskStatusReporter reporter;
    private final TaskRequest request;
    private final String root;
    private RealtimeEventStageAuthority.Recorded active;
    private boolean closed;

    WorkerRealtimeEventSession(TaskRequest request, String root, RemoteTaskStatusReporter reporter) {
        this.reporter = reporter;
        this.request = request;
        this.root = root;
    }

    @Override public void requireCurrent() {
        if (closed || Thread.currentThread().isInterrupted()
                || System.currentTimeMillis() >= request.getDeadlineEpochMs()) {
            throw new IllegalStateException("Original event task no longer owns its staging scope");
        }
    }

    @Override public RealtimeEventStageAuthority.Recorded reserve(Fragment original,
            ExactObjectRevision.Target target) {
        requireCurrent();
        var wire = new RealtimeEventCustodyWire(request, original, target);
        active = wire.recorded(reporter.exchangeEvent(wire, wire.reserve(), request.getDeadlineEpochMs()));
        return active;
    }

    @Override public RealtimeEventStageAuthority.Recorded retained(Fragment original,
            ExactObjectRevision.Target target) {
        if (active == null || !active.slot().original().equals(original) || !active.slot().target().equals(target)) {
            throw new IllegalStateException("Original event slot has no actual correlated custody reply");
        }
        return active;
    }

    private RealtimeEventCustodyWire wire(RealtimeEventStageAuthority.Slot slot) {
        if (!retained(slot.original(), slot.target()).slot().equals(slot)) {
            throw new IllegalArgumentException("Event slot differs from the original custody reply");
        }
        return new RealtimeEventCustodyWire(request, slot.original(), slot.target());
    }

    @Override public void start(RealtimeEventStageAuthority.Slot slot) {
        requireCurrent();
        var wire = wire(slot);
        reporter.exchangeEvent(wire, wire.start(slot), request.getDeadlineEpochMs());
        active = new RealtimeEventStageAuthority.Recorded(slot, CatalogWriteObjectState.STARTED, Optional.empty());
    }

    @Override public void acknowledge(RealtimeEventStageAuthority.Slot slot, ExactObjectRevision original) {
        // Even if the deadline expired while the provider call joined, preserve that exact ACK.
        var wire = wire(slot);
        boolean interrupted = Thread.interrupted();
        try {
            var result = reporter.exchangeEvent(wire, wire.acknowledge(slot, original), request.getDeadlineEpochMs());
            active = new RealtimeEventStageAuthority.Recorded(slot, CatalogWriteObjectState.ACKNOWLEDGED,
                    Optional.of(ObjectRevisionCodec.decode(result.getAcknowledged())));
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    @Override public ExactObjectRevision acknowledged(RealtimeEventStageAuthority.Slot slot) {
        wire(slot);
        return active.revision().orElseThrow();
    }

    @Override public CatalogObjectMembership.ExactReceipt confirm(RealtimeEventStageAuthority.Slot slot,
            ExactObjectRevision original, String observedSha256) {
        requireCurrent();
        var wire = wire(slot);
        var result = reporter.exchangeEvent(wire, wire.confirm(slot, original, observedSha256),
                request.getDeadlineEpochMs());
        var revision = ObjectRevisionCodec.decode(result.getVerified());
        active = new RealtimeEventStageAuthority.Recorded(slot, CatalogWriteObjectState.VERIFIED,
                Optional.of(revision));
        return new CatalogObjectMembership.ExactReceipt(root + "/" + slot.original().relativePath(),
                revision, observedSha256);
    }

    @Override public void close() {
        closed = true;
        active = null;
    }
}
