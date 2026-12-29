package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.RealtimeEventSlotClient;
import org.pangrova.metastore.client.RealtimeEventSlotClient.Call;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.RealtimeEventAcknowledgement;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts.Fragment;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract.Issued;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.function.Supplier;

/** Worker custody uses the original sealed task. Only the owning Meta command can admit external I/O. */
final class MetaRealtimeEventStages implements RealtimeEventStageAuthority {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;
    private final Supplier<OptionalLong> maintenance;

    MetaRealtimeEventStages(CoordinatorMetaRuntime runtime, Supplier<OptionalLong> maintenance) {
        this.runtime = Objects.requireNonNull(runtime);
        this.maintenance = Objects.requireNonNull(maintenance);
    }

    @Override
    public Session open(Issued task) {
        var taskDeadline = Instant.ofEpochMilli(task.deadlineEpochMs());
        var limit = MetaCallDeadline.absoluteAfter(BUDGET);
        var deadline = taskDeadline.isBefore(limit) ? taskDeadline : limit;
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var term = maintenance.get().orElseThrow();
        if (term <= 0) throw new IllegalStateException("Missing original stream maintenance term");
        return new Active(task, term, deadline, workflow);
    }

    /** An ACK received after the issuing task exited records only that original provider version. */
    ExactObjectRevision retainAcknowledgement(RealtimeEventAcknowledgement acknowledgement) {
        var peer = acknowledgement.fragment().wire().getAttempt().getWorkerExecutionIdentity();
        if (!acknowledgement.worker().toProto().equals(peer)) {
            throw new SecurityException("Event acknowledgement belongs to another Worker");
        }
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var version = acknowledgement.revision();
        var target = new ExactObjectRevision.Target(version.provider(), version.scopeSha256(),
                version.objectKey(), version.sizeBytes());
        var slot = new Slot(acknowledgement.reservation(), acknowledgement.fragment(), target);
        var call = new Call(runtime.sourceActor(deadline), acknowledgement.fingerprint(), slot, deadline, workflow);
        runtime.streamDefinitions().eventSlots().acknowledge(call, version);
        return version;
    }

    private final class Active implements Session {
        private final Issued task;
        private final long term;
        private final Instant deadline;
        private final MetaCallDeadline workflow;
        private final RealtimeEventSlotClient client;
        private final org.pangrova.metastore.client.SourceCoordinatorActor actor;
        private boolean closed;

        private Active(Issued task, long term, Instant deadline, MetaCallDeadline workflow) {
            this.task = task;
            this.term = term;
            this.deadline = deadline;
            this.workflow = workflow;
            this.actor = runtime.sourceActor(deadline);
            this.client = runtime.streamDefinitions().eventSlots();
        }

        @Override
        public void requireCurrent() {
            workflow.requireLive();
            if (closed || maintenance.get().orElseThrow() != term) {
                throw new IllegalStateException("Original event task is no longer current");
            }
            runtime.requireLive();
        }

        private Call call(Slot slot) {
            requireCurrent();
            task.requireFragment(slot.original());
            var original = java.net.URI.create(task.scope().tableRoot() + "/" + slot.original().relativePath());
            if (!task.scope().namespaceId().equals(slot.target().scopeSha256()) || !slot.target().matchesUri(original)
                    || slot.target().sizeBytes() > task.inventory().realtimeEventExtent().maximumBytes()) {
                throw new SecurityException("Altered event slot target");
            }
            return new Call(actor, task.fingerprint(), slot, deadline, workflow);
        }

        private Call selected(Fragment fragment, ExactObjectRevision.Target target) {
            return call(new Slot(RealtimeEventSlotClient.id(task.fingerprint(), fragment), fragment, target));
        }

        @Override
        public Recorded reserve(Fragment fragment, ExactObjectRevision.Target target) {
            var original = selected(fragment, target);
            client.reserve(original, task, term);
            return client.retained(original);
        }

        @Override
        public Recorded retained(Fragment fragment, ExactObjectRevision.Target target) {
            return client.retained(selected(fragment, target));
        }

        @Override
        public void start(Slot slot) {
            client.start(call(slot));
        }

        @Override
        public void acknowledge(Slot slot, ExactObjectRevision revision) {
            client.acknowledge(call(slot), revision);
        }

        @Override
        public ExactObjectRevision acknowledged(Slot slot) {
            return client.retained(call(slot)).revision().orElseThrow();
        }

        @Override
        public CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision original, String digest) {
            client.verify(call(slot), original, digest);
            var result = new CatalogObjectMembership.ExactReceipt(
                    task.scope().tableRoot() + "/" + slot.original().relativePath(), original, digest);
            result.toMembershipReceipt(task.scope());
            return result;
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
