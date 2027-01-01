package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.metastore.client.LanceOrdinarySlotClient;
import org.pangrova.metastore.client.LanceOrdinarySlotClient.Call;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCoordinatorActor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceOrdinaryAcknowledgement;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Original;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Output;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Recorded;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Session;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Slot;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** The original task and the deployed storage namespace identify one Lance file authority. */
final class MetaLanceOrdinarySlots {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;
    private final MetaCatalogDeploymentProjection catalogs;

    MetaLanceOrdinarySlots(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection catalogs) {
        this.runtime = Objects.requireNonNull(runtime);
        this.catalogs = Objects.requireNonNull(catalogs);
    }

    static String scope(MetaCatalogDeploymentProjection catalogs, Issued issued) {
        var catalog = catalogs.requireLancePublication(issued.deployment(), issued.source().key().tenant());
        return OrdinaryPublicationStorage.ordinaryScope(catalog, issued);
    }

    Session open(Original original) {
        var issued = Issued.require(original);
        var task = Instant.ofEpochMilli(issued.deadlineEpochMs());
        var limit = MetaCallDeadline.absoluteAfter(BUDGET);
        var deadline = task.isBefore(limit) ? task : limit;
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        return new Active(issued, scope(catalogs, issued), runtime.sourcePublicationAuthority().ordinarySlots(),
                runtime.sourceActor(deadline), deadline, workflow);
    }

    /** An ACK only closes the exact started target, even if the original task has expired. */
    ExactObjectRevision retain(LanceOrdinaryAcknowledgement original) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var revision = original.revision();
        var target = new ExactObjectRevision.Target(revision.provider(), revision.scopeSha256(),
                revision.objectKey(), revision.sizeBytes());
        var slot = LanceOrdinarySlotClient.slot(original.fingerprint(), original.taskId(),
                original.workerDomain(), original.workerIncarnation(), original.output(), target);
        var call = new Call(runtime.sourceActor(deadline), original.taskId(), original.workerDomain(),
                original.workerIncarnation(), slot, deadline, workflow);
        runtime.sourcePublicationAuthority().ordinarySlots().acknowledge(call, revision);
        return revision;
    }

    private record Active(Issued issued, String scope, LanceOrdinarySlotClient client,
                          SourceCoordinatorActor actor, Instant deadline, MetaCallDeadline workflow)
            implements Session {
        private Slot slot(Output output) {
            if (output.bytes() > issued.maximumBytes(output.role())) {
                throw new IllegalArgumentException("Ordinary file exceeds its original allocation");
            }
            var uri = issued.objectUri(output);
            var target = new ExactObjectRevision.Target(StorageObjectScope.requireRemoteProvider(uri),
                    scope, URI.create(uri).getRawPath().substring(1), output.bytes());
            return LanceOrdinarySlotClient.slot(issued.fingerprint(), issued.taskId(), issued.workerDomain(),
                    issued.workerIncarnation(), output, target);
        }

        private Call call(Slot slot) {
            workflow.requireLive();
            if (!slot.equals(slot(slot.output()))) throw new SecurityException("Foreign ordinary file slot");
            return new Call(actor, issued.taskId(), issued.workerDomain(), issued.workerIncarnation(),
                    slot, deadline, workflow);
        }

        @Override
        public Recorded reserve(Output actual) {
            var call = call(slot(actual));
            client.reserve(call, issued);
            return client.retained(call);
        }

        @Override
        public Recorded retained(Output actual) {
            return client.retained(call(slot(actual)));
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
            return new CatalogObjectMembership.ExactReceipt(issued.objectUri(slot.output()), original, digest);
        }
    }
}
