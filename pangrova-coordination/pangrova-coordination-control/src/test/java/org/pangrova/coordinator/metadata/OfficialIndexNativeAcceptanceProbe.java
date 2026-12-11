package org.pangrova.coordinator.metadata;

import io.substrait.proto.Plan;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.query.execution.dispatch.dag.OfficialReadPlannerAcceptanceProbe;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.LanceOfficialIndexAuthority;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.catalog.LanceOfficialIndexProposal;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.function.BiFunction;

/** Test-only entry into the actual independent official publication and retained read hosts. */
public final class OfficialIndexNativeAcceptanceProbe {
    private OfficialIndexNativeAcceptanceProbe() {}

    public record Selection(SourceSnapshot accepted, SnapshotPinOwner pin, Plan query) {}

    /** Uses the actual original connector's complete partitions and original retained metadata owner. */
    public static DataSplit select(CatalogDescriptor descriptor, ManagedSourceCatalog catalog,
            WorkerNativeDatasetControl.Dependencies dependencies, WorkerInfo target, QuerySession session,
            Selection selection, String secret,
            BiFunction<NativeDatasetControlPlane, ConnectorSession, List<DataSplit>> ordinarySplits) {
        var accepted = selection.accepted();
        try (var client = new NativeDatasetControlClient(secret)) {
            var control = new WorkerNativeDatasetControl(descriptor, dependencies, client, catalog);
            var connector = SessionContextConverter.toConnectorSession(session, "lake", "db");
            return OfficialReadPlannerAcceptanceProbe.select(descriptor, control, target, session,
                    accepted.reference(), selection.pin(), selection.query(), ordinarySplits.apply(control, connector));
        }
    }

    /** Original typed V327 issuance, real independent immutable output versions and the original CAS. */
    public static SourceSnapshot publish(LanceOfficialIndexAuthority authority,
            LanceOfficialIndexProposal proposal, CatalogExecutionBinding catalog, SecurityContext security,
            ExecutionOwnerIdentity owner, long deadline, Runnable requireCurrent,
            String secret, URI producerEndpoint, LanceOfficialIndexEvidence.Worker producer,
            URI observerEndpoint, LanceOfficialIndexEvidence.Worker observer, byte[] authorizationScope,
            ObjectStoreAccessor storage, ObjectLocation location, long observerReadBytes) throws Exception {
        var lease = new SourceMutationLease(owner, 1, deadline, requireCurrent);
        requireCurrent.run();
        var now = Instant.now();
        long timestamp = Math.addExact(Math.multiplyExact(now.getEpochSecond(), 1_000_000_000L), now.getNano());
        var request = LanceOfficialIndexEvidence.request(proposal, catalog, security,
                OfficialIndexDispatcher.evidenceLease(lease), producer, timestamp);
        var issued = authority.issueIndex(request, producerEndpoint.toString(), authorizationScope);
        try (var client = new NativeDatasetControlClient(secret)) {
            return new OfficialIndexDispatcher(authority, client).complete(issued, storage, location, () -> lease,
                    selected -> {
                        if (!producer.equals(selected)) throw new IllegalStateException("Original Worker differs");
                        return new OfficialIndexDispatcher.Target(producerEndpoint, producer);
                    }, () -> new OfficialIndexDispatcher.Target(observerEndpoint, observer), observerReadBytes);
        }
    }
}
