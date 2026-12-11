package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ReadPlanningLimits;
import org.pangrova.protocol.v2.DataSplit;

import io.substrait.proto.Plan;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;

import java.net.URI;
import java.time.Instant;
import java.util.List;

/** Test-jar entry into the actual original Coordinator dispatcher; no alternate publication implementation. */
public final class ScalarIndexNativeAcceptanceProbe {
    private ScalarIndexNativeAcceptanceProbe() {}

    public record Selection(SourceSnapshot accepted, SnapshotPinOwner pin, int fieldId, long value, Plan query) {}

    /** Uses the real, private retained-query metadata planning path. */
    public static DataSplit select(CatalogDescriptor descriptor, ManagedSourceCatalog catalog,
            WorkerNativeDatasetControl.Dependencies dependencies, WorkerInfo target, ConnectorSession session,
            Selection selection, String secret) {
        var accepted = selection.accepted();
        var held = catalog.validateRetainedSnapshot(accepted.table().key(),
                SourceRetentionIdentity.from(accepted.reference()), selection.pin());
        try (var client = new NativeDatasetControlClient(secret)) {
            return new WorkerNativeDatasetControl(descriptor, dependencies, client, catalog)
                    .planPrivateScalarRead(session, accepted.table().key(), selection.pin(), held.reference(),
                            new WorkerNativeDatasetControl.ScalarReadPlan("lake.db.docs", selection.fieldId(),
                                    List.of("id"), selection.value(), selection.query(), ReadPlanningLimits.standard()),
                            target);
        }
    }

    /** The same durable original issuance and real provider/independent Worker are used end to end. */
    public static SourceSnapshot publish(LanceScalarIndexAuthority authority,
            LanceScalarIndexProposal proposal, CatalogExecutionBinding catalog, SecurityContext security,
            ExecutionOwnerIdentity owner, long deadline, Runnable requireCurrent,
            String secret, URI producerEndpoint, LanceScalarIndexEvidence.Worker producer,
            URI observerEndpoint, LanceScalarIndexEvidence.Worker observer, byte[] authorizationScope,
            ObjectStoreAccessor storage, ObjectLocation location, long observerReadBytes) throws Exception {
        var lease = new SourceMutationLease(owner, 1, deadline, requireCurrent);
        requireCurrent.run();
        var now = Instant.now();
        long timestamp = Math.addExact(Math.multiplyExact(now.getEpochSecond(), 1_000_000_000L), now.getNano());
        var request = LanceScalarIndexEvidence.request(proposal, catalog, security,
                ScalarIndexDispatcher.evidenceLease(lease), producer, timestamp);
        var issued = authority.issueIndex(request, producerEndpoint.toString(), authorizationScope);
        try (var client = new NativeDatasetControlClient(secret)) {
            return new ScalarIndexDispatcher(authority, client).complete(issued, storage, location, () -> lease,
                    selected -> {
                        if (!producer.equals(selected)) throw new IllegalStateException("Original Worker differs");
                        return new ScalarIndexDispatcher.Target(producerEndpoint, producer);
                    }, () -> new ScalarIndexDispatcher.Target(observerEndpoint, observer), observerReadBytes);
        }
    }
}
