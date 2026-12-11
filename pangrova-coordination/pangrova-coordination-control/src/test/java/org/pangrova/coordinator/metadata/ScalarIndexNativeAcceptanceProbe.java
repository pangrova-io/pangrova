package org.pangrova.coordinator.metadata;

import org.pangrova.filesystem.api.object.ObjectLocation;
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

/** Test-jar entry into the actual original Coordinator dispatcher; no alternate publication implementation. */
public final class ScalarIndexNativeAcceptanceProbe {
    private ScalarIndexNativeAcceptanceProbe() {}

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
