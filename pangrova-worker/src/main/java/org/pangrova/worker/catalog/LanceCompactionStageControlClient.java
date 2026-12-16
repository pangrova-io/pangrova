package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceCompactionStageExchange;
import org.pangrova.protocol.catalog.enums.LanceCompactionStageOperation;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** Uses the existing isolated stage channel; the Worker receives no mutable catalog or publication authority. */
@Internal
public final class LanceCompactionStageControlClient {
    private final CompactionStageChannel channel;

    public LanceCompactionStageControlClient(CompactionStageChannel channel) {
        this.channel = Objects.requireNonNull(channel);
    }

    /** Opens only the original issued task under the connector lease and its existing host context. */
    public LanceCompactionCatalogFormat.WorkerAccess access(SourceCatalogDeclaration declaration) {
        var host = ConnectorServiceLease.captureHostContext();
        return issued -> host.call(() -> {
            issued.requireDeployment(declaration);
            var objects = new RemoteObjects(issued.locator(), host);
            var source = objects.call(LanceCompactionStageOperation.OPEN, null,
                    LanceCompactionStageExchange.Source.class);
            return new LanceCompactionAuthority.Stage(source.open(issued), objects);
        });
    }

    private final class RemoteObjects implements MaintenanceStageObjectAuthority.Session {
        private final CompactionStageLocator original;
        private final ConnectorServiceLease.HostContext host;

        private RemoteObjects(CompactionStageLocator original, ConnectorServiceLease.HostContext host) {
            this.original = original;
            this.host = host;
        }

        @Override public void requireActive() { action(LanceCompactionStageOperation.ACTIVE, null); }

        @Override public List<Recorded> reserveAll(List<Output> outputs) {
            return Arrays.stream(call(LanceCompactionStageOperation.RESERVE, outputs,
                            LanceCompactionStageExchange.SlotState[].class))
                    .map(LanceCompactionStageExchange.SlotState::recorded).toList();
        }

        @Override public void start(Slot slot) { action(LanceCompactionStageOperation.START, slot); }

        @Override public void acknowledge(Slot slot, ExactObjectRevision revision) {
            action(LanceCompactionStageOperation.ACKNOWLEDGE,
                    new LanceCompactionStageExchange.Acknowledged(slot, revision));
        }

        @Override public ExactObjectRevision acknowledged(Slot slot) {
            return call(LanceCompactionStageOperation.OBSERVED, slot, ExactObjectRevision.class);
        }

        @Override public CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision revision,
                String sha256) {
            return call(LanceCompactionStageOperation.CONFIRM,
                    new LanceCompactionStageExchange.Confirmed(slot, revision, sha256),
                    CatalogObjectMembership.ExactReceipt.class);
        }

        @Override public List<CatalogObjectMembership.ExactReceipt> verifiedOutputs() {
            return List.of(call(LanceCompactionStageOperation.VERIFIED, null,
                    CatalogObjectMembership.ExactReceipt[].class));
        }

        private void action(LanceCompactionStageOperation operation, Object data) {
            if (!call(operation, data, Boolean.class)) throw new IllegalStateException("Original Lance stage rejected");
        }

        private <T> T call(LanceCompactionStageOperation operation, Object data, Class<T> type) {
            return host.call(() -> channel.exchange(LanceCompactionStageExchange.PATH,
                    new LanceCompactionStageExchange.Call(original, operation, CompactionStageFrames.value(data)),
                    type));
        }
    }
}
