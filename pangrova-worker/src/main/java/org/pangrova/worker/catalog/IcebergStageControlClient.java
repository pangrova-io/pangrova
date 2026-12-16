package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.enums.IcebergStageOperation;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergStageExchange;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/** Iceberg format operations on the existing deployment-owned channel, without a JDBC or publication owner. */
@Internal
public final class IcebergStageControlClient {
    private final CompactionStageChannel channel;

    public IcebergStageControlClient(CompactionStageChannel channel) {
        this.channel = Objects.requireNonNull(channel);
    }

    /** Opens only the already qualified original catalog, never inferring storage grants from the reply. */
    public IcebergCompactionAdmission.WorkerAccess access(SourceCatalogDeclaration declaration) {
        Objects.requireNonNull(declaration);
        var host = ConnectorServiceLease.captureHostContext();
        return original -> host.call(() -> {
            original.requireDeployment(declaration);
            var session = new RemoteObjects(original.locator(), host);
            var source = session.call(IcebergStageOperation.OPEN, null, IcebergStageExchange.Source.class);
            return new IcebergCompactionAdmission.StageSource(source.original(), declaration, original,
                    source.metadata(), session::requireActive,
                    group -> host.call(() -> session.open(source.metadata(), group)));
        });
    }

    private final class RemoteObjects implements MaintenanceStageObjectAuthority.Session {
        private final CompactionStageLocator original;
        private final ConnectorServiceLease.HostContext host;

        private RemoteObjects(CompactionStageLocator original, ConnectorServiceLease.HostContext host) {
            this.original = original;
            this.host = host;
        }

        private IcebergCompactionAdmission.StageObjects open(CatalogObjectMembership.Receipt metadata,
                List<CatalogObjectMembership.Required> expected) {
            // No paths are submitted: the host projects the original group using its own qualified official SDK.
            var receipts = call(IcebergStageOperation.GROUP, null, CatalogObjectMembership.Receipt[].class);
            if (receipts.length != expected.size() + 1) {
                throw new IllegalStateException("Iceberg original group receipt count differs");
            }
            var members = new HashMap<String, CatalogObjectMembership.Receipt>();
            for (var receipt : receipts) {
                if (!metadata.namespaceId().equals(receipt.namespaceId())
                        || members.putIfAbsent(receipt.uri(), receipt) != null) {
                    throw new IllegalStateException("Iceberg original group has a different namespace or member");
                }
            }
            if (!metadata.equals(members.get(metadata.uri()))) {
                throw new IllegalStateException("Iceberg original parent metadata differs");
            }
            var seen = new HashSet<String>();
            seen.add(metadata.uri());
            for (var member : expected) {
                var receipt = members.get(member.uri());
                if (receipt == null || member.expectedBytes() != receipt.bytes() || !seen.add(member.uri())) {
                    throw new IllegalStateException("Iceberg original SDK group selection differs");
                }
            }
            return new IcebergCompactionAdmission.StageObjects(members, this);
        }

        @Override public void requireActive() { action(IcebergStageOperation.ACTIVE, null); }

        @Override public List<Recorded> reserveAll(List<Output> outputs) {
            var states = call(IcebergStageOperation.RESERVE, outputs, IcebergStageExchange.SlotState[].class);
            return java.util.Arrays.stream(states).map(IcebergStageExchange.SlotState::recorded).toList();
        }

        @Override public void start(Slot slot) { action(IcebergStageOperation.START, slot); }

        @Override public void acknowledge(Slot slot, ExactObjectRevision revision) {
            action(IcebergStageOperation.ACKNOWLEDGE, new IcebergStageExchange.Acknowledged(slot, revision));
        }

        @Override public ExactObjectRevision acknowledged(Slot slot) {
            return call(IcebergStageOperation.OBSERVED, slot, ExactObjectRevision.class);
        }

        @Override public CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision revision,
                String sha256) {
            return call(IcebergStageOperation.CONFIRM, new IcebergStageExchange.Confirmed(slot, revision, sha256),
                    CatalogObjectMembership.ExactReceipt.class);
        }

        @Override public List<CatalogObjectMembership.ExactReceipt> verifiedOutputs() {
            return List.of(call(IcebergStageOperation.VERIFIED, null, CatalogObjectMembership.ExactReceipt[].class));
        }

        private void action(IcebergStageOperation op, Object value) {
            if (!call(op, value, Boolean.class)) throw new IllegalStateException("Stage operation rejected");
        }

        private <T> T call(IcebergStageOperation op, Object value, Class<T> type) {
            return host.call(() -> channel.exchange(IcebergStageExchange.PATH,
                    new IcebergStageExchange.Call(original, op, CompactionStageFrames.value(value)), type));
        }
    }
}
