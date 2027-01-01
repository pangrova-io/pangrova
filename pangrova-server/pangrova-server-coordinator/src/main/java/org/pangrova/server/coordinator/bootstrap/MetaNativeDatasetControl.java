package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.NativeWritePreparation;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Meta-mode native control: schema/CDC observations use the authenticated Worker control
 * and the Meta event authority. Source publication and retained reads belong to the Meta
 * source owners (MetaPaimonInsert, MetaLanceInsert, MetaManagedInsert, MetaPlanningCatalog);
 * this boundary never fabricates a publication port when those owners are absent.
 */
final class MetaNativeDatasetControl implements NativeDatasetControlPlane, RealtimeCdcPublicationControl {
    private static final long REQUEST_TIMEOUT_MS = 60_000;

    private final CatalogDescriptor catalog;
    private final java.util.function.Supplier<WorkerNativeDatasetControl> ordinaryReader;
    private final WorkerNativeDatasetControl.Dependencies dependencies;
    private final NativeDatasetControlClient client;
    private final Optional<WorkerRealtimeEventPublisher> realtimeEvents;

    MetaNativeDatasetControl(CatalogDescriptor catalog, WorkerNativeDatasetControl.Dependencies dependencies,
            NativeDatasetControlClient client, Optional<WorkerRealtimeEventPublisher> realtimeEvents,
            java.util.function.Supplier<WorkerNativeDatasetControl> ordinaryReader) {
        this.ordinaryReader = Objects.requireNonNull(ordinaryReader);
        this.catalog = Objects.requireNonNull(catalog);
        this.dependencies = Objects.requireNonNull(dependencies);
        this.client = Objects.requireNonNull(client);
        this.realtimeEvents = Objects.requireNonNull(realtimeEvents);
    }

    private static Instant deadline() {
        return Instant.ofEpochMilli(Math.addExact(System.currentTimeMillis(), REQUEST_TIMEOUT_MS));
    }

    @Override
    public byte[] schemaFingerprint(ConnectorSession session, List<ConnectorTableMetadata.Column> columns) {
        return WorkerNativeDatasetControl.observeManagedSchema(catalog, session, columns,
                org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD,
                dependencies.workers().get(), client, deadline());
    }

    @Override
    public byte[] schemaFingerprint(ConnectorSession session, List<ConnectorTableMetadata.Column> columns,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile) {
        return WorkerNativeDatasetControl.observeManagedSchema(catalog, session, columns, profile,
                dependencies.workers().get(), client, deadline());
    }

    @Override
    public NativeDatasetInputSchema inputSchema(ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns) {
        return inputSchema(session, columns, org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD);
    }

    @Override
    public NativeDatasetInputSchema inputSchema(ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile) {
        return WorkerNativeDatasetControl.observeManagedInputSchema(catalog, session, columns, profile,
                dependencies.workers().get(), client, deadline());
    }

    @Override
    public NativeDatasetInputSchema managedBlobInputSchema(ConnectorSession session,
            List<ConnectorTableMetadata.Column> columns, List<String> declaredColumns) {
        if (declaredColumns == null || declaredColumns.isEmpty()) {
            throw new IllegalArgumentException("Managed Blob schema requires its declared column");
        }
        var names = List.copyOf(declaredColumns);
        var selected = java.util.Set.copyOf(names);
        if (names.size() != selected.size() || !columns.stream().map(ConnectorTableMetadata.Column::name)
                .filter(selected::contains).toList().equals(names)) {
            throw new IllegalArgumentException("Managed Blob fields must follow the exact declared schema order");
        }
        return WorkerNativeDatasetControl.observeManagedBlobSchema(catalog, session, columns, names,
                dependencies.workers().get(), client, deadline());
    }

    @Override
    public NativeDatasetScanPage scanOrdinaryPartitions(ConnectorSession session,
            org.pangrova.connector.api.metadata.SourceTableKey key,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot,
            OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget) {
        if (!"lance".equals(catalog.provider()) || session.getQueryAuthority().isEmpty()
                || !snapshot.deployment().equals(catalog.sourceDeclaration().deployment())) {
            throw new SecurityException("Missing query-bound ordinary Lance deployment");
        }
        budget.check(0);
        return ordinaryReader.get().scanOrdinaryPartitions(session, key, snapshot, afterPartitionId, pageSize, budget);
    }

    @Override
    public NativeDatasetScanPage scanPartitions(ConnectorSession session,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot,
            OptionalLong afterPartitionId, int pageSize, SplitPlanningBudget budget) {
        throw new UnsupportedOperationException(
                "Meta native partition scans are owned by the original Meta planning readers");
    }

    @Override
    public void cleanupSourceObjects(ConnectorSession session,
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation) {
        throw new UnsupportedOperationException(
                "Meta source cleanup is owned by the original Meta publication owner");
    }

    @Override
    public NativeWritePreparation prepareWrite(ConnectorSession session, ConnectorOutputTableHandle output,
            List<byte[]> fragments, DistributedWriteCommitContext context,
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation) {
        throw new UnsupportedOperationException(
                "Meta managed writes use the original Meta format publication owner");
    }

    @Override
    public boolean realtimeEventsQualified() {
        return WorkerNativeDatasetControl.metaRealtimeEventsQualified(catalog, realtimeEvents);
    }

    @Override
    public String observeRealtimeEventStore(ConnectorSession session,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted,
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt authorization) {
        return WorkerNativeDatasetControl.metaObserveRealtimeEventStore(catalog, session, accepted,
                authorization, realtimeEvents);
    }

    @Override
    public CommittedWrite publishRealtimeEvents(ConnectorSession session, RealtimeCdcEventAllocation allocation,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        return WorkerNativeDatasetControl.metaPublishRealtimeEvents(catalog, session, allocation, fragments,
                context, realtimeEvents);
    }
}
