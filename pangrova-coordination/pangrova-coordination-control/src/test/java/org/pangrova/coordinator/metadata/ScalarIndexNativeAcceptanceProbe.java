package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.coordinator.query.execution.dispatch.dag.ScalarReadPlannerAcceptanceProbe;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.v2.DataSplit;

import io.substrait.proto.Plan;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

/** Test-jar entry into the actual original Coordinator dispatcher; no alternate publication implementation. */
public final class ScalarIndexNativeAcceptanceProbe {
    private ScalarIndexNativeAcceptanceProbe() {}

    public record Selection(SourceSnapshot accepted, SnapshotPinOwner pin, int fieldId, long value, Plan query,
            NativeScalarIndexReadProfile profile) {}

    /** Uses the actual ordinary complete scan, then the same private DAG selection as a qualified root. */
    public static DataSplit select(CatalogDescriptor descriptor, ManagedSourceCatalog catalog,
            WorkerNativeDatasetControl.Dependencies dependencies, WorkerInfo target, QuerySession session,
            Selection selection, String secret) {
        var accepted = selection.accepted();
        var held = catalog.validateRetainedSnapshot(accepted.table().key(),
                SourceRetentionIdentity.from(accepted.reference()), selection.pin());
        try (var client = new NativeDatasetControlClient(secret)) {
            var control = new WorkerNativeDatasetControl(descriptor, dependencies, client, catalog);
            var connector = SessionContextConverter.toConnectorSession(session, "lake", "db");
            var page = control.scanPartitions(connector, held.reference(), OptionalLong.empty(), 256,
                    SplitPlanningBudget.standard());
            if (page.nextAfter().isPresent() || page.partitions().size() != page.totalPartitions()) {
                throw new IllegalStateException("Original scalar fixture requires the complete bounded scan");
            }
            var binding = CatalogExecutionBindingFactory.from(descriptor);
            var reference = SourceSnapshotCodec.encode(held.reference(), binding);
            var splits = page.partitions().stream().map(partition -> new QuerySplit(
                    DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                            "lance", "lake.db.docs", Long.toString(reference.getVersion()),
                            reference.getTableId() + ":" + reference.getVersion() + ":" + partition.id(),
                            reference.getDatasetUri(), 0, 0, Map.of(),
                            FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                                    .setScanPartition(ScanPartitionDetail.newBuilder().setPartitionId(partition.id())
                                            .setPhysicalRows(partition.physicalRows())
                                            .setManifestSha256(reference.getManifestSha256())
                                            .setPhysicalSchemaSha256(reference.getPhysicalSchemaSha256())
                                            .setAcceptedSnapshot(reference)).build()))
                            .toBuilder().setCatalog(binding).build(), List.of(reference.getDatasetUri()))).toList();
            return ScalarReadPlannerAcceptanceProbe.select(descriptor, control, target, session, held.reference(),
                    selection.pin(), selection.fieldId(), selection.query(), splits, selection.profile());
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
