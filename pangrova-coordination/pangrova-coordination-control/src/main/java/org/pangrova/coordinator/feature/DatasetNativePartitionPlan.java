package org.pangrova.coordinator.feature;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.ai.control.feature.DatasetPhysicalLocator;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ReadPlanningLimits;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.DataSplit;

import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.function.Function;
import org.pangrova.protocol.source.enums.ExactSourceLocatorKind;
import org.pangrova.coordinator.feature.enums.RetainedDescriptorUse;

/** Private candidate for a retained Native manifest partition; does not admit a Worker or a public cursor. */
final class DatasetNativePartitionPlan {
    private DatasetNativePartitionPlan() {}

    static Stored prepare(TrainingDatasetStatementService.SnapshotRead read,
            CatalogRegistry registry, TrainingDatasetSourceRetention retention,
            TrainingDatasetLifecycleStore lifecycle, Clock clock, Optional<String> expectedPlanSha256) {
        var source = read.version().definition().source();
        var fence = read.session().snapshotReadFence().orElseThrow();
        if (ExactSourceReadContract.locatorKind(source.format())
                    != ExactSourceLocatorKind.MANIFEST_PARTITION
                || read.members().size() != 1) {
            throw new IllegalArgumentException("Native partition inventory requires one retained Lance source");
        }
        var handle = registry.getCatalog(TrainingDatasetSourceRetention.name(source).catalog());
        var descriptor = handle.getDescriptor();
        if (handle.getState() != CatalogState.ACTIVE
                || !Sha256Digests.matchesSha256(CatalogExecutionBindingFactory.from(descriptor).toByteArray(),
                        fence.catalogSha256())) {
            throw new IllegalStateException("Partition inventory requires its original catalog deployment");
        }
        var route = retainedSourceRoute(descriptor, source.location());
        var context = DatasetPhysicalSplitPlan.context(read.version(), fence, route, clock.instant());
        RetainedScanEvidence.requireComplete(fence, read.relation().sources());
        DatasetPhysicalSplitPlan.requireCompilation(context, read.relation());
        var verifier = new DatasetPhysicalManifest.MemberVerifier(read.version(), route.revisionScopeSha256());
        return owned(read, () -> {
            // This accepted metadata is independent of the descriptor enumeration. In particular
            // a genuine empty accepted manifest still has its original exact storage scope.
            var scan = read.relation().sources().get(0);
            var session = SessionContextConverter.toConnectorSession(
                    read.session(), scan.catalogName(), scan.schemaName());
            var accepted = retention.requirePartitionPublication(read.version(), read.members().get(0),
                    scan.readBinding().orElseThrow(), session);
            DatasetPhysicalLocator.requireAcceptedPublication(read.version(), route.revisionScopeSha256(),
                    SourceSnapshotCodec.publication(accepted));
            var publication = SourceSnapshotCodec.encode(accepted, CatalogExecutionBindingFactory.from(descriptor));
            var manifest = DatasetStoredManifest.open(context.manifestSha256(), context.storageScopeSha256(),
                    lifecycle.physicalManifests(), read.version().definition().key(), read.intent(), clock,
                    expectedPlanSha256, visitor ->
                            DatasetRetainedSourceAuthority.visitRetainedSplits(read.version(), read.members(),
                                    read.session(), read.relation(), registry, retention, read.validateOwner(),
                                    DatasetPhysicalSplitPlan.durableEnrollmentBudget(),
                                    RetainedDescriptorUse.PHYSICAL_LOCATOR,
                                    split -> {
                                        DatasetSelectedSourceEvidence.requirePartitionPublication(split, publication);
                                        visitor.accept(verifier.enroll(split));
                                    }),
                    member -> decode(verifier, member, publication));
            return new Stored(read, context, route, manifest, descriptor);
        });
    }

    /** Derive the original managed-source namespace independently of the serving split. */
    static ObjectLocation retainedSourceRoute(CatalogDescriptor descriptor, String location) {
        var properties = descriptor.properties();
        CatalogStorageRoutingContract.requireS3Routing(properties);
        return ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, location,
                properties.get("native.storage.s3.endpoint"), properties.get("native.storage.s3.region"),
                Map.of(), Map.of("path-style-access", properties.get("native.storage.s3.path-style-access")));
    }

    private record Partition(DatasetPhysicalLocator.ManifestPartition locator, DataSplit split) {}

    private static DatasetStoredManifest.Decoded<Partition> decode(DatasetPhysicalManifest.MemberVerifier verifier,
            DatasetPhysicalManifest.Member member, AcceptedSourceSnapshotRef publication) {
        var verified = verifier.verify(member);
        if (!(verified.locator() instanceof DatasetPhysicalLocator.ManifestPartition partition)) {
            throw new IllegalStateException("Stored member is not an accepted manifest partition");
        }
        var split = verified.descriptor();
        DatasetSelectedSourceEvidence.requirePartitionPublication(split, publication);
        return new DatasetStoredManifest.Decoded<>(new Partition(partition, split),
                partition.retainedBytes(member.split()));
    }

    private static void validateOwner(TrainingDatasetStatementService.SnapshotRead read) {
        if (read.session().queryAuthority().orElseThrow().isClosed()) {
            throw new IllegalStateException("Partition metadata query is closed");
        }
        read.members().forEach(member -> read.validateOwner().accept(member.hold()));
    }

    private static <T> T owned(TrainingDatasetStatementService.SnapshotRead read, Supplier<T> action) {
        try (var operation = read.session().queryAuthority().orElseThrow().enterOperation()) {
            validateOwner(read);
            T result = action.get();
            validateOwner(read);
            return result;
        }
    }

    /** Reopened metadata under the same current source owner. No persisted carrier subset is reused. */
    static final class Stored implements DatasetPhysicalManifestCursor {
        private final TrainingDatasetStatementService.SnapshotRead read;
        private final DatasetPhysicalSplitPlan.Context context;
        private final ObjectLocation route;
        private final DatasetStoredManifest<Partition> manifest;
        private final CatalogDescriptor catalog;

        private Stored(TrainingDatasetStatementService.SnapshotRead read, DatasetPhysicalSplitPlan.Context context,
                ObjectLocation route, DatasetStoredManifest<Partition> manifest, CatalogDescriptor catalog) {
            this.read = read;
            this.context = context;
            this.route = route;
            this.manifest = manifest;
            this.catalog = catalog;
        }

        @Override
        public String sha256() { return manifest.sha256(); }

        @Override
        public Optional<DatasetPhysicalSplitPlan.Checkpoint> begin() {
            return owned(read, manifest::begin);
        }

        @Override
        public Optional<DatasetPhysicalSplitPlan.Checkpoint> resume(DatasetPhysicalSplitPlan.Checkpoint checkpoint) {
            return owned(read, () -> manifest.resume(checkpoint));
        }

        @Override
        public DatasetPhysicalSplitPlan.MetadataPage metadataPage(
                Optional<DatasetPhysicalSplitPlan.MetadataCursor> after, int limit) {
            return owned(read, () -> manifest.metadataPage(after, limit));
        }

        PreparedPage preparePage(DatasetPhysicalSplitPlan.Checkpoint checkpoint, int maxRows,
                List<String> columns, Instant expiresAt,
                Function<CatalogDescriptor, Optional<NativeDatasetReadReceiptPort>> authorities) {
            return owned(read, () -> {
                var receipts = authorities.apply(catalog).orElseThrow(() ->
                        new IllegalStateException("Original Native partition receipt authority is unavailable"));
                var partition = manifest.requireCheckpoint(checkpoint).descriptor();
                DatasetPhysicalSplitPlan.requireCompilation(context, read.relation());
                if (checkpoint.exhausted() || checkpoint.confirmedPosition() >= partition.locator().physicalRows()) {
                    throw new IllegalArgumentException("Partition checkpoint is outside its recorded physical extent");
                }
                byte[] page = PhysicalLocatorPagePlan.forRelation(read.relation())
                        .page(checkpoint.confirmedPosition(), maxRows, columns);
                var source = read.relation().sources().get(0);
                var connectorSession = SessionContextConverter.toConnectorSession(
                        read.session(), source.catalogName(), source.schemaName());
                return hydrate(checkpoint, page, partition.split(), route, connectorSession, receipts, expiresAt);
            });
        }
    }

    /** Private page candidate; independently admitted execution, not a consumer checkpoint advancement. */
    record PreparedPage(DatasetPhysicalSplitPlan.Checkpoint from, byte[] planBytes, DataSplit split,
            long exactObjectBytes, int exactObjectCount) {
        PreparedPage { planBytes = planBytes.clone(); }
        @Override public byte[] planBytes() { return planBytes.clone(); }
    }

    static long selectedObjectBytes(NativeDatasetReadReceiptCodec.SelectedReadReceipts selection) {
        long bytes = selection.manifest().revision().sizeBytes();
        for (var receipt : selection.objects()) {
            bytes = Math.addExact(bytes, receipt.revision().sizeBytes());
        }
        return bytes;
    }

    /** Reuse the actual projection/receipt transport; count exactly the original selected objects. */
    static PreparedPage hydrate(DatasetPhysicalSplitPlan.Checkpoint checkpoint, byte[] page, DataSplit split,
            ObjectLocation route, org.pangrova.connector.api.session.ConnectorSession session,
            NativeDatasetReadReceiptPort receipts, Instant expiresAt) {
        // The original read owns the callback deadline throughout metadata hydration.
        // Keep the port's ordinary metadata and time ceiling when that read lives longer.
        var standard = ReadPlanningLimits.standard();
        var limits = new ReadPlanningLimits(Math.min(expiresAt.toEpochMilli(), standard.deadlineEpochMs()),
                standard.metadataBytes());
        try {
            var projection = NativeDatasetReadPlanCodec.physicalProjection(SubstraitPlanCodec.parse(page));
            var planned = receipts.planReadSplit(session, split, projection, limits);
            var partition = planned.getFileDetail().getScanPartition();
            var selection = NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition);
            route.requireRevisionPath(StorageType.S3, selection.manifest().revision());
            for (var receipt : selection.objects()) {
                route.requireRevisionPath(StorageType.S3, receipt.revision());
            }
            return new PreparedPage(checkpoint, page, planned, selectedObjectBytes(selection),
                    Math.addExact(1, selection.objects().size()));
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Invalid protected partition page plan", failure);
        }
    }
}
