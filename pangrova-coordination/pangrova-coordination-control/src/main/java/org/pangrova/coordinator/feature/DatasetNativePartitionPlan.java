package org.pangrova.coordinator.feature;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.ai.control.feature.DatasetPhysicalLocator;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker;
import org.pangrova.connector.api.metadata.SourceTableKey;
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
import java.util.OptionalLong;
import java.util.function.Supplier;
import java.util.function.Consumer;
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
        boolean oss = source.location().startsWith("oss://");
        var route = oss ? retainedOssSourceRoute(descriptor, source.location())
                : retainedSourceRoute(descriptor, source.location());
        var context = DatasetPhysicalSplitPlan.context(read.version(), fence, route, clock.instant());
        RetainedScanEvidence.requireComplete(fence, read.relation().sources());
        DatasetPhysicalSplitPlan.requireCompilation(context, read.relation());
        var verifier = new DatasetPhysicalManifest.MemberVerifier(read.version(), route.revisionScopeSha256());
        return owned(read, () -> {
            var store = lifecycle.physicalManifests();
            var key = read.version().definition().key();
            var reopened = expectedPlanSha256.map(expected -> DatasetStoredManifest.requireReopenHeader(
                    context.manifestSha256(), context.storageScopeSha256(), store, key,
                    read.intent(), clock, expected));
            // This accepted metadata is independent of the descriptor enumeration. In particular
            // a genuine empty accepted manifest still has its original exact storage scope.
            var scan = read.relation().sources().get(0);
            var session = SessionContextConverter.toConnectorSession(
                    read.session(), scan.catalogName(), scan.schemaName());
            var binding = scan.readBinding().orElseThrow();
            var budget = DatasetPhysicalSplitPlan.durableEnrollmentBudget();
            var originalMember = read.members().get(0);
            try (var held = oss ? retention.openHeldPartitions(
                    read.version(), originalMember, binding, session, budget) : null) {
                var accepted = held == null
                        ? retention.requirePartitionPublication(read.version(), originalMember, binding, session)
                        : held.source().publication();
                DatasetPhysicalLocator.requireAcceptedPublication(read.version(), route.revisionScopeSha256(),
                        SourceSnapshotCodec.publication(accepted));
                var publication = SourceSnapshotCodec.encode(accepted, CatalogExecutionBindingFactory.from(descriptor));
                DatasetStoredManifest.Decoder<DataSplit> decoder = member -> decode(verifier, member, publication);
                var manifest = reopened.map(header -> DatasetStoredManifest.openValidated(
                        header, store, key, read.intent(), clock, decoder)).orElseGet(() ->
                        DatasetStoredManifest.openOrSeal(context, store, key, read.intent(), clock, visitor -> {
                            Consumer<DataSplit> enroll = split -> {
                                DatasetSelectedSourceEvidence.requirePartitionPublication(split, publication);
                                visitor.accept(verifier.enroll(split));
                            };
                            if (held == null) {
                                DatasetRetainedSourceAuthority.visitRetainedSplits(read.version(), read.members(),
                                        read.session(), read.relation(), registry, retention, read.validateOwner(),
                                        budget, RetainedDescriptorUse.PHYSICAL_LOCATOR, enroll);
                            } else {
                                visitHeldPartitions(read, held, budget, enroll);
                            }
                        }, decoder));
                return new Stored(read, context, route, manifest, descriptor,
                        Optional.ofNullable(held).map(value -> value.source().worker()), publication);
            }
        });
    }

    private static void visitHeldPartitions(TrainingDatasetStatementService.SnapshotRead read,
            TrainingDatasetSourceRetention.HeldPartitions held,
            org.pangrova.connector.api.metadata.SplitPlanningBudget budget, Consumer<DataSplit> visitor) {
        var hold = read.members().get(0).hold();
        var splits = held.source().splits();
        long seen = 0;
        while (!splits.isFinished()) {
            budget.check(seen);
            validateOwner(read);
            var page = splits.getNextBatch(256);
            held.verifyDeployment().run();
            validateOwner(read);
            if (page.isEmpty() && !splits.isFinished()) {
                throw new IllegalStateException("Retained partition cursor did not advance");
            }
            for (var descriptor : page) {
                seen = Math.addExact(seen, 1);
                budget.check(seen);
                var split = org.pangrova.protocol.source.CanonicalConnectorSplit.from(descriptor);
                DatasetSelectedSourceEvidence.requireSplit(hold, split);
                visitor.accept(split);
            }
        }
    }

    private static ObjectLocation retainedOssSourceRoute(CatalogDescriptor descriptor, String location) {
        var properties = descriptor.properties();
        org.pangrova.common.file.StorageObjectScope.object("oss", properties.get("warehouse"), location);
        return ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS, location,
                properties.get("native.storage.oss.endpoint"), properties.get("native.storage.oss.region"),
                Map.of(), CatalogStorageRoutingContract.originalOssEncryptionOptions(properties));
    }

    /** Derive the original managed-source namespace independently of the serving split. */
    static ObjectLocation retainedSourceRoute(CatalogDescriptor descriptor, String location) {
        var properties = descriptor.properties();
        CatalogStorageRoutingContract.requireS3Routing(properties);
        return ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, location,
                properties.get("native.storage.s3.endpoint"), properties.get("native.storage.s3.region"),
                Map.of(), Map.of("path-style-access", properties.get("native.storage.s3.path-style-access")));
    }

    private static DatasetStoredManifest.Decoded<DataSplit> decode(DatasetPhysicalManifest.MemberVerifier verifier,
            DatasetPhysicalManifest.Member member, AcceptedSourceSnapshotRef publication) {
        var verified = verifier.verify(member);
        if (!(verified.locator() instanceof DatasetPhysicalLocator.ManifestPartition partition)) {
            throw new IllegalStateException("Stored member is not an accepted manifest partition");
        }
        var split = verified.descriptor();
        DatasetSelectedSourceEvidence.requirePartitionPublication(split, publication);
        return new DatasetStoredManifest.Decoded<>(split,
                partition.retainedBytes(member.split()), OptionalLong.of(partition.physicalRows()));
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
        private final DatasetStoredManifest<DataSplit> manifest;
        private final CatalogDescriptor catalog;
        private final Optional<RetainedReadWorker> worker;
        private final AcceptedSourceSnapshotRef publication;

        private Stored(TrainingDatasetStatementService.SnapshotRead read, DatasetPhysicalSplitPlan.Context context,
                ObjectLocation route, DatasetStoredManifest<DataSplit> manifest, CatalogDescriptor catalog,
                Optional<RetainedReadWorker> worker, AcceptedSourceSnapshotRef publication) {
            this.publication = publication;
            this.worker = worker;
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

        Optional<RetainedReadWorker> worker() { return worker; }

        boolean empty() { return owned(read, () -> manifest.count() == 0); }

        /** Complete bounded snapshot, not a physical locator range or partial result. */
        PreparedTensor prepareTensor(Instant expiresAt, long readBudget,
                org.pangrova.protocol.catalog.LanceOssTensorReadQualification role,
                Function<CatalogDescriptor, Optional<NativeDatasetReadReceiptPort>> authorities) {
            return owned(read, () -> {
                int count = manifest.count();
                if (count < 0 || count > 128 || readBudget < 0 || (count > 0 && readBudget == 0)) {
                    throw new IllegalArgumentException(
                            "OSS tensor snapshot exceeds its 128 original-partition read bound");
                }
                var target = worker.orElseThrow();
                var hold = read.members().get(0).hold();
                var source = read.relation().sources().get(0);
                var connectorSession = SessionContextConverter.toConnectorSession(
                        read.session(), source.catalogName(), source.schemaName());
                var key = new SourceTableKey(read.session().tenantId(),
                        new org.pangrova.connector.api.metadata.table.SchemaTableName(
                                source.schemaName(), source.tableName()));
                var owner = SnapshotPinOwner.fromId(hold.owner()).requireTrainingDataset();
                var plan = read.relation().planBytes();
                var binding = CatalogExecutionBindingFactory.from(catalog);
                var acceptedSource = SourceSnapshotCodec.decode(publication, binding);
                role.requireDeclaredWorker(acceptedSource, binding, target);
                var sourceId = source.catalogName() + "." + source.schemaName() + "." + source.tableName();
                var standard = ReadPlanningLimits.standard();
                var limits = new ReadPlanningLimits(Math.min(expiresAt.toEpochMilli(), standard.deadlineEpochMs()),
                        standard.metadataBytes());
                if (plan.length > limits.metadataBytes()) {
                    throw new IllegalArgumentException("OSS tensor plan exceeds its metadata grant");
                }
                limits.requireCurrent();
                // The sealed manifest header is the original accepted empty roster, not an
                // inference from a missing split response. Never reopen a planner for this result.
                if (count == 0) {
                    if (manifest.begin().isPresent() || !manifest.metadataPage(Optional.empty(), 1)
                            .memberIds().isEmpty()) {
                        throw new IllegalStateException("Empty original partition roster is inconsistent");
                    }
                    return new PreparedTensor(plan, List.of(), 0, target, hold.owner(), publication, sourceId);
                }
                var receipts = authorities.apply(catalog).orElseThrow();
                var splits = new java.util.ArrayList<DataSplit>(count);
                Optional<DatasetPhysicalSplitPlan.MetadataCursor> after = Optional.empty();
                long bytes = 0;
                long encodedBytes = plan.length;
                do {
                    var page = manifest.metadataPage(after, count);
                    for (var memberId : page.memberIds()) {
                        var cursor = new DatasetPhysicalSplitPlan.Checkpoint(manifest.sha256(), memberId, -1);
                        if (splits.size() >= count) {
                            throw new IllegalStateException("Original partition roster overflow");
                        }
                        var split = manifest.requireCheckpoint(cursor).descriptor();
                        var accepted = SourceSnapshotCodec.decode(
                                split.getFileDetail().getScanPartition().getAcceptedSnapshot(), split.getCatalog());
                        role.requireDeclaredWorker(accepted, split.getCatalog(), target);
                        validateOwner(read);
                        long remainingMetadata = Math.subtractExact(limits.metadataBytes(), encodedBytes);
                        if (remainingMetadata <= 0) {
                            throw new IllegalArgumentException("Complete OSS tensor exceeds its metadata grant");
                        }
                        var planned = hydrate(cursor, plan, split, route, connectorSession,
                                (session, original, projection, budget) -> {
                                    limits.requireCurrent();
                                    return receipts.planHeldOssReadSplit(session, key, owner, original, projection,
                                            new ReadPlanningLimits(limits.deadlineEpochMs(),
                                                    Math.min(remainingMetadata, budget.metadataBytes())), target);
                                }, expiresAt);
                        bytes = Math.addExact(bytes, planned.exactObjectBytes());
                        encodedBytes = Math.addExact(encodedBytes, planned.split().getSerializedSize());
                        if (bytes > readBudget || encodedBytes > limits.metadataBytes()) {
                            throw new IllegalArgumentException("Complete OSS tensor exceeds its original read grant");
                        }
                        splits.add(planned.split());
                    }
                    after = page.next();
                } while (after.isPresent());
                if (splits.size() != count) throw new IllegalStateException("Original partition roster incomplete");
                return new PreparedTensor(
                        plan, List.copyOf(splits), bytes, target, hold.owner(), publication, sourceId);
            });
        }

        PreparedPage preparePage(DatasetPhysicalSplitPlan.Checkpoint checkpoint, int maxRows,
                List<String> columns, Instant expiresAt,
                Function<CatalogDescriptor, Optional<NativeDatasetReadReceiptPort>> authorities) {
            return owned(read, () -> {
                var receipts = authorities.apply(catalog).orElseThrow(() ->
                        new IllegalStateException("Original Native partition receipt authority is unavailable"));
                if (checkpoint.exhausted()) {
                    throw new IllegalArgumentException("Physical Dataset checkpoint member is exhausted");
                }
                var partition = manifest.requireCheckpoint(checkpoint).descriptor();
                DatasetPhysicalSplitPlan.requireCompilation(context, read.relation());
                byte[] page = PhysicalLocatorPagePlan.forRelation(read.relation())
                        .page(checkpoint.confirmedPosition(), maxRows, columns);
                var source = read.relation().sources().get(0);
                var connectorSession = SessionContextConverter.toConnectorSession(
                        read.session(), source.catalogName(), source.schemaName());
                if (worker.isEmpty()) {
                    return hydrate(checkpoint, page, partition, route, connectorSession, receipts, expiresAt);
                }
                var hold = read.members().get(0).hold();
                var key = new SourceTableKey(read.session().tenantId(),
                        new org.pangrova.connector.api.metadata.table.SchemaTableName(
                                source.schemaName(), source.tableName()));
                var owner = SnapshotPinOwner.fromId(hold.owner()).requireTrainingDataset();
                return hydrate(checkpoint, page, partition, route, connectorSession,
                        (session, split, physicalProjection, limits) -> receipts.planHeldOssReadSplit(
                                session, key, owner, split, physicalProjection, limits, worker.orElseThrow()),
                        expiresAt);
            });
        }
    }

    /** Private page candidate; independently admitted execution, not a consumer checkpoint advancement. */
    record PreparedTensor(byte[] planBytes, List<DataSplit> splits, long objectBytes,
            RetainedReadWorker worker, String pinOwner, AcceptedSourceSnapshotRef publication, String sourceId) {
        PreparedTensor {
            planBytes = planBytes.clone();
            splits = List.copyOf(splits);
            if (splits.isEmpty() != (objectBytes == 0) || !publication.hasCatalog()
                    || sourceId.isBlank()) {
                throw new IllegalArgumentException("Invalid exact OSS tensor result roster");
            }
        }
        @Override public byte[] planBytes() { return planBytes.clone(); }
    }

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
        return hydrate(checkpoint, page, split, route, session, receipts::planReadSplit, expiresAt);
    }

    @FunctionalInterface
    private interface ReceiptPlanner {
        DataSplit plan(org.pangrova.connector.api.session.ConnectorSession session, DataSplit split,
                NativeDatasetReadPlanCodec.PhysicalProjection projection, ReadPlanningLimits limits);
    }

    private static PreparedPage hydrate(DatasetPhysicalSplitPlan.Checkpoint checkpoint, byte[] page, DataSplit split,
            ObjectLocation route, org.pangrova.connector.api.session.ConnectorSession session,
            ReceiptPlanner receipts, Instant expiresAt) {
        // The original read owns the callback deadline throughout metadata hydration.
        // Keep the port's ordinary metadata and time ceiling when that read lives longer.
        var standard = ReadPlanningLimits.standard();
        var limits = new ReadPlanningLimits(Math.min(expiresAt.toEpochMilli(), standard.deadlineEpochMs()),
                standard.metadataBytes());
        try {
            DatasetSelectedSourceEvidence.requirePartitionRoute(split, route);
            var projection = NativeDatasetReadPlanCodec.physicalProjection(SubstraitPlanCodec.parse(page));
            var planned = receipts.plan(session, split, projection, limits);
            var selection = DatasetSelectedSourceEvidence.requirePartitionReceipts(planned, route);
            return new PreparedPage(checkpoint, page, planned, selectedObjectBytes(selection),
                    Math.addExact(1, selection.objects().size()));
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Invalid protected partition page plan", failure);
        }
    }
}
