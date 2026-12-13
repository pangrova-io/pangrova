package org.pangrova.coordinator.feature;

import org.pangrova.common.client.dataset.DatasetPhysicalRead;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.ai.control.feature.DatasetPhysicalLocator;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetPhysicalSourceVector;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.source.enums.ExactSourceLocatorKind;
import org.pangrova.protocol.substrait.IndependentUnionInputs;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.coordinator.feature.enums.RetainedDescriptorUse;

import java.time.Clock;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.function.Supplier;

/** Private durable physical qualification over distinct independently readable retained sources. */
final class DatasetVectorPhysicalManifest {
    private DatasetVectorPhysicalManifest() {}

    private record WholeObjectRoute(DatasetPhysicalSplitPlan.Context context,
            ExactSourceReadContract.PhysicalLocatorPublication publication) {}

    private record Route(CatalogDescriptor catalog, ObjectLocation location, Optional<WholeObjectRoute> wholeObject,
            Optional<AcceptedSourceSnapshotRef> partitionPublication) {}

    static Stored prepare(TrainingDatasetStatementService.SnapshotRead read, CatalogRegistry catalogs,
            TrainingDatasetSourceRetention retention, TrainingDatasetLifecycleStore lifecycle, Clock clock,
            Optional<String> expectedPlanSha256) {
        return owned(read, () -> {
            var version = read.version();
            var relation = read.relation();
            var logical = java.util.Objects.requireNonNull(read.logical(), "Original Dataset publication");
            var fence = read.session().snapshotReadFence().orElseThrow();
            if (relation.stageGraph().stages().size() != 1 || !relation.stageGraph().transfers().isEmpty()
                    || !Sha256Digests.matchesSha256(relation.planBytes(), logical.normalizedPlanSha256())
                    || !fence.planSha256().equals(logical.normalizedPlanSha256())) {
                throw new IllegalStateException("Independent physical union requires its original single-stage plan");
            }
            RetainedScanEvidence.requireComplete(fence, relation.sources());
            var routes = new HashMap<String, Route>();
            var scopes = new HashMap<String, String>();
            for (var member : read.members()) {
                var hold = member.hold();
                var source = hold.source();
                var handle = catalogs.getCatalog(TrainingDatasetSourceRetention.name(source).catalog());
                var descriptor = handle.getDescriptor();
                if (handle.getState() != CatalogState.ACTIVE || !Sha256Digests.matchesSha256(
                        CatalogExecutionBindingFactory.from(descriptor).toByteArray(), hold.catalogSha256())) {
                    throw new IllegalStateException("Physical union member requires its original catalog deployment");
                }
                var location = route(descriptor, source);
                var scan = relation.sources().stream().filter(value -> value.qualifiedName().equals(source.id()))
                        .findFirst().orElseThrow();
                Optional<WholeObjectRoute> wholeObject = Optional.empty();
                Optional<AcceptedSourceSnapshotRef> partitionPublication = Optional.empty();
                if (ExactSourceReadContract.locatorKind(source.format()) == ExactSourceLocatorKind.MANIFEST_PARTITION) {
                    var session = SessionContextConverter.toConnectorSession(
                            read.session(), scan.catalogName(), scan.schemaName());
                    var accepted = retention.requirePartitionPublication(
                            version, member, scan.readBinding().orElseThrow(), session);
                    DatasetPhysicalLocator.requireAcceptedPublication(version.definition().key().id().tenantId(),
                            source, hold.readIdentity(), location.revisionScopeSha256(),
                            SourceSnapshotCodec.publication(accepted));
                    partitionPublication = Optional.of(
                            SourceSnapshotCodec.encode(accepted, CatalogExecutionBindingFactory.from(descriptor)));
                } else {
                    retention.requirePhysicalPublicationScope(version, member, location);
                    var context = new DatasetPhysicalSplitPlan.Context(
                            version.snapshot().orElseThrow().manifestSha256(),
                            version.definition().outputSchemaSha256(),
                            logical.normalizedPlanSha256(), source.id(), source.snapshot(), hold.readIdentity(),
                            hold.catalogSha256(), location.revisionScopeSha256(),
                            org.pangrova.connector.api.enums.ConnectorFormat.fromFormatName(source.format()),
                            source.location());
                    wholeObject = Optional.of(new WholeObjectRoute(context,
                            DatasetPhysicalSplitPlan.requireRoute(context, location)));
                }
                routes.put(source.id(), new Route(descriptor, location, wholeObject, partitionPublication));
                scopes.put(source.id(), location.revisionScopeSha256());
            }
            var vector = DatasetPhysicalSourceVector.from(version, logical, read.members(), scopes,
                    org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.sha256(
                            read.intent().authorizationScope()));
            var verifier = new DatasetPhysicalManifest.MemberVerifier(version, vector);
            var manifest = DatasetStoredManifest.open(version.snapshot().orElseThrow().manifestSha256(),
                    vector.sha256(), lifecycle.physicalManifests().forSourceVector(vector),
                    version.definition().key(), read.intent(), clock, expectedPlanSha256, visitor ->
                            DatasetRetainedSourceAuthority.visitRetainedSplits(version, read.members(), read.session(),
                                    relation, catalogs, retention, read.validateOwner(),
                                    DatasetPhysicalSplitPlan.durableEnrollmentBudget(),
                                    RetainedDescriptorUse.PHYSICAL_LOCATOR, split -> {
                                        var member = verifier.enroll(split);
                                        decode(verifier, routes, member);
                                        visitor.accept(member);
                                    }),
                    member -> decode(verifier, routes, member));
            return new Stored(read, vector, Map.copyOf(routes), manifest);
        });
    }

    /** Metadata-only eligibility and existing sealed plan lookup; no descriptor enumeration on a GET. */
    static Optional<DatasetPhysicalRead> describe(TrainingDatasetLifecycleStore.Version version,
            FeatureCatalogStore.TrainingDatasetVersion logical,
            List<TrainingDatasetLifecycleStore.SourceHoldStatus> members, CatalogRegistry catalogs,
            TrainingDatasetLifecycleStore lifecycle, Clock clock) {
        if (!version.definition().publicSnapshotVector() || members.size() < 2
                || !version.definition().retentionUntil().isAfter(clock.instant())) {
            return Optional.empty();
        }
        var scopes = new HashMap<String, String>();
        for (var member : members) {
            var hold = member.hold();
            var source = hold.source();
            if (!source.location().startsWith("s3://")) return Optional.empty();
            var handle = catalogs.getCatalog(TrainingDatasetSourceRetention.name(source).catalog());
            var descriptor = handle.getDescriptor();
            if (handle.getState() != CatalogState.ACTIVE || !Sha256Digests.matchesSha256(
                    CatalogExecutionBindingFactory.from(descriptor).toByteArray(), hold.catalogSha256())) {
                return Optional.empty();
            }
            try {
                scopes.put(source.id(), route(descriptor, source).revisionScopeSha256());
            } catch (IllegalArgumentException unsupportedRoute) {
                return Optional.empty();
            }
        }
        // The exact source-plan cohort is determined from the previously published protected wire.
        try {
            IndependentUnionInputs.branchPlans(logical.normalizedPlan(), scopes.keySet());
        } catch (IllegalArgumentException unsupported) {
            return Optional.empty();
        }
        var vector = DatasetPhysicalSourceVector.from(version, logical, members, scopes,
                org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.sha256(
                        version.intent().orElseThrow().authorizationScope()));
        var header = lifecycle.physicalManifests().forSourceVector(vector).find(
                version.definition().key(), version.intent().orElseThrow(), clock.instant());
        return Optional.of(new DatasetPhysicalRead(DatasetPhysicalRead.CONTRACT_VERSION,
                header.map(DatasetPhysicalManifest.Header::planSha256).orElse(null),
                PhysicalLocatorPagePlan.MAX_PAGE_ROWS));
    }

    private static ObjectLocation route(CatalogDescriptor descriptor, TrainingDatasetLifecycleStore.Source source) {
        if (ExactSourceReadContract.locatorKind(source.format()) == ExactSourceLocatorKind.MANIFEST_PARTITION) {
            return DatasetNativePartitionPlan.retainedSourceRoute(descriptor, source.location());
        }
        var properties = descriptor.properties();
        CatalogStorageRoutingContract.requireS3Routing(properties);
        var scope = new ExactSourceReadContract.PublicationScope(
                org.pangrova.connector.api.enums.ConnectorFormat.fromFormatName(source.format()),
                source.location());
        return ObjectLocation.forRoot(scope.scopeProfile(), StorageType.S3, source.location(),
                properties.get("native.storage.s3.endpoint"), properties.get("native.storage.s3.region"),
                Map.of(), Map.of("path-style-access", properties.get("native.storage.s3.path-style-access")));
    }

    private static DatasetStoredManifest.Decoded<DatasetPhysicalManifest.MemberVerifier.VerifiedMember> decode(
            DatasetPhysicalManifest.MemberVerifier verifier, Map<String, Route> routes,
            DatasetPhysicalManifest.Member member) {
        var verified = verifier.verify(member);
        var split = verified.descriptor();
        var route = routes.get(split.getSourceId());
        if (verified.locator() instanceof DatasetPhysicalLocator.WholeObject) {
            var whole = route.wholeObject().orElseThrow();
            DatasetPhysicalSplitPlan.requireQualified(whole.context(), route.location(), whole.publication(), split);
        } else {
            DatasetSelectedSourceEvidence.requirePartitionPublication(split,
                    route.partitionPublication().orElseThrow());
        }
        var physicalRows = verified.locator() instanceof DatasetPhysicalLocator.ManifestPartition partition
                ? OptionalLong.of(partition.physicalRows())
                : DatasetPhysicalSplitManifest.wholeObjectPhysicalRows(split);
        return new DatasetStoredManifest.Decoded<>(verified, verified.locator().retainedBytes(member.split()),
                physicalRows);
    }

    private static <T> T owned(TrainingDatasetStatementService.SnapshotRead read, Supplier<T> action) {
        try (var operation = read.session().queryAuthority().orElseThrow().enterOperation()) {
            validateOwner(read);
            T result = action.get();
            validateOwner(read);
            return result;
        }
    }

    private static void validateOwner(TrainingDatasetStatementService.SnapshotRead read) {
        if (read.session().queryAuthority().orElseThrow().isClosed()) {
            throw new IllegalStateException("Physical union metadata query is closed");
        }
        read.members().forEach(member -> read.validateOwner().accept(member.hold()));
    }

    /** One bounded member under the original page commitment; no caller-supplied source selection. */
    record Prepared(DatasetPhysicalSplitPlan.Checkpoint from, byte[] planBytes, DataSplit split,
            long objectBytes, int objectCount) {
        Prepared { planBytes = planBytes.clone(); }
        @Override public byte[] planBytes() { return planBytes.clone(); }
    }

    static final class Stored implements DatasetPhysicalManifestCursor {
        private final TrainingDatasetStatementService.SnapshotRead read;
        private final DatasetPhysicalSourceVector vector;
        private final Map<String, Route> routes;
        private final DatasetStoredManifest<DatasetPhysicalManifest.MemberVerifier.VerifiedMember> manifest;

        private Stored(TrainingDatasetStatementService.SnapshotRead read, DatasetPhysicalSourceVector vector,
                Map<String, Route> routes,
                DatasetStoredManifest<DatasetPhysicalManifest.MemberVerifier.VerifiedMember> manifest) {
            this.read = read;
            this.vector = vector;
            this.routes = routes;
            this.manifest = manifest;
        }

        @Override public String sha256() { return manifest.sha256(); }
        @Override public Optional<DatasetPhysicalSplitPlan.Checkpoint> begin() { return owned(read, manifest::begin); }
        @Override
        public Optional<DatasetPhysicalSplitPlan.Checkpoint> resume(DatasetPhysicalSplitPlan.Checkpoint from) {
            return owned(read, () -> manifest.resume(from));
        }

        @Override
        public DatasetPhysicalSplitPlan.MetadataPage metadataPage(
                Optional<DatasetPhysicalSplitPlan.MetadataCursor> after, int limit) {
            return owned(read, () -> manifest.metadataPage(after, limit));
        }

        Prepared preparePage(DatasetPhysicalSplitPlan.Checkpoint from, int maxRows, List<String> columns,
                Instant expiresAt, Function<CatalogDescriptor, Optional<NativeDatasetReadReceiptPort>> authorities) {
            return owned(read, () -> {
                if (from.exhausted()) throw new IllegalStateException("Physical Dataset member is exhausted");
                var selected = manifest.requireCheckpoint(from).descriptor();
                var split = selected.descriptor();
                var occurrence = vector.requireSource(split.getSourceId());
                byte[] branch = IndependentUnionInputs.branchPlan(read.relation().planBytes(),
                        vector.scopes().keySet(), occurrence.id());
                if (selected.occurrenceId() != occurrence.id()
                        || !Sha256Digests.matchesSha256(branch, occurrence.branchSha256())) {
                    throw new IllegalStateException("Physical page differs from its original protected source branch");
                }
                var source = TrainingDatasetSourceRetention.name(occurrence.hold().source());
                byte[] page = new PhysicalLocatorPagePlan(branch, List.of(
                        source.catalog(), source.schema(), source.table())).page(from.confirmedPosition(),
                                maxRows, columns);
                if (selected.locator() instanceof DatasetPhysicalLocator.WholeObject object) {
                    return new Prepared(from, page, split, object.revision().sizeBytes(), 1);
                }
                var route = routes.get(split.getSourceId());
                var session = SessionContextConverter.toConnectorSession(
                        read.session(), source.catalog(), source.schema());
                var receipt = authorities.apply(route.catalog()).orElseThrow(() ->
                        new IllegalStateException("Original Native partition receipt authority is unavailable"));
                var prepared = DatasetNativePartitionPlan.hydrate(
                        from, page, split, route.location(), session, receipt, expiresAt);
                return new Prepared(from, page, prepared.split(), prepared.exactObjectBytes(),
                        prepared.exactObjectCount());
            });
        }
    }
}
