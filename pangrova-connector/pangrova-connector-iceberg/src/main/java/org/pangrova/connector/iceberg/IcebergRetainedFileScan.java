package org.pangrova.connector.iceberg;

import java.util.HashMap;
import org.pangrova.common.file.ExactObjectRevision;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.StaticTableOperations;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.SplitConstraint;
import org.pangrova.connector.api.metadata.SplitProperties;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergSplit;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.connector.api.metadata.table.ColumnMapping;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/** Plans whole Parquet files from one accepted publication using only its original object versions. */
@Internal
public final class IcebergRetainedFileScan {
    private IcebergRetainedFileScan() {}

    /** Explicit materialized metadata view for callers which own the complete inventory budget. */
    public static List<DataSplit> plan(IcebergCatalogPublication.Retained retained, SourceCatalogDeclaration catalog,
            Supplier<ObjectStoreAccessorProvider> stores) throws IOException {
        var snapshot = retained.forRead(catalog);
        // Existing explicit metadata materialization callers may still collect the complete plan.
        var source = open(snapshot, stores, null, null, null, ignored -> {});
        var result = new ArrayList<DataSplit>();
        try {
            while (!source.isFinished()) {
                source.getNextBatch(256).forEach(split ->
                        result.add(CanonicalConnectorSplit.from(split)));
            }
            return List.copyOf(result);
        } finally {
            source.close();
        }
    }

    @FunctionalInterface
    interface TableRead<T> {
        T apply(BaseTable table) throws IOException;
    }

    static <T> T withTable(RetainedIcebergSnapshot retained, Supplier<ObjectStoreAccessorProvider> stores,
            TableRead<T> action) throws IOException {
        try (var view = openTable(retained, stores)) {
            return action.apply(view.table());
        }
    }

    /** The previously committed original CREATE is an empty SDK table, not a positive retained snapshot. */
    static <T> T withInitialTable(org.pangrova.connector.api.metadata.IcebergInitialWriteSeed seed,
            Supplier<ObjectStoreAccessorProvider> stores, TableRead<T> action) throws IOException {
        var location = IcebergReservedWritePlan.location(seed.catalog(), seed.tableRoot());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), seed.tableRoot());
        var member = seed.metadata();
        var exact = new CatalogObjectMembership.ExactReceipt(seed.metadataUri(), member.revision(), member.sha256());
        var membership = CatalogObjectMembership.retained(scope, List.of(exact.toMembershipReceipt(scope)).iterator());
        if (!Sha256Digests.equalSha256(membership.digest(scope), seed.membershipDigest())) {
            throw new IllegalArgumentException("Empty Iceberg seed differs from its exact original seal");
        }
        try (var store = stores.get()) {
            var relative = seed.metadataUri().substring(seed.tableRoot().length() + 1);
            org.pangrova.filesystem.api.object.ReservedObjectTransfer.verifyOriginal(
                    store.accessor(location.profile()), location, relative,
                    new org.pangrova.filesystem.api.object.ReservedObjectTransfer.Intent(
                            location.exactTarget(relative, member.revision().sizeBytes()), member.sha256()),
                    member.revision(), () -> {});
        }
        try (var io = IcebergRetainedFileIO.open(seed.tableRoot(), location, stores.get(),
                Map.of(seed.metadataUri(), member.revision()), IcebergExactInputFile.MAX_WINDOW_BYTES, 4)) {
            var metadata = IcebergPublicationMetadata.read(io, seed.metadataUri());
            if (metadata.formatVersion() != 2 || metadata.currentSnapshot() != null
                    || metadata.lastSequenceNumber() != 0 || !metadata.snapshots().isEmpty()
                    || !metadata.uuid().equals(seed.tableUuid().toString())
                    || !metadata.location().equals(seed.tableRoot())
                    || !metadata.metadataFileLocation().equals(seed.metadataUri())) {
                throw new IllegalStateException("Original CREATE seed differs from actual empty SDK metadata");
            }
            String source = seed.catalog().deployment().catalog() + "." + seed.key().table();
            return action.apply(new BaseTable(new StaticTableOperations(metadata, io), source));
        }
    }

    private record TableView(BaseTable table, IcebergRetainedFileIO io) implements AutoCloseable {
        @Override public void close() { io.close(); }
    }

    private static TableView openTable(RetainedIcebergSnapshot retained,
            Supplier<ObjectStoreAccessorProvider> stores) throws IOException {
        var catalog = retained.catalog();
        if (!catalog.allowedTenants().isEmpty() && !catalog.allowedTenants().contains(retained.key().tenant())) {
            throw new SecurityException("Iceberg read tenant is outside the accepted catalog");
        }
        var location = IcebergReservedWritePlan.location(catalog, retained.tableRoot());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), retained.tableRoot());
        var revisions = new HashMap<String, ExactObjectRevision>();
        var receipts = retained.members().entrySet().stream()
                .sorted(Map.Entry.comparingByKey(Utf8Order::compareUnsigned)).map(entry -> {
                    var member = entry.getValue();
                    revisions.put(entry.getKey(), member.revision());
                    return new CatalogObjectMembership.ExactReceipt(entry.getKey(), member.revision(), member.sha256())
                            .toMembershipReceipt(scope);
                }).iterator();
        var membership = CatalogObjectMembership.retained(scope, receipts);
        if (!Sha256Digests.equalSha256(membership.digest(scope), retained.membershipDigest())) {
            throw new IllegalArgumentException("Retained Iceberg membership differs from its original seal or root");
        }
        var io = IcebergRetainedFileIO.open(scope.tableRoot(), location, stores.get(), revisions,
                IcebergExactInputFile.MAX_WINDOW_BYTES, 4);
        try {
            var metadata = IcebergPublicationMetadata.read(io, retained.metadataUri());
            if (metadata.formatVersion() != 2 || !metadata.uuid().equals(retained.tableUuid().toString())
                    || !metadata.location().equals(scope.tableRoot())
                    || !metadata.metadataFileLocation().equals(retained.metadataUri())
                    || metadata.currentSnapshot() == null
                    || metadata.currentSnapshot().snapshotId() != retained.snapshot()
                    || metadata.currentSnapshot().sequenceNumber() != retained.sequence()) {
                throw new IllegalStateException("Selected Iceberg metadata differs from the committed snapshot");
            }
            String source = qualified(retained);
            return new TableView(new BaseTable(new StaticTableOperations(metadata, io), source), io);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, io);
            throw failure;
        }
    }

    /** Private candidate planning only; it does not issue a split or authorize a Worker. */
    static List<IcebergRetainedEqualityInputs> planEqualityQualification(RetainedIcebergSnapshot retained,
            Supplier<ObjectStoreAccessorProvider> stores, SplitPlanningBudget planning, int maximumFooterBytes)
            throws IOException {
        planning.check(0);
        var footers = new IcebergRetainedEqualityProjection.FooterBudget(maximumFooterBytes);
        int granted = planning.encodedMetadata().reserve(maximumFooterBytes);
        if (granted != maximumFooterBytes) {
            planning.encodedMetadata().refund(granted);
            throw new IOException("Iceberg equality qualification lacks the requested footer budget");
        }
        try (var view = openTable(retained, stores)) {
            var table = view.table();
            var snapshot = table.snapshot(retained.snapshot());
            var schemaId = snapshot.schemaId();
            var schema = schemaId == null ? null : table.schemas().get(schemaId);
            if (schema == null) throw new IllegalStateException("Retained Iceberg snapshot lacks its selected schema");
            var candidates = new ArrayList<IcebergRetainedEqualityInputs>();
            var seen = new HashSet<String>();
            long references = 0L;
            try (var tasks = table.newScan().useSnapshot(retained.snapshot()).planFiles()) {
                for (var task : tasks) {
                    references = Math.addExact(references, 1L + task.deletes().size());
                    planning.check(references);
                    if (!seen.add(task.file().location())) {
                        throw new IllegalStateException("Duplicate data file in the original Iceberg SDK plan");
                    }
                    if (task.deletes().stream().anyMatch(file -> file.content() == FileContent.EQUALITY_DELETES)) {
                        candidates.add(IcebergRetainedEqualityInputs.inspect(
                                task, schema, retained, view.io(), footers));
                        planning.check(references);
                    }
                }
            }
            planning.check(references);
            return List.copyOf(candidates);
        } finally {
            planning.encodedMetadata().refund(footers.remaining());
        }
    }

    private static String qualified(RetainedIcebergSnapshot retained) {
        var name = retained.key().table();
        return retained.catalog().deployment().catalog() + "." + name.schema() + "." + name.table();
    }

    static ConnectorSplitSource open(RetainedIcebergSnapshot retained, Supplier<ObjectStoreAccessorProvider> stores,
            IcebergTableHandle handle, Constraint constraint, SplitPlanningBudget budget,
            java.util.function.Consumer<BaseTable> validate) throws IOException {
        var view = openTable(retained, stores);
        try {
            validate.accept(view.table());
            return source(retained, view.table(), handle, constraint, budget, view::close);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, view);
            throw failure;
        }
    }

    static ConnectorSplitSource source(RetainedIcebergSnapshot retained, BaseTable table, IcebergTableHandle handle,
            Constraint constraint, SplitPlanningBudget budget, Runnable closeView) {
        var catalog = retained.catalog();
        var deployment = catalog.deployment();
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider(catalog.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(catalog)).build();
        String source = qualified(retained);
        var scan = table.newScan().useSnapshot(retained.snapshot());
        if (handle != null) scan = scan.project(IcebergReadSchema.scanSchema(handle, table));
        if (constraint != null) scan = IcebergSplitManager.applyConstraintFilter(scan, constraint);
        var converter = new IcebergTaskToSplit(new IcebergExpressionToSubstrait());
        var mappings = IcebergTaskToSplit.computeColumnMappings(table, scan.schema()).stream()
                .sorted(Comparator.comparingInt(ColumnMapping::targetFieldId)
                        .thenComparingInt(ColumnMapping::sourceFieldId)
                        .thenComparing(ColumnMapping::sourceName, Utf8Order::compareUnsigned))
                .toList();
        var paths = new HashSet<String>();
        var selectedScan = scan;
        return IcebergSplitSource.wholeFiles(source, selectedScan::planFiles, task -> {
            String uri = task.file().location();
            var member = retained.members().get(uri);
            if (member == null || !paths.add(uri)) {
                throw new IllegalStateException("Selected Iceberg data file lacks a unique original receipt");
            }
            var planned = converter.convert(task, source, handle == null ? "TIME_TRAVEL" : handle.readMode(),
                    retained.snapshot(),
                    0, 0, selectedScan.schema(), mappings);
            var split = planned.toDataSplit().toBuilder().setCatalog(binding).build();
            // Map.copyOf in the ordinary split has no iteration-order guarantee.
            var partitions = split.getPartitionValuesList().stream().sorted(
                    (a, b) -> Utf8Order.compareUnsigned(a.getColumnName(), b.getColumnName())).toList();
            var canonical = split.toBuilder().clearPartitionValues().addAllPartitionValues(partitions).build();
            return new SelectedSplit(planned, ExactSourceReadContract.attachIceberg(
                    canonical, member.revision(), retained.tableRoot()));
        }, budget, closeView);
    }

    record SelectedSplit(IcebergSplit source, DataSplit toDataSplit) implements CanonicalConnectorSplit {
        @Override public Map<String, String> splitProperties() { return source.splitProperties(); }
        @Override public SplitProperties typedSplitProperties() { return source.typedSplitProperties(); }
        @Override public SplitConstraint splitConstraint() { return source.splitConstraint(); }
        @Override public long estimatedScanRows() { return source.estimatedScanRows(); }
        @Override public long estimatedScanBytes() { return source.estimatedScanBytes(); }
        @Override public List<String> dataFilePaths() { return source.dataFilePaths(); }
        @Override public List<String> indexPruningFilePaths() { return List.of(); }
    }
}
