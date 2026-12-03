package org.pangrova.connector.iceberg;

import java.util.HashMap;
import org.pangrova.common.file.ExactObjectRevision;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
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

    public static List<DataSplit> plan(IcebergCatalogPublication.Retained retained, SourceCatalogDeclaration catalog,
            Supplier<ObjectStoreAccessorProvider> stores) throws IOException {
        var snapshot = retained.forRead(catalog);
        return withTable(snapshot, stores, table -> plan(snapshot, table, null, null, null).stream()
                .map(SelectedSplit::toDataSplit).toList());
    }

    @FunctionalInterface
    interface TableRead<T> {
        T apply(BaseTable table) throws IOException;
    }

    static <T> T withTable(RetainedIcebergSnapshot retained, Supplier<ObjectStoreAccessorProvider> stores,
            TableRead<T> action) throws IOException {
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
        try (var io = IcebergRetainedFileIO.open(scope.tableRoot(), location, stores.get(), revisions,
                IcebergExactInputFile.MAX_WINDOW_BYTES, 4)) {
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
            return action.apply(new BaseTable(new StaticTableOperations(metadata, io), source));
        }
    }

    private static String qualified(RetainedIcebergSnapshot retained) {
        var name = retained.key().table();
        return retained.catalog().deployment().catalog() + "." + name.schema() + "." + name.table();
    }

    static List<SelectedSplit> plan(RetainedIcebergSnapshot retained, BaseTable table, IcebergTableHandle handle,
            Constraint constraint, SplitPlanningBudget budget) throws IOException {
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
        var result = new ArrayList<SelectedSplit>();
        var paths = new HashSet<String>();
        try (var tasks = scan.planFiles()) {
            for (var task : tasks) {
                if (budget != null) budget.check(result.size() + 1L);
                String uri = task.file().location();
                var member = retained.members().get(uri);
                if (member == null || !paths.add(uri)) {
                    throw new IllegalStateException("Selected Iceberg data file lacks a unique original receipt");
                }
                var planned = converter.convert(task, source, handle == null ? "TIME_TRAVEL" : handle.readMode(),
                        retained.snapshot(),
                        0, 0, scan.schema(), mappings);
                var split = planned.toDataSplit().toBuilder().setCatalog(binding).build();
                // Map.copyOf in the ordinary split has no iteration-order guarantee.
                var partitions = split.getPartitionValuesList().stream().sorted(
                        (a, b) -> Utf8Order.compareUnsigned(a.getColumnName(), b.getColumnName())).toList();
                var canonical = split.toBuilder().clearPartitionValues().addAllPartitionValues(partitions).build();
                result.add(new SelectedSplit(planned, ExactSourceReadContract.attachIceberg(
                        canonical, member.revision(), retained.tableRoot())));
            }
        }
        return List.copyOf(result);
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
