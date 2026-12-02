package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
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
        var original = retained.plan();
        var deployment = original.deployment();
        if (!deployment.equals(catalog.deployment()) || (!catalog.allowedTenants().isEmpty()
                && !catalog.allowedTenants().contains(original.tenant()))) {
            throw new SecurityException("Retained Iceberg read differs from its original catalog deployment");
        }
        var scope = original.scope();
        var location = IcebergReservedWritePlan.location(catalog, scope.tableRoot());
        var receipts = retained.members().entrySet().stream()
                .sorted(Map.Entry.comparingByKey(Utf8Order::compareUnsigned))
                .map(Map.Entry::getValue).iterator();
        var membership = CatalogObjectMembership.retained(scope, receipts);
        if (!Sha256Digests.equalSha256(membership.digest(scope), retained.digest())
                || !Sha256Digests.equalSha256(scope.namespaceId(), location.revisionScopeSha256())) {
            throw new IllegalArgumentException("Retained Iceberg membership differs from its original seal or root");
        }
        var revisions = IcebergPublicationProof.revisions(original, retained.members());
        try (var io = IcebergRetainedFileIO.open(scope.tableRoot(), location, stores.get(), revisions, 8 << 20, 4)) {
            var metadata = IcebergPublicationMetadata.read(io, retained.metadataUri());
            if (metadata.formatVersion() != 2 || !metadata.uuid().equals(original.tableUuid().toString())
                    || !metadata.location().equals(scope.tableRoot())
                    || !metadata.metadataFileLocation().equals(retained.metadataUri())
                    || metadata.currentSnapshot() == null || metadata.currentSnapshot().snapshotId() != retained.snapshot()
                    || metadata.currentSnapshot().sequenceNumber() != retained.sequence()) {
                throw new IllegalStateException("Selected Iceberg metadata differs from the committed snapshot");
            }
            var binding = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                    .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                    .setConnectorProvider(catalog.provider())
                    .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(catalog))
                    .build();
            String source = deployment.catalog() + "." + original.qualifiedTable();
            var table = new BaseTable(new StaticTableOperations(metadata, io), source);
            var scan = table.newScan().useSnapshot(retained.snapshot());
            var converter = new IcebergTaskToSplit(new IcebergExpressionToSubstrait());
            var mappings = IcebergTaskToSplit.computeColumnMappings(table, scan.schema()).stream()
                    .sorted(Comparator.comparingInt(ColumnMapping::targetFieldId)
                            .thenComparingInt(ColumnMapping::sourceFieldId)
                            .thenComparing(ColumnMapping::sourceName, Utf8Order::compareUnsigned))
                    .toList();
            var result = new ArrayList<DataSplit>();
            var paths = new HashSet<String>();
            try (var tasks = scan.planFiles()) {
                for (var task : tasks) {
                    String uri = task.file().location();
                    var revision = revisions.get(uri);
                    if (revision == null || !paths.add(uri)) {
                        throw new IllegalStateException("Selected Iceberg data file lacks a unique original receipt");
                    }
                    var split = converter.convert(task, source, "TIME_TRAVEL", retained.snapshot(),
                            0, 0, scan.schema(), mappings).toDataSplit().toBuilder().setCatalog(binding).build();
                    // Map.copyOf in the ordinary split has no iteration-order guarantee.
                    var partitions = split.getPartitionValuesList().stream().sorted(
                            (a, b) -> Utf8Order.compareUnsigned(a.getColumnName(), b.getColumnName())).toList();
                    var canonical = split.toBuilder().clearPartitionValues().addAllPartitionValues(partitions).build();
                    result.add(ExactSourceReadContract.attachIceberg(canonical, revision, scope.tableRoot()));
                }
            }
            return List.copyOf(result);
        }
    }
}
