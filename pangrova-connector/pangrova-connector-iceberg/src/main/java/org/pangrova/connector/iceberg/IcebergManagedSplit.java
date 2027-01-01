package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.manifest.IcebergManifestExecution;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;

/** Single-file SDK traversal confined to the selected catalog's signed, versioned object roster. */
final class IcebergManagedSplit {
    private IcebergManagedSplit() {}

    record Planned(ConnectorSplit split, org.pangrova.connector.api.index.SnapshotDataFile file) {}

    static Planned plan(
            SourceCatalogDeclaration catalog,
            SchemaTableName name,
            TableMetadata original,
            MetadataObject metadata,
            MetadataObject manifestList,
            MetadataObject manifest,
            MetadataReceipt data)
            throws IOException {
        return planAll(
                        catalog,
                        name,
                        original,
                        metadata,
                        manifestList,
                        List.of(manifest),
                        List.of(data))
                .get(0);
    }

    static List<Planned> planAll(
            SourceCatalogDeclaration catalog,
            SchemaTableName name,
            TableMetadata original,
            MetadataObject metadata,
            MetadataObject manifestList,
            List<MetadataObject> manifests,
            List<MetadataReceipt> dataFiles)
            throws IOException {
        return planAll(catalog,name,original,metadata,manifestList,manifests,dataFiles,false);
    }

    static List<Planned> planAll(SourceCatalogDeclaration catalog,SchemaTableName name,TableMetadata original,
            MetadataObject metadata,MetadataObject manifestList,List<MetadataObject> manifests,
            List<MetadataReceipt> dataFiles,boolean materializationIdentityPartitions)throws IOException{
        if (manifests.isEmpty()
                || dataFiles.isEmpty()
                || (long) manifests.size() + dataFiles.size() + 1
                        > org.pangrova.connector.api.metadata.ManagedScalarInput
                                .MAX_ORIGINAL_MEMBERS)
            throw new IllegalArgumentException("Missing or oversized original Iceberg roster");
        var factory = new IcebergConnectorFactory();
        if (!factory.getName().equals(catalog.provider())
                || !factory.storageContract().equals(catalog.storageContract())
                || !"meta".equals(catalog.properties().get("type"))
                || !original.spec().isUnpartitioned()&&(!materializationIdentityPartitions
                    ||original.spec().fields().stream().anyMatch(field->!field.transform().isIdentity()
                        ||original.schema().asStruct().field(field.sourceId())==null))) {
            throw new IllegalArgumentException(
                    "Expected one managed unpartitioned Iceberg declaration");
        }
        String root = original.location();
        var provider = StorageObjectScope.requireRemoteProvider(root);
        if (provider == StorageType.OSS) {
            CatalogStorageRoutingContract.requireOssRouting(catalog.properties());
        } else {
            CatalogStorageRoutingContract.requireS3Routing(catalog.properties());
        }
        var route = IcebergReservedWritePlan.location(catalog, root);
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        var snapshot = original.currentSnapshot();
        if (!manifestList.receipt().uri().equals(snapshot.manifestListLocation())) {
            throw new IllegalArgumentException(
                    "Iceberg manifest list differs from the selected snapshot");
        }
        var bodies = new java.util.HashMap<String, MetadataObject>();
        var roster = new java.util.HashMap<String, MetadataReceipt>();
        var data = new java.util.HashMap<String, MetadataReceipt>();
        for (var body :
                java.util.stream.Stream.concat(
                                java.util.stream.Stream.of(metadata, manifestList),
                                manifests.stream())
                        .toList()) {
            if (bodies.putIfAbsent(body.receipt().uri(), body) != null)
                throw new IllegalArgumentException("Duplicate original Iceberg metadata");
            roster.put(body.receipt().uri(), body.receipt());
        }
        for (var receipt : dataFiles) {
            if (roster.putIfAbsent(receipt.uri(), receipt) != null)
                throw new IllegalArgumentException("Duplicate original Iceberg member");
            data.put(receipt.uri(), receipt);
        }
        for (var member : roster.values()) {
            StorageObjectScope.object(scheme, root, member.uri());
            route.requireRevisionPath(provider, member.revision());
        }
        long total =
                bodies.values().stream()
                        .mapToLong(object -> object.receipt().revision().sizeBytes())
                        .sum();
        if (total > ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
            throw new IllegalArgumentException(
                    "Iceberg scan exceeded the signed metadata observation bound");
        }
        var selection =
                new ExternalTableMetadataFormat.Selection(
                        root,
                        metadata.receipt().uri(),
                        snapshot.snapshotId(),
                        route.revisionScopeSha256(),
                        ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES);
        try (var files =
                new IcebergExternalClosureFileIO(
                        selection,
                        roster,
                        (uri, limit) -> {
                            var body = bodies.get(uri);
                            if (body == null)
                                throw new IOException(
                                        "Iceberg planning may open only authorized metadata bodies");
                            return body;
                        })) {
            var expected =
                    new IcebergRetainedSnapshotClosure.Selection(
                            original.uuid(),
                            root,
                            metadata.receipt().uri(),
                            snapshot.snapshotId(),
                            snapshot.sequenceNumber());
            var closure =
                    IcebergRetainedSnapshotClosure.verifyExactRoster(
                            expected, files, roster.keySet());
            if (closure.manifests() != manifests.size()
                    || closure.dataFiles() != data.size()
                    || closure.deleteFiles() != 0) {
                throw new IllegalArgumentException(
                        "Signed roster differs from original Iceberg file population");
            }
            String qualified =
                    catalog.deployment().catalog() + "." + name.schema() + "." + name.table();
            var table = new BaseTable(new StaticTableOperations(original, files), qualified);
            return planFiles(catalog, table, qualified, data,materializationIdentityPartitions);
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    private static List<Planned> planFiles(
            SourceCatalogDeclaration catalog,
            BaseTable table,
            String qualified,
            Map<String, MetadataReceipt> dataFiles,boolean materializationIdentityPartitions)
            throws IOException {
        long snapshot = table.currentSnapshot().snapshotId();
        if (table.schemas().size() != 1
                || !IcebergRetainedFileScan.retainedMappings(table, table.schema()).isEmpty()) {
            throw new IllegalArgumentException("Iceberg scan requires the original field mapping");
        }
        try (var tasks =
                IcebergManifestExecution.planFiles(table.newScan().useSnapshot(snapshot))) {
            var remaining = new java.util.HashMap<>(dataFiles);
            var result = new java.util.ArrayList<Planned>();
            for (var task : tasks) {
                var data = remaining.remove(task.file().location());
                if (data == null
                        || !task.deletes().isEmpty()
                        || !task.spec().isUnpartitioned()&&(!materializationIdentityPartitions
                            ||task.spec().specId()!=table.spec().specId()
                            ||task.spec().fields().stream().anyMatch(field->!field.transform().isIdentity()))
                        || task.start() != 0
                        || task.length() != data.revision().sizeBytes()) {
                    throw new IllegalArgumentException(
                            "Iceberg scan must select complete, unique signed data files");
                }
                var converter = new IcebergTaskToSplit(new IcebergExpressionToSubstrait());
                var split =
                        converter.convert(
                                task,
                                qualified,
                                IcebergTableHandle.READ_MODE_FULL,
                                snapshot,
                                0,
                                0,
                                table.schema(),
                                List.of());
                if(materializationIdentityPartitions&&!split.partitionValues().equals(
                        IcebergTaskToSplit.exactIdentityPartitionValues(task.file().partition(),task.spec(),table.schema())))
                    throw new IllegalArgumentException("Changed original SDK partition values");
                var bound =
                        split.toDataSplit().toBuilder()
                                .setCatalog(IcebergRetainedFileScan.retainedBinding(catalog));
                var exact =
                        new IcebergRetainedFileScan.SelectedSplit(
                                split,
                                ExactSourceReadContract.attachIceberg(
                                        bound.build(), data.revision(), table.location()));
                result.add(
                        new Planned(
                                exact,
                                new org.pangrova.connector.api.index.SnapshotDataFile(
                                        task.file().location(),
                                        task.file().recordCount(),
                                        task.file().fileSizeInBytes(),
                                        task.file()
                                                .format()
                                                .name()
                                                .toLowerCase(java.util.Locale.ROOT))));
            }
            if (!remaining.isEmpty())
                throw new IllegalArgumentException("Unreferenced original data files");
            return List.copyOf(result);
        }
    }
}
