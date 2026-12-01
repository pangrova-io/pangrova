package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.paimon.handle.PaimonLsmFile;
import org.pangrova.connector.paimon.handle.PaimonLsmLevel;
import org.pangrova.connector.paimon.handle.PaimonMergePolicy;
import org.pangrova.connector.paimon.handle.PaimonPhysicalFile;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.scan.PaimonPartitionExtractor;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectScope;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Adapts a verified SDK scan member, never a mutable catalog lookup, to ordinary file-read metadata. */
final class PaimonRetainedNativeSplit {
    private PaimonRetainedNativeSplit() {}

    static org.pangrova.protocol.v2.DataSplit prepare(PaimonRetainedPublication publication, FileStoreTable table,
            DataSplit sdk, DataFileMeta file, RawFile raw, ExactObjectRevision revision,
            SourceCatalogDeclaration catalog) {
        var binding = catalog(publication.root(), catalog);
        requireOrdinary(table, file, raw);
        var physical = new PaimonPhysicalFile(raw.path(), file.fileFormat(), file.fileSize(), file.rowCount(),
                file.schemaId());
        var level = new PaimonLsmLevel(file.level(), List.of(new PaimonLsmFile(
                physical, file.minSequenceNumber(), file.maxSequenceNumber(), null, List.of(), List.of())),
                file.rowCount());
        var root = publication.root();
        var source = new QualifiedTableName(root.deployment().catalog(), root.schema(), root.table()).toString();
        var split = new PaimonSplit(source, PaimonSplit.NO_SDK_READER, file.rowCount(), sdk.bucket(), List.of(),
                "DEDUPLICATE", "NONE", publication.snapshot(), 0, 0, "APPEND", List.of(level),
                false, false, Map.of(), false, partitions(table, sdk), List.of(), List.of(), physical,
                new PaimonMergePolicy(false, false)).toDataSplit();
        // The normal split producer can use hash-map iteration order. Exact new identities
        // must be stable across process restarts, with one canonical partition declaration.
        var ordered = new ArrayList<>(split.getPartitionValuesList());
        ordered.sort((a, b) -> Utf8Order.compareUnsigned(a.getColumnName(), b.getColumnName()));
        return ExactSourceReadContract.attach(split.toBuilder().setCatalog(binding)
                .clearPartitionValues().addAllPartitionValues(ordered).build(), revision);
    }

    private static CatalogExecutionBinding catalog(PaimonRetainedPublication.Root root,
            SourceCatalogDeclaration declaration) {
        var deployment = root.deployment();
        if (!root.deployment().equals(declaration.deployment()) || !"paimon".equals(declaration.provider())
                || (!declaration.allowedTenants().isEmpty() && !declaration.allowedTenants().contains(root.tenant()))) {
            throw new IllegalArgumentException("Native Paimon candidate differs from its retained catalog authority");
        }
        // Membership was admitted with the exact table root, not this catalog's current warehouse HEAD.
        CatalogObjectScope.object(URI.create(root.scope().tableRoot()).getScheme(),
                declaration.properties().get("warehouse"), root.scope().tableRoot());
        return CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
    }

    private static void requireOrdinary(FileStoreTable table, DataFileMeta file, RawFile raw) {
        var options = Options.fromMap(table.options());
        if (!"parquet".equalsIgnoreCase(file.fileFormat()) || !"parquet".equalsIgnoreCase(raw.format())
                || !file.extraFiles().isEmpty() || !table.primaryKeys().isEmpty()
                || !options.get(CoreOptions.MERGE_ENGINE).name().equals("DEDUPLICATE")
                || !options.get(CoreOptions.CHANGELOG_PRODUCER).name().equals("NONE")
                || options.get(CoreOptions.IGNORE_DELETE)
                || options.get(CoreOptions.DELETION_VECTORS_ENABLED)) {
            throw new IllegalArgumentException("Native Paimon candidate requires ordinary append-only Parquet");
        }
    }

    private static Map<String, String> partitions(FileStoreTable table, DataSplit split) {
        var keys = table.partitionKeys();
        var partition = split.partition();
        if (keys.size() != partition.getFieldCount()) {
            throw new IllegalArgumentException("Native Paimon partition declaration differs from its SDK row");
        }
        for (int i = 0; i < keys.size(); i++) {
            // Only non-null text partition values are covered by this exact bridge.
            var kind = table.rowType().getTypeAt(table.rowType().getFieldIndex(keys.get(i))).getTypeRoot();
            if (partition.isNullAt(i) || (kind != org.apache.paimon.types.DataTypeRoot.CHAR
                    && kind != org.apache.paimon.types.DataTypeRoot.VARCHAR)) {
                throw new IllegalArgumentException("Native Paimon candidate requires exact text partition values");
            }
        }
        var values = PaimonPartitionExtractor.extractPartitionValues(split, table);
        if (values.size() != keys.size()) {
            throw new IllegalArgumentException("Native Paimon candidate lacks complete partition values");
        }
        return values;
    }
}
