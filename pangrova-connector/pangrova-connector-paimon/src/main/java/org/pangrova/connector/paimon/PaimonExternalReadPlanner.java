package org.pangrova.connector.paimon;

import com.google.protobuf.ByteString;
import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ExternalPaimonReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.FrozenRead;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReader;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.paimon.handle.PaimonLsmFile;
import org.pangrova.connector.paimon.handle.PaimonLsmLevel;
import org.pangrova.connector.paimon.handle.PaimonMergePolicy;
import org.pangrova.connector.paimon.handle.PaimonPhysicalFile;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExternalPaimonReadRegistration;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;

/** An immutable registration is the SQL selector. Only the official SDK may enumerate its physical files. */
final class PaimonExternalReadPlanner {
    private static final int MAX_MANIFEST_ENTRIES = 65_536;

    private PaimonExternalReadPlanner() {}

    record Bound(Snapshot snapshot, TableSchema schema, ConnectorReadSelection selection) {}

    private record Handle(String registration, long version) implements ConnectorTableHandle {}

    private record Split(DataSplit toDataSplit) implements CanonicalConnectorSplit {
        @Override public long estimatedScanBytes() { return toDataSplit.getLength(); }
        @Override public long estimatedScanRows() {
            return toDataSplit.getFileDetail().getPhysicalFileScan().getPhysicalRows();
        }
    }

    static Bound bind(ExternalPaimonReadSnapshot source, MetadataReader reader) throws IOException {
        var original = source.inventory();
        var snapshot = JsonSerdeUtil.fromJson(json(original.metadata().get(0), reader), Snapshot.class);
        var schema = TableSchema.fromJson(json(original.metadata().get(1), reader));
        if (!original.snapshotUuid().equals(snapshot.uuid()) || snapshot.id() != original.snapshot()
                || snapshot.version() != 3 || snapshot.schemaId() != 0 || schema.id() != 0
                || snapshot.commitKind() != Snapshot.CommitKind.APPEND || !schema.primaryKeys().isEmpty()
                || !schema.partitionKeys().isEmpty() || schema.fields().isEmpty()
                || !PaimonManifestClosure.ordinarySchema(schema.logicalRowType())
                || !"parquet".equals(schema.options().get("file.format"))
                || !original.schemaSha256().equals(PaimonTableIdentity.schemaFingerprint(schema))
                || !original.tableRoot().equals(schema.options().getOrDefault("path", original.tableRoot()))) {
            throw new IOException("Expected the original registered Paimon Parquet APPEND declaration");
        }
        var columns = PaimonTypeMapper.toPangrovaColumns(schema.logicalRowType(), schema.options());
        var declaration = new ConnectorTableReadMetadata(new ConnectorTableMetadata(original.key().table(),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of()),
                TableDeclarationEvidence.EXACT);
        // The SDK UUID identifies the snapshot. It cannot serve as a stable physical table UUID.
        var selection = new ConnectorReadSelection(new Handle(original.registrationId(), original.snapshot()),
                declaration, TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(original.snapshot()),
                source.sourceIdentity(), Optional.empty(), Optional.empty(), Optional.empty());
        return new Bound(snapshot, schema, selection);
    }

    private static String json(MetadataReceipt receipt, MetadataReader reader) throws IOException {
        var value = reader.read(receipt.uri(), receipt.revision().sizeBytes());
        if (!receipt.equals(value.receipt())) throw new IOException("External Paimon observed revision changed");
        var body = value.bytes();
        PaimonMetadataJson.requireObject(body);
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString();
    }

    static FrozenRead plan(ExternalPaimonReadSnapshot source, SourceCatalogDeclaration catalog,
            MetadataReader reader, SplitPlanningBudget budget) throws IOException {
        var original = source.inventory();
        var deployment = catalog.deployment();
        if (!deployment.equals(original.deployment()) || !"paimon".equals(catalog.provider())
                || !original.externalRoot().equals(catalog.properties().get("external_read_root"))
                || (!catalog.allowedTenants().isEmpty()
                    && !catalog.allowedTenants().contains(original.key().tenant()))) {
            throw new SecurityException("External Paimon read differs from its original deployment");
        }
        var binding = CatalogExecutionBinding.newBuilder().setConnectorProvider("paimon")
                .setCatalogName(deployment.catalog()).setCatalogIncarnationId(deployment.incarnation())
                .setCatalogRevision(deployment.revision())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(catalog)).build();
        if (!Sha256Digests.matchesSha256(binding.toByteArray(), original.catalogSha256())) {
            throw new SecurityException("External Paimon read changed its catalog route");
        }
        budget.check(original.data().size());
        var bound = bind(source, reader);
        var members = original.metadata().subList(2, original.metadata().size());
        try (var io = new PaimonExternalManifestIO(members, reader)) {
            var table = FileStoreTableFactory.create(io, new Path(original.tableRoot()), bound.schema());
            if (!PaimonManifestClosure.ordinaryCompaction(table.coreOptions()) || table.coreOptions().ignoreDelete()
                    || !table.location().equals(new Path(original.tableRoot()))) {
                throw new IOException("External Paimon read requires ordinary append storage");
            }
            var inventory = original.data().stream()
                    .collect(Collectors.toUnmodifiableMap(MetadataReceipt::uri, r -> r));
            var splits = new ArrayList<ConnectorSplit>();
            var limits = new PaimonManifestClosure.Budget(ExternalPaimonReadSnapshot.MAX_METADATA_BYTES,
                    ExternalPaimonReadSnapshot.MAX_MEMBERS, MAX_MANIFEST_ENTRIES,
                    ExternalPaimonReadSnapshot.MAX_MEMBERS, 1024 * 1024);
            var selected = PaimonManifestClosure.externalAppend(table, bound.snapshot(), limits,
                    () -> budget.check(splits.size()), (entry, file) -> {
                        budget.check(splits.size() + 1L);
                        splits.add(split(source, binding, entry, file, inventory.get(entry.uri())));
                    });
            var expected = java.util.stream.Stream.concat(
                    original.metadata().stream().skip(1), original.data().stream())
                    .map(MetadataReceipt::uri).collect(Collectors.toSet());
            if (!expected.equals(selected.objects().stream().map(item -> item.uri()).collect(Collectors.toSet()))
                    || !selected.dataFiles().keySet().equals(inventory.keySet())
                    || !Long.valueOf(splits.stream().mapToLong(ConnectorSplit::estimatedScanRows)
                            .reduce(0L, Math::addExact)).equals(bound.snapshot().totalRecordCount())) {
                throw new IOException("External Paimon SDK selection differs from its signed membership");
            }
            return new FrozenRead(bound.selection(), splits);
        }
    }

    private static Split split(ExternalPaimonReadSnapshot source, CatalogExecutionBinding catalog,
            PaimonManifestClosure.DataFile entry, DataFileMeta file, MetadataReceipt receipt) {
        if (receipt == null || file.fileSize() != receipt.revision().sizeBytes() || file.rowCount() <= 0
                || !"parquet".equalsIgnoreCase(file.fileFormat()) || file.schemaId() != 0
                || entry.alignedObjects().size() != 1 || !file.extraFiles().isEmpty()
                || entry.partition().getFieldCount() != 0 || file.firstRowId() != null) {
            throw new IllegalArgumentException("External Paimon DATA differs from its signed Parquet receipt");
        }
        var physical = new PaimonPhysicalFile(entry.uri(), file.fileFormat(), file.fileSize(), file.rowCount(), 0);
        var level = new PaimonLsmLevel(file.level(), List.of(new PaimonLsmFile(physical,
                file.minSequenceNumber(), file.maxSequenceNumber(), null, List.of(), List.of())), file.rowCount());
        var original = source.inventory();
        var split = new PaimonSplit(original.table().toString(), PaimonSplit.NO_SDK_READER, file.rowCount(),
                entry.bucket(), List.of(), "DEDUPLICATE", "NONE", original.snapshot(), 0, 0, "APPEND",
                List.of(level), false, false, Map.of(), false, Map.of(), List.of(), List.of(), physical,
                new PaimonMergePolicy(false, false)).toDataSplit().toBuilder().setCatalog(catalog).build();
        var typed = ExactSourceReadContract.attachPaimon(split, receipt.revision(), original.tableRoot());
        var marker = ExternalPaimonReadRegistration.newBuilder().setExternalRoot(original.externalRoot())
                .setRegistrationId(original.registrationId())
                .setRegistrationSha256(ByteString.copyFrom(HexFormat.of().parseHex(original.registrationSha256())))
                .setClosureSha256(ByteString.copyFrom(HexFormat.of().parseHex(source.closureSha256()))).build();
        return new Split(ExactSourceReadContract.sealExternalPaimon(typed, marker));
    }
}
