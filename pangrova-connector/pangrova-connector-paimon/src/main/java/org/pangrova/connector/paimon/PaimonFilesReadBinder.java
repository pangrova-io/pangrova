package org.pangrova.connector.paimon;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;

import com.google.protobuf.ByteString;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.fs.Path;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.connector.paimon.scan.PaimonReadSchema;
import org.pangrova.protocol.v2.PaimonFilesReadContext;
import org.pangrova.protocol.v2.PinnedMetadataObject;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.OptionalLong;
import java.util.TreeSet;

/** SDK metadata planning only; all twenty result values are read and projected by Native. */
final class PaimonFilesReadBinder {
    private PaimonFilesReadBinder() {}

    static ConnectorReadSelection bind(Catalog catalog, PaimonFilesTableHandle selector,
            PaimonPartitionDeletionIndex.Admission admission) {
        if (selector.bound()) {
            var binding = declaration(selector);
            validate(catalog, binding, admission);
            return binding;
        }
        FileStoreTable table = load(catalog, selector);
        if (selector.partitionEntries()) PaimonPartitionReadBinder.requireSupported(catalog, table, selector);
        try {
            var version = selector.baseTable().snapshotId();
            var snapshot = version.isPresent() ? PaimonReadSchema.readSnapshot(table, version.orElseThrow())
                    : table.latestSnapshot().orElse(null);
            if (snapshot == null) {
                var empty = PinnedMetadataObject.getDefaultInstance();
                return declaration(new PaimonFilesTableHandle(selector.baseTable(), List.of(),
                        identity(table, List.of(), empty, selector.partitionEntries()), table.uuid(), 0, empty,
                        selector.partitionEntries()));
            }
            var sources = new ArrayList<ManifestFileMeta>();
            if (snapshot.baseManifestList() != null) {
                sources.addAll(table.manifestListReader().read(snapshot.baseManifestList()));
            }
            sources.addAll(table.manifestListReader().read(snapshot.deltaManifestList()));
            var active = FileEntry.mergeEntries(entries(table, sources));
            return declaration(freeze(table, selector, snapshot, sources, active, admission));
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot pin Paimon file metadata", failure);
        }
    }

    private static PaimonFilesTableHandle freeze(FileStoreTable table, PaimonFilesTableHandle selector,
            Snapshot selectedSnapshot, List<ManifestFileMeta> sources,
            java.util.Collection<PaimonManifestSourceEntry> active,
            PaimonPartitionDeletionIndex.Admission admission) throws IOException {
        long snapshotId = selectedSnapshot.id();
        var snapshot = pin(table, table.snapshotManager().snapshotPath(snapshotId));
        Map<String, List<PaimonManifestSourceEntry>> groups = new LinkedHashMap<>();
        var bucketCounts = new HashMap<org.apache.paimon.data.BinaryRow, Integer>();
        for (var source : active) {
            if (source.kind() != FileKind.ADD) continue;
            if (selector.partitionEntries()) {
                var previous = bucketCounts.putIfAbsent(source.partition(), source.entry().totalBuckets());
                if (previous != null && previous != source.entry().totalBuckets()) {
                    throw new IllegalArgumentException("Paimon partition spans different bucket counts");
                }
            }
            groups.computeIfAbsent(source.manifestName(), ignored -> new ArrayList<>()).add(source);
        }
        String defaultName = selector.partitionEntries() ? table.coreOptions().partitionDefaultName() : null;
        // An ALTER can advance the live schema without writing another snapshot.
        // Only an explicit historical selector reads with the snapshot's original fields.
        long readSchemaId = selector.baseTable().snapshotId().isPresent()
                ? selectedSnapshot.schemaId() : table.schema().id();
        // Each independent Native manifest needs only its selected file schemas and the read schema.
        // Cache each declaration once rather than copying the entire schema inventory into every split.
        Map<Long, PaimonFilesReadContext.Schema> schemaDeclarations = new HashMap<>();
        var manifests = new ArrayList<PaimonFilesTableHandle.Manifest>();
        for (var source : sources) {
            var selected = groups.remove(source.fileName());
            if (selected == null) continue;
            var context = PaimonFilesReadContext.newBuilder().setSnapshot(snapshot).setReadSchemaId(readSchemaId);
            var requiredSchemas = new TreeSet<Long>();
            requiredSchemas.add(readSchemaId);
            for (var file : selected) {
                requiredSchemas.add(file.entry().file().schemaId());
                String uri = file.entry().file().externalPath().orElseGet(() ->
                        table.store().pathFactory().bucketPath(file.partition(), file.bucket())
                                + "/" + file.fileName());
                context.addFiles(PaimonFilesReadContext.FileSelection.newBuilder()
                        .setIdentifierSha256(ByteString.copyFrom(PaimonFileIdentifier.digest(file)))
                        .setFileUri(uri));
            }
            for (long id : requiredSchemas) {
                context.addSchemas(schemaDeclarations.computeIfAbsent(id, schemaId ->
                        PaimonFilesReadContext.Schema.newBuilder().setSchemaId(schemaId)
                                .setSchemaJson(schemaDeclaration(table.schemaManager().schema(schemaId), defaultName))
                                .build()));
            }
            var object = pin(table, table.store().pathFactory().toManifestFilePath(source.fileName()));
            manifests.add(new PaimonFilesTableHandle.Manifest(object.getUri(), object.getLength(),
                    HexFormat.of().formatHex(object.getSha256().toByteArray()), snapshotId, context.build()));
        }
        if (selector.partitionEntries() && selectedSnapshot.indexManifest() != null) {
            var index = PaimonPartitionDeletionIndex.select(table, selectedSnapshot, snapshot, active, admission);
            if (index.isPresent()) {
                var proof = index.orElseThrow();
                var context = PaimonFilesReadContext.newBuilder().setSnapshot(snapshot)
                        .setReadSchemaId(readSchemaId).setPartitionIndex(proof);
                for (long id : new TreeSet<>(List.of(readSchemaId, selectedSnapshot.schemaId()))) {
                    context.addSchemas(schemaDeclarations.computeIfAbsent(id, schemaId ->
                            PaimonFilesReadContext.Schema.newBuilder().setSchemaId(schemaId)
                                    .setSchemaJson(schemaDeclaration(
                                            table.schemaManager().schema(schemaId), defaultName))
                                    .build()));
                }
                var object = proof.getManifest();
                manifests.add(new PaimonFilesTableHandle.Manifest(object.getUri(), object.getLength(),
                        HexFormat.of().formatHex(object.getSha256().toByteArray()), snapshotId, context.build()));
            }
        }
        return new PaimonFilesTableHandle(selector.baseTable(), manifests,
                identity(table, manifests, snapshot, selector.partitionEntries()), table.uuid(), snapshotId, snapshot,
                selector.partitionEntries());
    }

    static String schemaDeclaration(TableSchema schema, String partitionDefaultName) {
        // Physical declarations are control metadata; catalog/table options are not task payload.
        var declaration = new LinkedHashMap<String, Object>();
        if (partitionDefaultName != null) declaration.put("partitionDefaultName", partitionDefaultName);
        declaration.put("id", schema.id());
        declaration.put("fields", schema.fields().stream()
                .map(field -> new DataField(field.id(), field.name(), field.type())).toList());
        declaration.put("partitionKeys", schema.partitionKeys());
        declaration.put("primaryKeys", schema.primaryKeys());
        return JsonSerdeUtil.toJson(declaration);
    }

    static Iterable<PaimonManifestSourceEntry> entries(FileStoreTable table, List<ManifestFileMeta> sources) {
        return () -> new Iterator<>() {
            private final Iterator<ManifestFileMeta> manifests = sources.iterator();
            private Iterator<ManifestEntry> current = List.<ManifestEntry>of().iterator();
            private String name;
            @Override public boolean hasNext() {
                while (!current.hasNext() && manifests.hasNext()) {
                    name = manifests.next().fileName();
                    if (name.contains("/") || name.contains("\\") || name.equals("..")) {
                        throw new IllegalArgumentException("Invalid Paimon manifest object name");
                    }
                    current = table.manifestFileReader().read(name).iterator();
                }
                return current.hasNext();
            }
            @Override public PaimonManifestSourceEntry next() {
                if (!hasNext()) throw new NoSuchElementException();
                return new PaimonManifestSourceEntry(current.next(), name);
            }
        };
    }

    static void validate(Catalog catalog, ConnectorReadSelection binding,
            PaimonPartitionDeletionIndex.Admission admission) {
        var handle = (PaimonFilesTableHandle) binding.handle();
        var table = load(catalog, handle);
        if (!table.uuid().equals(handle.tableUuid())) {
            throw new IllegalStateException("Paimon file source incarnation changed");
        }
        try {
            var snapshot = handle.snapshotId() == 0 ? PinnedMetadataObject.getDefaultInstance()
                    : pin(table, table.snapshotManager().snapshotPath(handle.snapshotId()));
            if (!snapshot.equals(handle.snapshot())) throw new IllegalStateException("Pinned Paimon snapshot changed");
            for (var manifest : handle.manifests()) {
                if (manifest.snapshotId() != handle.snapshotId()
                        || !manifest.context().getSnapshot().equals(snapshot)) {
                    throw new IllegalStateException("Pinned Paimon snapshot changed");
                }
                var path = table.store().pathFactory().toManifestFilePath(new Path(manifest.uri()).getName());
                if (!path.toString().equals(manifest.uri())) {
                    throw new IllegalStateException("Pinned Paimon manifest changed");
                }
                var object = manifest.context().hasPartitionIndex()
                        ? PaimonPartitionDeletionIndex.reopen(table, manifest, path, admission) : pin(table, path);
                if (object.getLength() != manifest.length() || !object.getSha256()
                        .equals(ByteString.copyFrom(HexFormat.of().parseHex(manifest.sha256())))) {
                    throw new IllegalStateException("Pinned Paimon manifest changed");
                }
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Pinned Paimon file source is unavailable", failure);
        }
        String identity = identity(table, handle.manifests(), handle.snapshot(), handle.partitionEntries());
        if (!identity.equals(binding.sourceIdentity())) {
            throw new IllegalStateException("Paimon file source incarnation changed");
        }
    }

    static PinnedMetadataObject pin(FileStoreTable table, Path path) throws IOException {
        long length = table.fileIO().getFileStatus(path).getLen();
        return PinnedMetadataObject.newBuilder().setUri(path.toString()).setLength(length)
                .setSha256(ByteString.copyFrom(HexFormat.of().parseHex(
                        PaimonSystemReadBinder.checksum(table, path, length)))).build();
    }

    private static FileStoreTable load(Catalog catalog, PaimonFilesTableHandle handle) {
        return PaimonMetadataBase.requireCurrent(catalog, handle.baseTable(), false);
    }

    private static String identity(FileStoreTable table, List<PaimonFilesTableHandle.Manifest> manifests,
            PinnedMetadataObject snapshot, boolean partitionEntries) {
        String identity = PaimonFilesEvidence.identity(table.uuid(), table.location().toString(), manifests, snapshot);
        return partitionEntries ? org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                "pangrova-paimon-partition-entries-v1\0" + identity) : identity;
    }

    private static ConnectorReadSelection declaration(PaimonFilesTableHandle handle) {
        var columns = handle.typedColumns();
        var schema = new ConnectorTableReadMetadata(new ConnectorTableMetadata(
                new SchemaTableName(handle.baseTable().schemaName(), handle.tableName()),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of()),
                TableDeclarationEvidence.EXACT);
        long count = handle.manifests().stream().anyMatch(source -> source.context().hasPartitionIndex())
                ? -1 : handle.manifests().stream().mapToLong(source -> source.context().getFilesCount()).sum();
        return new ConnectorReadSelection(handle, schema, new TableStatistics(count, -1, -1, Map.of()),
                handle.snapshotId() == 0 ? ReadSnapshotState.EMPTY
                        : ReadSnapshotState.SNAPSHOT,
                handle.snapshotId() == 0 ? OptionalLong.empty() : OptionalLong.of(handle.snapshotId()),
                handle.sourceIdentity(), java.util.Optional.empty(), java.util.Optional.empty(),
                java.util.Optional.empty());
    }
}
