package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.fs.Path;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntrySerializer;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.connector.paimon.scan.PaimonReadSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.v2.PaimonFilesReadContext.PartitionIndex;
import org.pangrova.protocol.v2.PinnedMetadataObject;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Qualifies the index relation against the active SDK files. Native computes every cardinality. */
final class PaimonPartitionDeletionIndex {
    private record FileKey(BinaryRow partition, int bucket, String file) {}

    record Admission(ConnectorSession session, PaimonSplitRegistry registry) {
        ConnectorQueryAuthority requireOwner() {
            var owner = PaimonSplitRegistry.authority(session);
            registry.requireActiveQuery(owner);
            return owner;
        }
    }

    private final ConnectorQueryAuthority owner;
    private final Map<FileKey, Long> active = new HashMap<>();
    private int entries;
    private int ranges;

    private PaimonPartitionDeletionIndex(Collection<PaimonManifestSourceEntry> files,
            ConnectorQueryAuthority owner) throws IOException {
        this.owner = owner;
        long bytes = 0;
        for (var file : files) {
            if (file.kind() != FileKind.ADD) continue;
            checkProgress();
            bytes = Math.addExact(bytes, (long) file.partition().getSizeInBytes()
                    + file.fileName().getBytes(StandardCharsets.UTF_8).length);
            if (active.size() >= PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS
                    || bytes > PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES) {
                throw new IOException("Paimon partition data identity budget exceeded");
            }
            var key = new FileKey(file.partition(), file.bucket(), file.fileName());
            if (active.putIfAbsent(key, file.rowCount()) != null) {
                throw new IOException("Ambiguous active file for Paimon partition index");
            }
        }
    }

    static Optional<PartitionIndex> select(FileStoreTable table, Snapshot snapshot, PinnedMetadataObject receipt,
            Collection<PaimonManifestSourceEntry> files, Admission admission) throws IOException {
        var schema = table.schemaManager().schema(snapshot.schemaId());
        if (schema.id() != snapshot.schemaId()) throw new IOException("Paimon index schema identity changed");
        var options = new CoreOptions(Options.fromMap(schema.options()));
        if (options.deletionVectorsEnabled() != table.coreOptions().deletionVectorsEnabled()) {
            throw new IOException("Paimon deletion-vector mode differs from the retained schema");
        }
        if (!options.deletionVectorsEnabled()) return Optional.empty();
        if (!options.partitionDefaultName().equals(table.coreOptions().partitionDefaultName())) {
            throw new IOException("Paimon partition naming differs from the retained schema");
        }
        var owner = admission.requireOwner();
        try (var permit = owner.enterOperation()) {
            return Optional.of(selectAuthorized(table, snapshot, receipt, files, owner));
        }
    }

    static PinnedMetadataObject reopen(FileStoreTable table, PaimonFilesTableHandle.Manifest manifest,
            Path path, Admission admission) throws IOException {
        try (var permit = admission.requireOwner().enterOperation()) {
            var snapshot = PaimonReadSchema.readSnapshot(table, manifest.snapshotId());
            var context = manifest.context();
            if (!path.getName().equals(snapshot.indexManifest())
                    || snapshot.schemaId() != context.getPartitionIndex().getSnapshotSchemaId()) {
                throw new IOException("Pinned Paimon partition index changed");
            }
            var schema = SchemaManager.tryFromPath(table.fileIO(),
                    table.schemaManager().toSchemaPath(snapshot.schemaId()));
            var options = new CoreOptions(Options.fromMap(schema.options()));
            String original = PaimonFilesReadBinder.schemaDeclaration(schema, options.partitionDefaultName());
            if (schema.id() != snapshot.schemaId() || !options.deletionVectorsEnabled()
                    || context.getSchemasList().stream().noneMatch(item -> item.getSchemaId() == schema.id()
                    && item.getSchemaJson().equals(original))) {
                throw new IOException("Original Paimon partition index schema changed");
            }
            return PaimonFilesReadBinder.pin(table, path);
        }
    }

    private static PartitionIndex selectAuthorized(FileStoreTable table, Snapshot snapshot,
            PinnedMetadataObject receipt, Collection<PaimonManifestSourceEntry> files,
            ConnectorQueryAuthority owner) throws IOException {
        var name = snapshot.indexManifest();
        if (name == null || !name.matches("index-manifest-[a-zA-Z0-9_-]+")) {
            throw new IOException("Unexpected Paimon partition index manifest name");
        }
        var snapshotPath = table.snapshotManager().snapshotPath(snapshot.id());
        var expected = new Path(new Path(table.location(), "snapshot"), "snapshot-" + snapshot.id());
        if (!expected.equals(snapshotPath) || !receipt.getUri().equals(expected.toString())) {
            throw new IOException("Paimon partition index requires its original main-branch snapshot");
        }
        var source = PaimonReadSchema.readSnapshot(table, snapshot.id());
        if (snapshot.uuid() == null || snapshot.uuid().isBlank() || !snapshot.uuid().equals(source.uuid())
                || source.schemaId() != snapshot.schemaId()
                || !name.equals(source.indexManifest())
                || !Objects.equals(source.baseManifestList(), snapshot.baseManifestList())
                || !Objects.equals(source.deltaManifestList(), snapshot.deltaManifestList())) {
            throw new IOException("Paimon partition index differs from the original snapshot");
        }
        var index = inspect(table, snapshot, files, owner);
        if (!receipt.equals(PaimonFilesReadBinder.pin(table, snapshotPath))) {
            throw new IOException("Paimon partition snapshot changed during binding");
        }
        return index;
    }

    static PartitionIndex accepted(PaimonRetainedSchema.Bound bound, Snapshot snapshot,
            Collection<PaimonManifestSourceEntry> files, ConnectorQueryAuthority owner) throws IOException {
        if (!(bound.table().fileIO() instanceof PaimonSharedObjectFileIO)
                || bound.schema().id() != snapshot.schemaId() || !bound.table().coreOptions().deletionVectorsEnabled()
                || snapshot.indexManifest() == null
                || !snapshot.indexManifest().matches("index-manifest-[a-zA-Z0-9_-]+")) {
            throw new IOException("Paimon partition index requires its selected accepted SDK schema");
        }
        return inspect(bound.table(), snapshot, files, owner);
    }

    private static PartitionIndex inspect(FileStoreTable table, Snapshot snapshot,
            Collection<PaimonManifestSourceEntry> files, ConnectorQueryAuthority owner) throws IOException {
        var name = snapshot.indexManifest();
        var manifest = table.store().indexManifestFileFactory().create();
        var path = manifest.indexManifestFilePath(name);
        if (!path.equals(new Path(new Path(table.location(), "manifest"), name))) {
            throw new IOException("Paimon partition index is outside the original manifest directory");
        }
        var selected = PaimonFilesReadBinder.pin(table, path);
        var inventory = new PaimonPartitionDeletionIndex(files, owner);
        var serializer = new IndexManifestEntrySerializer();
        try (var rows = manifest.createIterator(path, selected.getLength())) {
            while (rows.hasNext()) {
                inventory.checkProgress();
                if (++inventory.entries > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) {
                    throw new IOException("Paimon partition index entry budget exceeded");
                }
                var row = rows.next();
                // The original index row includes the version at ordinal zero.
                if (!row.isNullAt(8) && row.getArray(8).size()
                        > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS - inventory.ranges) {
                    throw new IOException("Paimon partition deletion range budget exceeded");
                }
                var entry = serializer.fromRow(row);
                var index = entry.indexFile();
                if (!DeletionVectorsIndexFile.DELETION_VECTORS_INDEX.equals(index.indexType())) continue;
                if (entry.kind() != FileKind.ADD || index.fileSize() <= 0 || index.externalPath() != null
                        || index.globalIndexMeta() != null) {
                    throw new IOException("Invalid original Paimon deletion index");
                }
                var vectors = index.dvRanges();
                if (vectors == null) continue;
                if (vectors.size() != row.getArray(8).size()) {
                    throw new IOException("Duplicate Paimon deletion-vector record");
                }
                for (var vector : vectors.values()) {
                    inventory.requireVector(entry.partition(), entry.bucket(), index.fileSize(), vector);
                }
            }
        } catch (RuntimeException | IOException failure) {
            throw failure;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted closing Paimon partition index", interrupted);
        } catch (Exception failure) {
            throw new IOException("Cannot close Paimon partition index", failure);
        }
        if (!selected.equals(PaimonFilesReadBinder.pin(table, path))) {
            throw new IOException("Paimon partition index changed during binding");
        }
        inventory.checkProgress();
        return PartitionIndex.newBuilder().setManifest(selected).setSnapshotSchemaId(snapshot.schemaId())
                .setEntryCount(inventory.entries).setRangeCount(inventory.ranges).build();
    }

    private void requireVector(BinaryRow partition, int bucket, long bytes,
            org.apache.paimon.index.DeletionVectorMeta vector) throws IOException {
        checkProgress();
        Long rows = active.remove(new FileKey(partition, bucket, vector.dataFileName()));
        if (++ranges > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS
                || rows == null || rows < 0 || vector.offset() < 0 || vector.length() < 4
                || vector.length() > bytes - vector.offset()
                || (vector.cardinality() != null && (vector.cardinality() < 0 || vector.cardinality() > rows))) {
            throw new IOException("Paimon deletion vector does not match a unique active data file");
        }
    }

    private void checkProgress() throws IOException {
        if (owner.isClosed()) throw new IOException("Paimon partition index query has closed");
        if (Thread.currentThread().isInterrupted()) throw new IOException("Paimon partition index read interrupted");
    }
}
