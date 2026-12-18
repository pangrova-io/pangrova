package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.GenericManifestFile;
import org.apache.iceberg.GenericPartitionFieldSummary;
import org.apache.iceberg.InternalData;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.InputFile;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;

/** Private v2 Parquet read closure; not a catalog publication, retention acquisition or GC proof. */
final class IcebergRetainedSnapshotClosure {
    private static final int FORMAT_VERSION = 2;
    private static final long MAX_METADATA_BYTES = 64L * 1024 * 1024;

    private IcebergRetainedSnapshotClosure() {}

    /** Selected by the existing authoritative catalog/retention owner, never by a current-object lookup here. */
    static final class Selection {
        private final String tableUuid;
        private final String tableLocation;
        private final String metadataUri;
        private final long snapshotId;
        private final long sequenceNumber;

        Selection(String tableUuid, String tableLocation, String metadataUri, long snapshotId, long sequenceNumber) {
            if (Objects.requireNonNull(tableUuid).isBlank() || Objects.requireNonNull(tableLocation).isBlank()
                    || Objects.requireNonNull(metadataUri).isBlank() || sequenceNumber < 0) {
                throw new IllegalArgumentException("Incomplete retained Iceberg snapshot authority");
            }
            this.tableUuid = tableUuid;
            this.tableLocation = tableLocation;
            this.metadataUri = metadataUri;
            this.snapshotId = snapshotId;
            this.sequenceNumber = sequenceNumber;
        }

        String tableUuid() { return tableUuid; }
        String tableLocation() { return tableLocation; }
        String metadataUri() { return metadataUri; }
        long snapshotId() { return snapshotId; }
        long sequenceNumber() { return sequenceNumber; }
    }

    static final class Evidence {
        private final Selection selection;
        private final long manifests;
        private final long dataFiles;
        private final long deleteFiles;
        private final long dataBytes;
        private final long deleteBytes;

        private Evidence(Selection selection, Totals totals) {
            this.selection = selection;
            manifests = totals.manifests;
            dataFiles = totals.dataFiles;
            deleteFiles = totals.deleteFiles;
            dataBytes = totals.dataBytes;
            deleteBytes = totals.deleteBytes;
        }

        Selection selection() { return selection; }
        long manifests() { return manifests; }
        long dataFiles() { return dataFiles; }
        long deleteFiles() { return deleteFiles; }
        long dataBytes() { return dataBytes; }
        long deleteBytes() { return deleteBytes; }
    }

    /**
     * Reparse metadata from its admitted exact physical version, stream the selected snapshot's
     * manifest list and each live data/delete manifest, and verify the exact physical leaf versions.
     * No partially traversed closure is returned. The caller retains the FileIO owner.
     */
    static Evidence verify(Selection expected, IcebergOriginalFileIO io) throws IOException {
        return verify(expected, io, ignored -> {}, ignored -> {});
    }

    /** A bounded external read-only roster must contain exactly the objects named by the selected snapshot. */
    static Evidence verifyExactRoster(Selection expected, IcebergRetainedFileIO io, Set<String> originalUris)
            throws IOException {
        var remaining = new HashSet<>(Set.copyOf(originalUris));
        var evidence = verify(expected, io, member -> {
            if (!remaining.remove(member.uri())) {
                throw new IllegalArgumentException("Unexpected or duplicate member in external Iceberg read roster");
            }
        }, ignored -> {});
        if (!remaining.isEmpty()) {
            throw new IllegalArgumentException("External Iceberg read roster includes unreferenced members");
        }
        return evidence;
    }

    /** The same SDK traversal, with bounded caller-owned logical selection and live-leaf evidence. */
    static Evidence verify(Selection expected, IcebergOriginalFileIO io,
            Consumer<Required> selected, Consumer<Required> leaves) throws IOException {
        return verify(expected, io, selected, leaves, ignored -> {});
    }

    /** Internal format traversal also reports complete live SDK content descriptors to the caller. */
    static Evidence verify(Selection expected, IcebergOriginalFileIO io,
            Consumer<Required> selected, Consumer<Required> leaves, Consumer<ContentFile<?>> content)
            throws IOException {
        Objects.requireNonNull(expected);
        Objects.requireNonNull(io);
        var metadataFile = metadataInput(io.newInputFile(expected.metadataUri()));
        selected.accept(new Required(expected.metadataUri(), metadataFile.getLength()));
        var metadata = IcebergPublicationMetadata.read(metadataFile);
        if (metadata.formatVersion() != FORMAT_VERSION
                || !expected.tableUuid().equals(metadata.uuid())
                || !expected.tableLocation().equals(metadata.location())
                || !expected.metadataUri().equals(metadata.metadataFileLocation())) {
            throw new IllegalStateException("Retained Iceberg table incarnation or format differs");
        }
        Snapshot snapshot = metadata.snapshot(expected.snapshotId());
        if (snapshot == null || snapshot.sequenceNumber() != expected.sequenceNumber()
                || snapshot.manifestListLocation() == null || snapshot.keyId() != null) {
            throw new IllegalStateException("Retained Iceberg snapshot is unavailable or unsupported");
        }

        var list = metadataInput(io.newInputFile(snapshot.manifestListLocation()));
        selected.accept(new Required(snapshot.manifestListLocation(), list.getLength()));
        // The SDK exposes container metadata through the Avro reader. This
        // opens only the header and closes it before traversing live entries.
        try (var header = Avro.read(list).project(ManifestFile.schema()).build()) {
            requireHeader(header.getMetadata(), snapshot);
        }
        // Same SDK reader and typed schema used by ManifestLists, but stream
        // directly instead of materializing the complete list.
        var totals = new Totals();
        var visited = new HashSet<String>();
        try (CloseableIterable<ManifestFile> manifests = InternalData.read(FileFormat.AVRO, list)
                .setRootType(GenericManifestFile.class)
                .setCustomType(ManifestFile.PARTITION_SUMMARIES_ELEMENT_ID, GenericPartitionFieldSummary.class)
                .project(ManifestFile.schema()).reuseContainers().build()) {
            for (var manifest : manifests) {
                requireManifest(manifest, snapshot, metadata.specsById());
                if (!visited.add(manifest.path())) {
                    throw new IllegalStateException("Duplicate Iceberg manifest in retained snapshot");
                }
                metadataInput(io.newInputFile(manifest.path(), manifest.length()));
                selected.accept(new Required(manifest.path(), manifest.length()));
                verifyManifest(io, metadata.specsById(), manifest, totals, selected, leaves, content);
                totals.manifests++;
            }
        }
        return new Evidence(expected, totals);
    }

    private static InputFile metadataInput(InputFile file) {
        // The Iceberg SDK itself owns metadata decoding buffers. Bound admitted
        // metadata object bytes independently from arbitrarily large data files.
        long length = file.getLength();
        if (length <= 0 || length > MAX_METADATA_BYTES) {
            throw new IllegalStateException("Retained Iceberg metadata size is unsupported");
        }
        return file;
    }

    private static void requireHeader(Map<String, String> header, Snapshot snapshot) {
        if (!Integer.toString(FORMAT_VERSION).equals(header.get("format-version"))
                || !Long.toString(snapshot.snapshotId()).equals(header.get("snapshot-id"))
                || !String.valueOf(snapshot.parentId()).equals(header.get("parent-snapshot-id"))
                || !Long.toString(snapshot.sequenceNumber()).equals(header.get("sequence-number"))) {
            throw new IllegalStateException("Retained Iceberg manifest-list header differs from selected snapshot");
        }
    }

    private static void requireManifest(ManifestFile manifest, Snapshot snapshot, Map<Integer, PartitionSpec> specs) {
        if (manifest.snapshotId() == null || manifest.sequenceNumber() < 0
                || manifest.sequenceNumber() > snapshot.sequenceNumber()
                || manifest.minSequenceNumber() < 0 || manifest.minSequenceNumber() > manifest.sequenceNumber()
                || !specs.containsKey(manifest.partitionSpecId()) || hasKeyMetadata(manifest.keyMetadata())
                || manifest.addedFilesCount() == null || manifest.addedFilesCount() < 0
                || manifest.existingFilesCount() == null || manifest.existingFilesCount() < 0) {
            throw new IllegalStateException("Retained Iceberg manifest identity or live count is unsupported");
        }
    }

    private static void verifyManifest(IcebergOriginalFileIO io, Map<Integer, PartitionSpec> specs,
            ManifestFile manifest, Totals totals, Consumer<Required> selected,
            Consumer<Required> leaves, Consumer<ContentFile<?>> content) throws IOException {
        IcebergManifestCompatibility.requireManifest(specs, manifest);
        boolean data = manifest.content() == ManifestContent.DATA;
        long visited = 0;
        try (var files = data ? ManifestFiles.read(manifest, io, specs)
                : ManifestFiles.readDeleteManifest(manifest, io, specs)) {
            for (var file : files) {
                verifyLeaf(io, manifest, file, data);
                var required = new Required(file.location(), file.fileSizeInBytes());
                selected.accept(required);
                leaves.accept(required);
                content.accept(file);
                totals.add(file, data);
                visited++;
            }
        }
        long expected = (long) manifest.addedFilesCount() + manifest.existingFilesCount();
        if (visited != expected) throw new IllegalStateException("Retained Iceberg manifest live-file count differs");
    }

    private static void verifyLeaf(IcebergOriginalFileIO io, ManifestFile manifest, ContentFile<?> file, boolean data) {
        if (file.specId() != manifest.partitionSpecId() || file.fileSizeInBytes() <= 0 || file.recordCount() < 0
                || file.format() != FileFormat.PARQUET || hasKeyMetadata(file.keyMetadata())) {
            throw new IllegalStateException("Retained Iceberg content file is outside qualified v2 Parquet scope");
        }
        if (data) {
            if (file.content() != FileContent.DATA) throw new IllegalStateException("Unexpected data manifest content");
        } else if (!(file instanceof DeleteFile delete)
                || (delete.content() != FileContent.POSITION_DELETES
                        && delete.content() != FileContent.EQUALITY_DELETES)
                || delete.contentOffset() != null || delete.contentSizeInBytes() != null) {
            throw new IllegalStateException("Unexpected v2 Iceberg delete manifest content");
        }

        if (!io.newInputFile(file.location(), file.fileSizeInBytes()).exists()) {
            throw new IllegalStateException("Retained Iceberg content version is unavailable");
        }
    }

    private static boolean hasKeyMetadata(ByteBuffer key) {
        return key != null && key.hasRemaining();
    }

    private static final class Totals {
        private long manifests;
        private long dataFiles;
        private long deleteFiles;
        private long dataBytes;
        private long deleteBytes;

        private void add(ContentFile<?> file, boolean data) {
            if (data) {
                dataFiles = Math.addExact(dataFiles, 1);
                dataBytes = Math.addExact(dataBytes, file.fileSizeInBytes());
            } else {
                deleteFiles = Math.addExact(deleteFiles, 1);
                deleteBytes = Math.addExact(deleteBytes, file.fileSizeInBytes());
            }
        }
    }
}
