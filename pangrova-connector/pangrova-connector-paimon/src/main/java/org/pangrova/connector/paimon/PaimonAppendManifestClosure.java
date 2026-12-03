package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestFileMetaSerializer;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.ObjectsFile;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Dependency inventory for plain append-only Paimon 2.1.1 snapshot v3. Decodes actual metadata rows, never
 * lists a warehouse or reads row payloads. A traversal by itself does NOT authenticate the FileIO's versions.
 * The caller must supply the previously admitted FileIO; the public object route must not install a current-key one.
 */
final class PaimonAppendManifestClosure {
    record Budget(long metadataBytes, int metadataOpens, int records, int uniqueObjects, long pathBytes) {
        private static final long MAX_METADATA_BYTES = 256L * 1024 * 1024;
        private static final int MAX_OPENS = 32768;
        private static final int MAX_RECORDS = 1048576;
        static final int MAX_OBJECTS = PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS;
        static final long MAX_PATH_BYTES = PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES;

        static Budget maximum() {
            return new Budget(MAX_METADATA_BYTES, MAX_OPENS, MAX_RECORDS, MAX_OBJECTS, MAX_PATH_BYTES);
        }

        Budget {
            if (metadataBytes < 1 || metadataBytes > MAX_METADATA_BYTES
                    || metadataOpens < 1 || metadataOpens > MAX_OPENS
                    || records < 1 || records > MAX_RECORDS || uniqueObjects < 1 || uniqueObjects > MAX_OBJECTS
                    || pathBytes < 1 || pathBytes > MAX_PATH_BYTES) {
                throw new IllegalArgumentException("Unqualified Paimon manifest traversal budget");
            }
        }
    }

    private final FileStoreTable table;
    private final FileIO reader;
    private final FileStorePathFactory paths;
    private final Budget budget;
    private final Runnable checkpoint;
    private final TreeMap<String, CatalogObjectMembership.Required> selected =
            new TreeMap<>(PaimonAppendManifestClosure::utf8Order);
    private final TreeMap<String, DataFile> dataFiles = new TreeMap<>(PaimonAppendManifestClosure::utf8Order);
    private long pathBytes;
    private long encoded;
    private int opens;
    private int records;

    private PaimonAppendManifestClosure(FileStoreTable table, FileIO reader, Budget budget, Runnable checkpoint) {
        this.table = Objects.requireNonNull(table);
        this.reader = Objects.requireNonNull(reader);
        this.budget = Objects.requireNonNull(budget);
        this.checkpoint = Objects.requireNonNull(checkpoint);
        this.paths = table.store().pathFactory();
        if (table.fileIO() != reader || !table.location().equals(paths.root())) throw unsupported();
    }

    /** Returns a sorted unique complete selection only after the whole traversal succeeded, never a partial result. */
    static Iterator<CatalogObjectMembership.Required> inspect(FileStoreTable table, Snapshot s, FileIO reader,
            Budget budget) throws IOException {
        return inspectSelection(table, s, reader, budget).objects().iterator();
    }

    /** The primary data-file subset comes from SDK manifest entries, not filename conventions. */
    record DataFile(String uri, long bytes, long rows, long schemaId, BinaryRow partition) {}

    record Selection(List<CatalogObjectMembership.Required> objects, Map<String, DataFile> dataFiles) {
        Selection {
            objects = List.copyOf(objects);
            dataFiles = Map.copyOf(dataFiles);
        }
    }

    static Selection inspectSelection(FileStoreTable table, Snapshot s, FileIO reader, Budget budget)
            throws IOException {
        return inspectSelection(table, s, reader, budget, () -> {});
    }

    static Selection inspectSelection(FileStoreTable table, Snapshot s, FileIO reader, Budget budget,
            Runnable checkpoint) throws IOException {
        checkpoint.run();
        var walk = new PaimonAppendManifestClosure(table, reader, budget, checkpoint);
        walk.inspect(s);
        checkpoint.run();
        return new Selection(List.copyOf(walk.selected.values()), walk.dataFiles);
    }

    private void inspect(Snapshot s) throws IOException {
        if (s.version() != 3 || s.commitKind() != Snapshot.CommitKind.APPEND || !table.primaryKeys().isEmpty()
                || s.changelogManifestList() != null || s.changelogManifestListSize() != null
                || s.indexManifest() != null || s.statistics() != null
                || table.schema().id() != s.schemaId() || !ordinarySchema(table.rowType())
                || !table.schemaManager().toSchemaPath(s.schemaId()).equals(new FileSystemSchemaManager(
                        reader, table.location(), "main").toSchemaPath(s.schemaId()))) {
            throw unsupported();
        }
        if (!ordinaryStorage(table.coreOptions())) throw unsupported();
        schema(s.schemaId());
        readList(s.baseManifestList(), s.baseManifestListSize());
        readList(s.deltaManifestList(), s.deltaManifestListSize());
    }

    static boolean ordinaryStorage(CoreOptions options) {
        var declarations = options.toMap();
        // The SDK recognizes BYTES-as-BLOB and video fields separately from inline descriptors/views.
        // These routes can depend on other objects/tables not enumerated by this append manifest walk.
        return options.dataFileExternalPaths() == null && CoreOptions.blobField(declarations).isEmpty()
                && options.blobInlineField().isEmpty() && !options.blobAsDescriptor()
                && !declarations.containsKey(CoreOptions.BLOB_DESCRIPTOR_SOURCE_TABLE.key())
                // Removed SDK options are not an ordinary physical schema or a qualified compatibility path.
                && !declarations.containsKey("blob-external-storage-field")
                && !declarations.containsKey("blob-external-storage-path");
    }

    static boolean ordinarySchema(org.apache.paimon.types.RowType rowType) {
        return rowType.getFields().stream().allMatch(f -> switch (f.type().getTypeRoot()) {
            case CHAR, VARCHAR, BOOLEAN, BINARY, VARBINARY, DECIMAL, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT,
                    DOUBLE, DATE, TIME_WITHOUT_TIME_ZONE, TIMESTAMP_WITHOUT_TIME_ZONE,
                    TIMESTAMP_WITH_LOCAL_TIME_ZONE -> true;
            default -> false;
        });
    }

    private void readList(String name, Long bytes) throws IOException {
        name(name);
        if (bytes == null || bytes < 0) throw unsupported();
        Path path = paths.toManifestListPath(name);
        var file = table.store().manifestListFactory().create();
        beforeOpen(file, path, bytes);
        var codec = new ManifestFileMetaSerializer();
        readRows(file, path, bytes, row -> readManifest(codec.fromRow(row)));
    }

    private void readManifest(ManifestFileMeta metadata) throws IOException {
        name(metadata.fileName());
        if (metadata.numDeletedFiles() != 0 || metadata.numAddedFiles() < 0
                || metadata.numAddedFiles() > budget.records() - records) throw unsupported();
        requireCurrentSchema(metadata.schemaId());
        var path = paths.toManifestFilePath(metadata.fileName());
        var file = table.store().manifestFileFactory().create();
        beforeOpen(file, path, metadata.fileSize());
        var codec = new ManifestEntrySerializer();
        long adds = readRows(file, path, metadata.fileSize(), row -> addFile(codec.fromRow(row)));
        if (adds != metadata.numAddedFiles()) throw new IllegalArgumentException("Paimon manifest ADD count differs");
    }

    private long readRows(ObjectsFile<?> file, Path path, long bytes, RowVisitor callback) throws IOException {
        long count = 0;
        checkpoint.run();
        try (var rows = file.createIterator(path, bytes)) {
            while (true) {
                checkpoint.run();
                if (!rows.hasNext()) break;
                record();
                callback.visit(rows.next());
                count++;
            }
        } catch (RuntimeException | IOException failure) {
            throw failure;
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while releasing Paimon manifest input", failure);
        } catch (Exception failure) {
            throw new IOException("Cannot close Paimon manifest input", failure);
        }
        return count;
    }

    @FunctionalInterface private interface RowVisitor {
        void visit(org.apache.paimon.data.InternalRow row) throws IOException;
    }

    private void addFile(ManifestEntry entry) {
        var file = entry.file();
        if (entry.kind() != FileKind.ADD || file.fileSize() < 0 || file.rowCount() < 0
                || file.externalPath().isPresent()) throw unsupported();
        requireCurrentSchema(file.schemaId());
        name(file.fileName());
        if (file.extraFiles().size() > budget.uniqueObjects() - selected.size()) throw unsupported();
        file.extraFiles().forEach(PaimonAppendManifestClosure::name);
        var layout = paths.createDataFilePathFactory(entry.partition(), entry.bucket());
        if (layout.isExternalPath()) throw unsupported();
        // Official SDK resolves the primary file and all aligned sidecars (e.g. a non-embedded per-file index).
        var members = file.collectFiles(layout);
        if (members.isEmpty() || !members.get(0).equals(layout.toPath(file))) throw unsupported();
        for (int i = 0; i < members.size(); i++) {
            if (!add(members.get(i), i == 0 ? file.fileSize() : -1)) {
                throw new IllegalArgumentException("Repeated Paimon append file or sidecar");
            }
        }
        String primary = members.get(0).toString();
        dataFiles.put(primary, new DataFile(primary, file.fileSize(), file.rowCount(), file.schemaId(),
                entry.partition().copy()));
    }

    private void requireCurrentSchema(long id) {
        // Older declarations may contain external/blob fields even when the present one no longer does.
        if (id != table.schema().id()) throw unsupported();
    }

    private void schema(long id) { add(table.schemaManager().toSchemaPath(id), -1); }

    private void beforeOpen(ObjectsFile<?> file, Path path, long bytes) throws IOException {
        checkpoint.run();
        if (file.fileIO() != reader || bytes < 0 || bytes > budget.metadataBytes() - encoded
                || opens >= budget.metadataOpens()) throw unsupported();
        if (!add(path, bytes)) throw new IllegalArgumentException("Duplicate Paimon manifest identity");
        if (file.fileSize(path) != bytes) throw new IOException("Paimon manifest stored length differs");
        checkpoint.run();
        encoded += bytes;
        opens++;
    }

    private boolean add(Path path, long bytes) {
        checkpoint.run();
        String root = table.location().toString();
        String uri = path.toString();
        var parsed = path.toUri();
        if (!uri.startsWith(root + "/") || !parsed.normalize().equals(parsed) || parsed.getQuery() != null
                || parsed.getFragment() != null || uri.indexOf('%') >= 0 || uri.indexOf('\\') >= 0) throw unsupported();
        var item = new CatalogObjectMembership.Required(uri, bytes);
        var previous = selected.get(uri);
        if (previous != null) {
            if (previous.expectedBytes() != bytes) throw new IllegalArgumentException("Conflicting object length");
            return false;
        }
        long length = uri.getBytes(StandardCharsets.UTF_8).length;
        if (selected.size() >= budget.uniqueObjects() || length > budget.pathBytes() - pathBytes) {
            throw unsupported();
        }
        pathBytes += length;
        selected.put(uri, item);
        return true;
    }

    private void record() {
        if (records >= budget.records()) throw unsupported();
        records++;
    }

    private static void name(String name) {
        if (name == null || name.isBlank() || name.equals(".") || name.equals("..")
                || name.indexOf('/') >= 0 || name.indexOf('\\') >= 0 || name.indexOf('%') >= 0
                || name.indexOf('?') >= 0 || name.indexOf('#') >= 0) throw unsupported();
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Unqualified Paimon append manifest scope or exceeded traversal budget");
    }

    // Unsigned UTF-8 ordering is code point ordering, not UTF-16 String ordering for supplementary characters.
    private static int utf8Order(String a, String b) {
        int i = 0;
        int j = 0;
        while (i < a.length() && j < b.length()) {
            int x = a.codePointAt(i);
            int y = b.codePointAt(j);
            if (x != y) return Integer.compare(x, y);
            i += Character.charCount(x);
            j += Character.charCount(y);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    }
}
