package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonSystemTableKind;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.OptionalLong;
import java.util.stream.Stream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.utils.FileUtils;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.paimon.handle.PaimonSystemTableHandle;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

/** Pins system-table source objects after query authorization, without producing metadata rows. */
final class PaimonSystemReadBinder {
    private static final long MAX_OBJECT_BYTES = 64L * 1024 * 1024;
    private static final long MAX_HISTORY_BYTES = 256L * 1024 * 1024;
    private static final int MAX_LOCAL_DIRECTORY_ENTRIES = 65_536;
    private static final String SCHEMA_PREFIX = "schema-";
    private static final String TAG_PREFIX = "tag-";

    private PaimonSystemReadBinder() {}

    /** Selected document bounds and the examined-entry limit per official local directory pass. */
    record Limits(int objects, long metadataBytes, long identityBytes, int examinedEntries) {
        static Limits maximum() {
            return new Limits(PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS,
                    MAX_HISTORY_BYTES, PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES, MAX_LOCAL_DIRECTORY_ENTRIES);
        }

        Limits {
            if (objects < 1 || objects > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS
                    || metadataBytes < 1 || metadataBytes > MAX_HISTORY_BYTES
                    || identityBytes < 1 || identityBytes > PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES
                    || examinedEntries < 1 || examinedEntries > MAX_LOCAL_DIRECTORY_ENTRIES) {
                throw new IllegalArgumentException("Unqualified Paimon system metadata bounds");
            }
        }

        void requireCount(long count) {
            if (count > objects) throw limit("object count");
        }

        void requireExaminedCount(long count) {
            if (count > examinedEntries) throw limit("examined directory entry count");
        }

        void requireIdentityBytes(long count) {
            if (count > identityBytes) throw limit("identity bytes");
        }
    }

    static ConnectorReadSelection bind(Catalog catalog, PaimonSystemTableHandle selector) {
        PaimonSystemTableHandle pinned = selector;
        if (!selector.bound()) {
            FileStoreTable table = load(catalog, selector);
            try {
                var objects = capture(table, selector.kind(), Limits.maximum());
                pinned = new PaimonSystemTableHandle(selector.baseTable(), selector.kind(),
                        objects, identity(table, objects));
            } catch (IOException failure) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_READ_ERROR,
                        "Failed to pin Paimon system metadata objects", failure);
            }
        }
        var columns = pinned.typedColumns();
        var declaration = new ConnectorTableReadMetadata(new ConnectorTableMetadata(
                new SchemaTableName(pinned.baseTable().schemaName(), pinned.tableName()),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns,
                java.util.Map.of()), TableDeclarationEvidence.EXACT);
        int workUnits = pinned.objects().size();
        // One OPTIONS schema object may expand into many result rows; its count is not the split count.
        long rows = pinned.kind() == PaimonSystemTableKind.OPTIONS ? -1 : workUnits;
        var binding = new ConnectorReadSelection(pinned, declaration,
                new TableStatistics(rows, -1, workUnits, java.util.Map.of()),
                ReadSnapshotState.METADATA, OptionalLong.empty(),
                pinned.sourceIdentity(), java.util.Optional.empty(), java.util.Optional.empty(),
                java.util.Optional.empty());
        if (selector.bound()) {
            validate(catalog, binding);
        }
        return binding;
    }

    /** Enumerate only the selected SDK identity inventory, then pin each bounded document exactly once. */
    static List<PaimonSystemTableHandle.MetadataObject> capture(FileStoreTable table,
            PaimonSystemTableKind kind, Limits limits) throws IOException {
        var objects = new ArrayList<PaimonSystemTableHandle.MetadataObject>();
        var budget = new PinBudget(limits);
        switch (kind) {
            case SNAPSHOTS -> captureSnapshots(table, objects, budget);
            case TAGS -> captureTags(table, objects, budget);
            case SCHEMAS -> captureSchemas(table, objects, budget);
            case OPTIONS -> {
                long id = table.schema().id();
                objects.add(pin(table, 0, null, id, table.schemaManager().toSchemaPath(id), budget));
            }
            default -> throw new IllegalArgumentException("Unsupported Paimon system metadata kind: " + kind);
        }
        return List.copyOf(objects);
    }

    private static void captureSnapshots(FileStoreTable table,
            List<PaimonSystemTableHandle.MetadataObject> objects, PinBudget budget) throws IOException {
        var manager = table.snapshotManager();
        var io = historyIo(table, manager.snapshotDirectory(), SnapshotManager.SNAPSHOT_PREFIX, budget.limits);
        if (io != table.fileIO()) {
            // Keep the SDK catalog loader and hint fallback, with the same exact table/branch.
            // A missing or stale LATEST hint otherwise invokes an unbounded local listStatus.
            manager = new SnapshotManager(io, manager.tablePath(), manager.branch(),
                    table.catalogEnvironment().snapshotLoader(), null);
        }
        Long latest = manager.latestSnapshotId();
        if (latest == null) return;
        try (var ids = manager.snapshotIdStream()) {
            var selected = boundedSorted(ids.filter(id -> id <= latest), Comparator.naturalOrder(), budget.limits);
            requireLatest(selected, latest, "snapshot");
            for (long id : selected) {
                objects.add(pin(table, id, null, -1, manager.snapshotPath(id), budget));
            }
        }
    }

    private static void captureTags(FileStoreTable table,
            List<PaimonSystemTableHandle.MetadataObject> objects, PinBudget budget) throws IOException {
        var manager = table.tagManager();
        // Same official SDK filtering as TagManager.tagPaths, without its eager unbounded result list.
        var io = historyIo(table, manager.tagDirectory(), TAG_PREFIX, budget.limits);
        try (var listed = FileUtils.listVersionedFileStatus(io, manager.tagDirectory(), TAG_PREFIX)) {
            var selected = boundedSorted(listed.map(FileStatus::getPath), Comparator.comparing(Path::toString),
                    budget.limits);
            for (var path : selected) {
                String name = path.getName();
                if (!name.startsWith(TAG_PREFIX) || name.length() == TAG_PREFIX.length()) {
                    throw new IllegalStateException("Invalid Paimon tag metadata object name");
                }
                String tag = name.substring(TAG_PREFIX.length());
                objects.add(pin(table, 0, tag, -1, manager.tagPath(tag), budget));
            }
        }
    }

    private static void captureSchemas(FileStoreTable table,
            List<PaimonSystemTableHandle.MetadataObject> objects, PinBudget budget) throws IOException {
        var manager = table.schemaManager();
        long latest = table.schema().id();
        // The freshly loaded SDK table already owns its current schema. SchemaManager.listAll()
        // eagerly decodes every historical schema before any object-size check; only list their IDs.
        var io = historyIo(table, manager.schemaDirectory(), SCHEMA_PREFIX, budget.limits);
        try (var ids = FileUtils.listVersionedFiles(io, manager.schemaDirectory(), SCHEMA_PREFIX)) {
            var selected = boundedSorted(ids.filter(id -> id <= latest), Comparator.naturalOrder(), budget.limits);
            requireLatest(selected, latest, "schema");
            for (long id : selected) {
                objects.add(pin(table, 0, null, id, manager.toSchemaPath(id), budget));
            }
        }
    }

    private static FileIO historyIo(FileStoreTable table, Path directory, String prefix, Limits limits) {
        // Custom/remote SDK providers retain their existing semantics and provider-listing limitations.
        if (table.fileIO().getClass() != LocalFileIO.class) return table.fileIO();
        return new PaimonLocalHistoryFileIO((LocalFileIO) table.fileIO(), directory, prefix, limits);
    }

    private static <T> List<T> boundedSorted(Stream<T> candidates, Comparator<T> order, Limits limits) {
        // Limit before sorting. One extra candidate distinguishes a complete selection from truncation.
        var selected = candidates.limit((long) limits.objects() + 1)
                .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        limits.requireCount(selected.size());
        selected.sort(order);
        for (int index = 1; index < selected.size(); index++) {
            if (order.compare(selected.get(index - 1), selected.get(index)) == 0) {
                throw new IllegalStateException("Duplicate Paimon system metadata identity");
            }
        }
        return selected;
    }

    private static void requireLatest(List<Long> selected, long latest, String kind) {
        if (selected.isEmpty() || selected.get(selected.size() - 1) != latest) {
            throw new IllegalStateException("Selected Paimon " + kind + " is absent from its history inventory");
        }
    }

    private static PaimonSystemTableHandle.MetadataObject pin(FileStoreTable table,
            long snapshotId, String tag, long schemaId, Path path, PinBudget budget) throws IOException {
        long length = table.fileIO().getFileStatus(path).getLen();
        String uri = path.toString();
        budget.reserve(uri, tag, length);
        return new PaimonSystemTableHandle.MetadataObject(snapshotId, tag, schemaId,
                uri, length, checksum(table, path, length));
    }

    private static ConnectorException limit(String unit) {
        return new ConnectorException(PangrovaErrorCode.CONNECTOR_SPLIT_LIMIT_REACHED,
                "Paimon system metadata selection exceeded its " + unit + " budget");
    }

    private static final class PinBudget {
        private final Limits limits;
        private int objects;
        private long bytes;
        private long identityBytes;

        private PinBudget(Limits limits) { this.limits = limits; }

        private void reserve(String uri, String tag, long length) {
            limits.requireCount((long) objects + 1);
            if (length <= 0 || length > MAX_OBJECT_BYTES) throw limit("per-object encoded bytes");
            bytes = Math.addExact(bytes, length);
            if (bytes > limits.metadataBytes()) throw limit("total encoded bytes");
            identityBytes = Math.addExact(identityBytes, utf8Length(uri));
            if (tag != null) identityBytes = Math.addExact(identityBytes, utf8Length(tag));
            limits.requireIdentityBytes(identityBytes);
            objects++;
        }

        private static int utf8Length(String value) { return value.getBytes(StandardCharsets.UTF_8).length; }
    }

    static void validate(Catalog catalog, ConnectorReadSelection binding) {
        var pinned = (PaimonSystemTableHandle) binding.handle();
        if (!pinned.bound()) {
            throw new IllegalStateException("Paimon system table read is not bound");
        }
        FileStoreTable table = load(catalog, pinned);
        var budget = new PinBudget(Limits.maximum());
        budget.limits.requireCount(pinned.objects().size());
        try {
            for (var object : pinned.objects()) {
                budget.reserve(object.uri(), object.tagName(), object.length());
                var expectedPath = switch (pinned.kind()) {
                    case SNAPSHOTS -> table.snapshotManager().snapshotPath(object.snapshotId());
                    case TAGS -> table.tagManager().tagPath(object.tagName());
                    case OPTIONS, SCHEMAS -> table.schemaManager().toSchemaPath(object.schemaId());
                };
                if (!expectedPath.toString().equals(object.uri())
                        || table.fileIO().getFileStatus(expectedPath).getLen() != object.length()
                        || !Sha256Digests.equalSha256(
                                checksum(table, expectedPath, object.length()), object.sha256())) {
                    throw new IllegalStateException("Pinned Paimon metadata object changed");
                }
            }
        } catch (IOException failure) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_SNAPSHOT_NOT_FOUND,
                    "Pinned Paimon metadata object is unavailable", failure);
        }
        if (!Sha256Digests.equalSha256(binding.sourceIdentity(), identity(table, pinned.objects()))) {
            throw new IllegalStateException("Paimon system table source identity changed");
        }
    }

    private static FileStoreTable load(Catalog catalog, PaimonSystemTableHandle handle) {
        return PaimonMetadataBase.requireCurrent(catalog, handle.baseTable(), false);
    }

    private static String identity(FileStoreTable table,
            List<PaimonSystemTableHandle.MetadataObject> objects) {
        // Preserve the existing NUL-delimited UTF-8 transcript byte-for-byte, without a history-sized StringBuilder.
        var digest = Sha256Digests.sha256();
        digest.update(table.uuid().getBytes(StandardCharsets.UTF_8));
        append(digest, table.location().toString());
        for (var object : objects) {
            append(digest, Long.toString(object.snapshotId()));
            append(digest, Long.toString(object.schemaId()));
            append(digest, String.valueOf(object.tagName()));
            append(digest, object.uri());
            append(digest, Long.toString(object.length()));
            append(digest, object.sha256());
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void append(MessageDigest digest, String value) {
        digest.update((byte) 0);
        digest.update(value.getBytes(StandardCharsets.UTF_8));
    }

    static String checksum(FileStoreTable table, org.apache.paimon.fs.Path path,
            long expectedLength) throws IOException {
        if (expectedLength <= 0 || expectedLength > MAX_OBJECT_BYTES) {
            throw new IOException("Paimon snapshot metadata object exceeds Native reader limit");
        }
        try (var input = table.fileIO().newInputStream(path)) {
            var digest = Sha256Digests.sha256();
            byte[] buffer = new byte[64 * 1024];
            long bytes = 0;
            for (int count; (count = input.read(buffer)) != -1;) {
                if (count == 0) {
                    throw new IOException("Paimon snapshot metadata reader made no progress");
                }
                bytes = Math.addExact(bytes, count);
                if (bytes > expectedLength) {
                    throw new IOException("Paimon snapshot metadata object grew during pinning");
                }
                digest.update(buffer, 0, count);
            }
            if (bytes != expectedLength) {
                throw new IOException("Paimon snapshot metadata object shrank during pinning");
            }
            return HexFormat.of().formatHex(digest.digest());
        }
    }
}
