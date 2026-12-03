package org.pangrova.connector.paimon;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.BranchManager;
import org.apache.paimon.utils.FileSystemBranchManager;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.paimon.handle.PaimonBranchTableHandle;
import org.pangrova.connector.paimon.handle.PaimonBranchTableHandle.BranchDirectory;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;

/** Pins bounded local branch directory identities; row values are read by Worker Native. */
final class PaimonBranchReadBinder {
    private static final String BRANCH_DIRECTORY = "branch";
    private static final String BRANCH_PREFIX = "branch-";
    private static final String SEPARATOR = "\0";

    private PaimonBranchReadBinder() {}

    static ConnectorReadSelection bind(Catalog catalog, PaimonBranchTableHandle selector) {
        var limits = PaimonSystemReadBinder.Limits.maximum();
        PaimonBranchTableHandle pinned = selector;
        if (!selector.bound()) {
            var table = load(catalog, selector);
            var directories = capture(table, limits);
            // Do not accept the old SDK table handle if the catalog was replaced during capture.
            requireLocalBranchManager(load(catalog, selector));
            pinned = new PaimonBranchTableHandle(selector.baseTable(), directories,
                    identity(table, directories, limits));
        }
        var columns = pinned.typedColumns();
        var declaration = new ConnectorTableReadMetadata(new ConnectorTableMetadata(
                new SchemaTableName(pinned.baseTable().schemaName(), pinned.tableName()),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                columns, java.util.Map.of()), TableDeclarationEvidence.EXACT);
        int count = pinned.directories().size();
        var binding = new ConnectorReadSelection(pinned, declaration,
                new TableStatistics(count, -1, count, java.util.Map.of()),
                ReadSnapshotState.METADATA, OptionalLong.empty(),
                pinned.sourceIdentity(), java.util.Optional.empty(), java.util.Optional.empty(), Optional.empty());
        if (selector.bound()) {
            validate(catalog, binding);
        }
        return binding;
    }

    static void validate(Catalog catalog, ConnectorReadSelection binding) {
        var pinned = (PaimonBranchTableHandle) binding.handle();
        if (!pinned.bound()) {
            throw new IllegalStateException("Paimon branches read is not bound");
        }
        var table = load(catalog, pinned);
        requireLocalBranchManager(table);
        if (!Sha256Digests.equalSha256(binding.sourceIdentity(),
                identity(table, pinned.directories(), PaimonSystemReadBinder.Limits.maximum()))) {
            throw new IllegalStateException("Paimon branches source identity changed");
        }
        requireExactDirectories(table, pinned.directories());
    }

    /**
     * The official SDK's LocalFileIO.listStatus materializes an entire directory
     * array. This local-only adapter streams the same branch-directory rule and
     * checks every examined entry before attempting further I/O or retention.
     */
    static List<BranchDirectory> capture(FileStoreTable table, PaimonSystemReadBinder.Limits limits) {
        requireLocalBranchManager(table);
        var directories = new ArrayList<BranchDirectory>();
        var identity = new IdentityBudget(limits);
        appendBase(table, identity::reserve);
        try {
            var generation = BranchDirectoryGeneration.observe(table);
            if (generation.branches().isPresent()) {
                enumerate(table, limits, selected -> {
                    appendDirectory(selected, identity::reserve);
                    directories.add(selected);
                });
                requireSameMembership(table, limits, directories);
            }
            directories.sort(Comparator.comparing(BranchDirectory::name));
            generation.requireUnchanged(table);
            return List.copyOf(directories);
        } catch (DirectoryIteratorException failure) {
            throw unavailable(failure.getCause());
        } catch (IOException failure) {
            throw unavailable(failure);
        }
    }

    private static void enumerate(FileStoreTable table, PaimonSystemReadBinder.Limits limits,
            Consumer<BranchDirectory> accept) throws IOException {
        try (var entries = Files.newDirectoryStream(branchRoot(table))) {
            long examined = 0;
            for (var entry : entries) {
                limits.requireCount(++examined);
                var fileName = entry.getFileName();
                if (fileName == null) {
                    throw new IllegalStateException("Paimon branch directory entry has no local file name");
                }
                String leaf = fileName.toString();
                if (!leaf.startsWith(BRANCH_PREFIX)) continue;
                var attributes = Files.readAttributes(entry, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (attributes.isSymbolicLink()) {
                    throw new IllegalStateException("Paimon branch source is not a real directory");
                }
                if (!attributes.isDirectory()) continue; // SDK listDirectories excludes ordinary files
                String name = leaf.substring(BRANCH_PREFIX.length());
                if (!localPath(new Path(BranchManager.branchPath(table.location(), name))).equals(entry)) {
                    throw new IllegalStateException("Paimon branch name differs from its SDK directory");
                }
                accept.accept(directory(table, name));
            }
        }
    }

    /** Re-observe the bounded membership, not just the already observed names. */
    static void requireSameMembership(FileStoreTable table, PaimonSystemReadBinder.Limits limits,
            List<BranchDirectory> directories) throws IOException {
        requireLocalBranchManager(table);
        limits.requireCount(directories.size());
        var remaining = new HashMap<String, BranchDirectory>();
        for (var directory : directories) {
            if (remaining.putIfAbsent(directory.name(), directory) != null) {
                throw new IllegalStateException("Paimon branch directory generation changed during selection");
            }
        }
        enumerate(table, limits, actual -> {
            if (!actual.equals(remaining.remove(actual.name()))) {
                throw new IllegalStateException("Paimon branch directory generation changed during selection");
            }
        });
        if (!remaining.isEmpty()) {
            throw new IllegalStateException("Paimon branch directory generation changed during selection");
        }
    }

    private static void requireExactDirectories(FileStoreTable table, List<BranchDirectory> directories) {
        for (var expected : directories) {
            if (!directory(table, expected.name()).equals(expected)) {
                throw new IllegalStateException("Pinned Paimon branch directory changed");
            }
        }
    }

    private static void requireLocalBranchManager(FileStoreTable table) {
        if (table.branchManager().getClass() != FileSystemBranchManager.class
                || table.fileIO().getClass() != LocalFileIO.class || table.fileIO().isObjectStore()) {
            throw unsupported("Paimon $branches requires the official local filesystem branch manager and FileIO");
        }
        localPath(table.location());
    }

    private static java.nio.file.Path localPath(Path path) {
        URI uri = path.toUri();
        if ((uri.getScheme() != null && !uri.getScheme().equals("file")) || uri.getAuthority() != null) {
            throw unsupported("Paimon $branches directory stat is supported only for local file URIs");
        }
        var local = java.nio.file.Path.of(uri.getPath());
        if (!local.isAbsolute()) {
            throw unsupported("Paimon $branches requires an absolute local directory path");
        }
        return local;
    }

    private static java.nio.file.Path branchRoot(FileStoreTable table) {
        return localPath(new Path(table.location(), BRANCH_DIRECTORY));
    }

    private static BranchDirectory directory(FileStoreTable table, String name) {
        try {
            var path = new Path(BranchManager.branchPath(table.location(), name));
            var local = localPath(path);
            String uri = local.toUri().toString();
            if (uri.endsWith("/")) {
                uri = uri.substring(0, uri.length() - 1);
            }
            var status = table.fileIO().getFileStatus(path);
            var stamp = DirectoryStamp.read(local);
            long modificationTime = status.getModificationTime();
            if (!status.isDir() || modificationTime != stamp.modified().toMillis()) {
                throw new IllegalStateException("Pinned Paimon branch directory changed");
            }
            int offsetSeconds = ZoneId.systemDefault().getRules()
                    .getOffset(Instant.ofEpochMilli(modificationTime)).getTotalSeconds();
            return new BranchDirectory(name, uri, modificationTime, stamp.device(), stamp.inode(), offsetSeconds);
        } catch (IOException failure) {
            throw unavailable(failure);
        }
    }

    private record DirectoryStamp(long device, long inode, FileTime modified, FileTime changed) {
        static DirectoryStamp read(java.nio.file.Path path) throws IOException {
            var attributes = Files.readAttributes(path, "unix:dev,ino,lastModifiedTime,ctime,isDirectory",
                    LinkOption.NOFOLLOW_LINKS);
            if (!Boolean.TRUE.equals(attributes.get("isDirectory"))) {
                throw new IllegalStateException("Paimon branch source is not a real directory");
            }
            return new DirectoryStamp(((Number) attributes.get("dev")).longValue(),
                    ((Number) attributes.get("ino")).longValue(), (FileTime) attributes.get("lastModifiedTime"),
                    (FileTime) attributes.get("ctime"));
        }
    }

    /** Capture-time membership generation; later branch additions do not invalidate an already pinned view. */
    record BranchDirectoryGeneration(DirectoryStamp table, Optional<DirectoryStamp> branches) {
        static BranchDirectoryGeneration observe(FileStoreTable table) throws IOException {
            requireLocalBranchManager(table);
            var tableStamp = DirectoryStamp.read(localPath(table.location()));
            Optional<DirectoryStamp> branches;
            try {
                branches = Optional.of(DirectoryStamp.read(branchRoot(table)));
            } catch (NoSuchFileException absent) {
                branches = Optional.empty();
            }
            return new BranchDirectoryGeneration(tableStamp, branches);
        }

        void requireUnchanged(FileStoreTable current) throws IOException {
            if (!equals(observe(current))) {
                throw new IllegalStateException("Paimon branch directory generation changed during selection");
            }
        }
    }

    private static FileStoreTable load(Catalog catalog, PaimonBranchTableHandle handle) {
        return PaimonMetadataBase.requireCurrent(catalog, handle.baseTable(), false);
    }

    private static ConnectorException unavailable(IOException failure) {
        return new ConnectorException(PangrovaErrorCode.CONNECTOR_SNAPSHOT_NOT_FOUND,
                "Pinned Paimon branch directory is unavailable", failure);
    }

    private static ConnectorException unsupported(String message) {
        return new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION, message);
    }

    private static String identity(FileStoreTable table, List<BranchDirectory> directories,
            PaimonSystemReadBinder.Limits limits) {
        limits.requireCount(directories.size());
        var budget = new IdentityBudget(limits);
        var digest = Sha256Digests.sha256();
        Consumer<String> append = value -> {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            budget.reserveBytes(bytes.length);
            digest.update(bytes);
        };
        appendBase(table, append);
        String previous = null;
        for (var directory : directories) {
            if (previous != null && previous.compareTo(directory.name()) >= 0) {
                throw new IllegalStateException("Pinned Paimon branch directories are not in canonical order");
            }
            appendDirectory(directory, append);
            previous = directory.name();
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void appendBase(FileStoreTable table, Consumer<String> append) {
        append.accept(table.uuid());
        append.accept(SEPARATOR);
        append.accept(table.location().toString());
    }

    /** Preserve the exact legacy UTF-8, NUL-delimited branch identity transcript. */
    private static void appendDirectory(BranchDirectory directory, Consumer<String> append) {
        append.accept(SEPARATOR);
        append.accept(directory.name());
        append.accept(SEPARATOR);
        append.accept(directory.uri());
        append.accept(SEPARATOR);
        append.accept(Long.toString(directory.modificationTimeMillis()));
        append.accept(SEPARATOR);
        append.accept(Long.toString(directory.device()));
        append.accept(SEPARATOR);
        append.accept(Long.toString(directory.inode()));
        append.accept(SEPARATOR);
        append.accept(Integer.toString(directory.zoneOffsetSeconds()));
    }

    private static final class IdentityBudget {
        private final PaimonSystemReadBinder.Limits limits;
        private long bytes;

        IdentityBudget(PaimonSystemReadBinder.Limits limits) { this.limits = limits; }

        void reserve(String value) { reserveBytes(value.getBytes(StandardCharsets.UTF_8).length); }

        void reserveBytes(int length) {
            bytes = Math.addExact(bytes, length);
            limits.requireIdentityBytes(bytes);
        }
    }
}
