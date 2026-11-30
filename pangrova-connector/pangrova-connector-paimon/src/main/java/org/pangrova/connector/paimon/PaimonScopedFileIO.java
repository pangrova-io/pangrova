package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.TwoPhaseOutputStream;
import org.pangrova.protocol.catalog.CatalogObjectScope;

import java.io.IOException;
import java.net.URI;
import java.util.Objects;
import java.util.Optional;

/** Warehouse-bound SDK I/O; no path translation or alternate provider selection. */
final class PaimonScopedFileIO implements FileIO {
    private static final long serialVersionUID = 1L;

    private final String warehouse;
    private final FileIO delegate;

    PaimonScopedFileIO(String warehouse, FileIO delegate) {
        URI root = canonical(warehouse);
        if (root.getPath().replaceAll("/+$", "").isEmpty()) {
            throw new IllegalArgumentException("Paimon warehouse requires a nonempty object prefix");
        }
        this.warehouse = root.toString().replaceAll("/+$", "");
        this.delegate = Objects.requireNonNull(delegate);
    }

    static URI canonical(String location) {
        if (location == null) {
            throw new IllegalArgumentException("Paimon storage location is required");
        }
        return CatalogObjectScope.canonical(URI.create(location).getScheme(), location);
    }

    private Path scoped(Path path) {
        CatalogObjectScope.contained(canonical(warehouse).getScheme(), warehouse, path.toString());
        return path;
    }

    private Path object(Path path) {
        CatalogObjectScope.object(canonical(warehouse).getScheme(), warehouse, path.toString());
        return path;
    }

    private FileStatus verified(FileStatus status) {
        scoped(status.getPath());
        return status;
    }

    private FileStatus[] verified(FileStatus[] statuses) {
        for (FileStatus status : statuses) {
            verified(status);
        }
        return statuses;
    }

    @Override public boolean isObjectStore() { return true; }

    @Override
    public void configure(CatalogContext ignored) {
        // Delegate settings are created once from the catalog's explicit authority.
        // SDK catalog/table reloads cannot replace credentials or the backend.
    }

    @Override
    public void setRuntimeContext(java.util.Map<String, String> context) {
        if (!context.isEmpty()) {
            throw new IllegalArgumentException("Scoped Paimon storage does not accept runtime credential overrides");
        }
    }

    @Override
    public SeekableInputStream newInputStream(Path path) throws IOException {
        return delegate.newInputStream(object(path));
    }

    @Override
    public PositionOutputStream newOutputStream(Path path, boolean overwrite) throws IOException {
        return delegate.newOutputStream(object(path), overwrite);
    }

    @Override
    public TwoPhaseOutputStream newTwoPhaseOutputStream(Path path, boolean overwrite) throws IOException {
        return delegate.newTwoPhaseOutputStream(object(path), overwrite);
    }

    @Override public FileStatus getFileStatus(Path path) throws IOException {
        return verified(delegate.getFileStatus(scoped(path)));
    }

    @Override public FileStatus[] listStatus(Path path) throws IOException {
        return verified(delegate.listStatus(scoped(path)));
    }

    @Override public FileStatus[] listFiles(Path path, boolean recursive) throws IOException {
        return verified(delegate.listFiles(scoped(path), recursive));
    }

    @Override public RemoteIterator<FileStatus> listFilesIterative(Path path, boolean recursive) throws IOException {
        var iterator = delegate.listFilesIterative(scoped(path), recursive);
        return new RemoteIterator<>() {
            @Override public boolean hasNext() throws IOException { return iterator.hasNext(); }
            @Override public FileStatus next() throws IOException { return verified(iterator.next()); }
        };
    }

    @Override public FileStatus[] listDirectories(Path path) throws IOException {
        return verified(delegate.listDirectories(scoped(path)));
    }

    @Override public boolean exists(Path path) throws IOException { return delegate.exists(scoped(path)); }
    @Override public boolean mkdirs(Path path) throws IOException { return delegate.mkdirs(scoped(path)); }

    @Override public boolean delete(Path path, boolean recursive) throws IOException {
        if (scoped(path).toString().replaceAll("/+$", "").equals(warehouse)) {
            throw new IllegalArgumentException("Paimon cannot delete its catalog warehouse");
        }
        return delegate.delete(path, recursive);
    }

    @Override public boolean rename(Path from, Path to) throws IOException {
        if (scoped(from).toString().replaceAll("/+$", "").equals(warehouse)
                || scoped(to).toString().replaceAll("/+$", "").equals(warehouse)) {
            throw new IllegalArgumentException("Paimon cannot rename its catalog warehouse");
        }
        return delegate.rename(from, to);
    }

    @Override public void copyFile(Path from, Path to, boolean overwrite) throws IOException {
        delegate.copyFile(object(from), object(to), overwrite);
    }

    @Override public boolean tryToWriteAtomic(Path path, String content) throws IOException {
        return delegate.tryToWriteAtomic(object(path), content);
    }

    @Override public void overwriteFileUtf8(Path path, String content) throws IOException {
        delegate.overwriteFileUtf8(object(path), content);
    }

    @Override public void overwriteHintFile(Path path, String content) throws IOException {
        delegate.overwriteHintFile(object(path), content);
    }

    @Override public Optional<String> readOverwrittenFileUtf8(Path path) throws IOException {
        return delegate.readOverwrittenFileUtf8(object(path));
    }

    @Override public void close() throws IOException { delegate.close(); }
}
