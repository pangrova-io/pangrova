package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;

import java.io.IOException;
import java.io.NotSerializableException;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;

/** Read-only official SDK history adapter for one exact local directory and membership prefix. */
final class PaimonLocalHistoryFileIO implements FileIO {
    private static final long serialVersionUID = 1L;

    private final LocalFileIO delegate;
    private final Path directory;
    private final String prefix;
    private final transient PaimonSystemReadBinder.Limits limits;

    PaimonLocalHistoryFileIO(LocalFileIO delegate, Path directory, String prefix,
            PaimonSystemReadBinder.Limits limits) {
        this.delegate = delegate;
        this.directory = directory;
        this.prefix = prefix;
        this.limits = limits;
    }

    @Serial
    private void writeObject(ObjectOutputStream output) throws IOException {
        throw new NotSerializableException("Paimon local history I/O belongs to one metadata selection");
    }

    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        if (!directory.equals(path)) {
            throw new IOException("Paimon local history list differs from its selected SDK directory");
        }
        var local = localPath(path);
        var root = Files.readAttributes(local, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!root.isDirectory()) {
            throw new IOException("Paimon local history source is not a real directory");
        }
        var selected = new ArrayList<FileStatus>();
        int examined = 0;
        try (var entries = Files.newDirectoryStream(local)) {
            for (var entry : entries) {
                limits.requireExaminedCount(++examined);
                var fileName = entry.getFileName();
                if (fileName == null) {
                    throw new IOException("Paimon local history entry has no local file name");
                }
                String leaf = fileName.toString();
                if (!leaf.startsWith(prefix)) continue;
                // SDK FileUtils applies this same prefix but owns suffix parsing and ordering.
                var child = new Path(path, leaf);
                var attributes = Files.readAttributes(entry, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (attributes.isSymbolicLink() || !localPath(child).equals(entry)) {
                    throw new IOException("Paimon local history entry differs from its SDK path");
                }
                selected.add(delegate.getFileStatus(child));
            }
        } catch (DirectoryIteratorException failure) {
            throw failure.getCause();
        }
        return selected.toArray(FileStatus[]::new);
    }

    private java.nio.file.Path localPath(Path path) throws IOException {
        var uri = path.toUri();
        if ((uri.getScheme() != null && !uri.getScheme().equals("file")) || uri.getAuthority() != null) {
            throw new IOException("Paimon local history requires local file paths");
        }
        return delegate.toFile(path).toPath().toAbsolutePath();
    }

    private void requireScoped(Path path) throws IOException {
        if (!directory.equals(path) && !directory.equals(path.getParent())) {
            throw new IOException("Paimon local history access differs from its selected SDK directory");
        }
        localPath(path);
    }

    @Override public SeekableInputStream newInputStream(Path path) throws IOException {
        requireScoped(path);
        return delegate.newInputStream(path);
    }

    @Override public FileStatus getFileStatus(Path path) throws IOException {
        requireScoped(path);
        return delegate.getFileStatus(path);
    }

    @Override public boolean exists(Path path) throws IOException {
        requireScoped(path);
        return delegate.exists(path);
    }
    @Override public boolean isObjectStore() { return false; }
    @Override public void configure(CatalogContext context) { throw readOnly(); }
    @Override public PositionOutputStream newOutputStream(Path path, boolean overwrite) { throw readOnly(); }
    @Override public boolean delete(Path path, boolean recursive) { throw readOnly(); }
    @Override public boolean mkdirs(Path path) { throw readOnly(); }
    @Override public boolean rename(Path source, Path target) { throw readOnly(); }

    private static UnsupportedOperationException readOnly() {
        return new UnsupportedOperationException("Paimon local history I/O is read-only");
    }
}
