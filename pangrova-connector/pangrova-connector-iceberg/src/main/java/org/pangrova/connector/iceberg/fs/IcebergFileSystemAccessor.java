package org.pangrova.connector.iceberg.fs;

import org.pangrova.connector.api.index.FileSystemAccessor;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;
import java.util.ArrayList;

/**
 * Adapts Iceberg {@link FileIO} to the Pangrova {@link FileSystemAccessor} SPI.
 *
 * <p>Provides byte-level I/O for index file storage using the same
 * file system backend as the Iceberg catalog (HDFS, S3, local FS).</p>
 */
public final class IcebergFileSystemAccessor implements FileSystemAccessor, org.pangrova.connector.api.index.LocalScalarOutput {

    private final FileIO fileIO;
    private final java.nio.file.Path createOnlyRoot;

    public IcebergFileSystemAccessor(FileIO fileIO) {
        this(fileIO, null);
    }

    private IcebergFileSystemAccessor(FileIO fileIO, java.nio.file.Path createOnlyRoot) {
        this.createOnlyRoot = createOnlyRoot;
        if (fileIO == null) {
            throw new IllegalArgumentException("fileIO must not be null");
        }
        this.fileIO = fileIO;
    }

    @Override
    public java.util.Optional<FileSystemAccessor> createOnlyLocal(String originalRoot) {
        if (!(fileIO instanceof HadoopFileIO hadoop) || originalRoot == null || !originalRoot.startsWith("/")
                || originalRoot.contains("//") || originalRoot.contains("\\")) return java.util.Optional.empty();
        var root = java.nio.file.Path.of(originalRoot);
        if (!root.isAbsolute() || !root.equals(root.normalize()) || root.getNameCount() == 0) {
            return java.util.Optional.empty();
        }
        try {
            // An absolute scheme-less Hadoop path may otherwise resolve to HDFS.
            if (!"file".equals(org.apache.hadoop.fs.FileSystem.getDefaultUri(hadoop.getConf()).getScheme())) {
                return java.util.Optional.empty();
            }
            var original = new Path(originalRoot).getFileSystem(hadoop.getConf());
            if (!(original instanceof org.apache.hadoop.fs.LocalFileSystem
                    || original instanceof org.apache.hadoop.fs.RawLocalFileSystem)
                    || !"file".equals(original.getUri().getScheme())) return java.util.Optional.empty();
            requireNoLinks(root);
            return java.util.Optional.of(new IcebergFileSystemAccessor(fileIO, root));
        } catch (IOException unavailable) {
            return java.util.Optional.empty();
        }
    }

    private static void requireNoLinks(java.nio.file.Path file) throws IOException {
        for (var node = file; node != null; node = node.getParent()) {
            if (java.nio.file.Files.isSymbolicLink(node)) throw new IOException("Scalar output contains a symbolic link");
        }
    }

    private String checked(String path) throws IOException {
        if (createOnlyRoot == null) return path;
        var file = java.nio.file.Path.of(path);
        if (!file.isAbsolute() || !file.equals(file.normalize()) || file.equals(createOnlyRoot)
                || !file.startsWith(createOnlyRoot)) throw new IOException("Output outside the admitted scalar root");
        requireNoLinks(file);
        return file.toUri().toASCIIString();
    }

    @Override
    public InputStream openInputStream(String path) throws IOException {
        InputFile inputFile = fileIO.newInputFile(checked(path));
        return inputFile.newStream();
    }

    @Override
    public OutputStream openOutputStream(String path) throws IOException {
        if (createOnlyRoot == null) {
            OutputFile outputFile = fileIO.newOutputFile(path);
            return outputFile.createOrOverwrite();
        }
        // The original filesystem was positively qualified as local. CREATE_NEW must be a single
        // native creation, not Hadoop's existence check followed by opening a file for overwrite.
        var file = java.nio.file.Path.of(java.net.URI.create(checked(path)));
        var parent = file.getParent();
        java.nio.file.Files.createDirectories(parent);
        requireNoLinks(parent);
        var channel = java.nio.channels.FileChannel.open(file, java.nio.file.StandardOpenOption.CREATE_NEW,
                java.nio.file.StandardOpenOption.WRITE, java.nio.file.LinkOption.NOFOLLOW_LINKS);
        return new java.io.FilterOutputStream(java.nio.channels.Channels.newOutputStream(channel)) {
            private boolean settled;
            @Override public void write(byte[] bytes, int offset, int length) throws IOException {
                out.write(bytes, offset, length);
            }
            @Override public void close() throws IOException {
                if (settled) return;
                settled = true;
                try (channel) { channel.force(true); }
                for (var directory = parent; directory != null && directory.startsWith(createOnlyRoot);
                        directory = directory.getParent()) {
                    try (var entry = java.nio.channels.FileChannel.open(directory, java.nio.file.StandardOpenOption.READ)) {
                        entry.force(true);
                    }
                }
            }
        };
    }

    @Override
    public void deleteFile(String path) throws IOException {
        if (createOnlyRoot != null) throw new IOException("Scalar writer cannot reclaim artifacts");
        fileIO.deleteFile(path);
    }

    @Override
    public boolean exists(String path) throws IOException {
        InputFile inputFile = fileIO.newInputFile(checked(path));
        return inputFile.exists();
    }

    @Override
    public long fileSize(String path) throws IOException {
        InputFile inputFile = fileIO.newInputFile(checked(path));
        return inputFile.getLength();
    }

    @Override
    public List<String> listFiles(String directoryPath) throws IOException {
        if (createOnlyRoot != null) throw new IOException("Scalar writer cannot inventory other artifacts");
        Path directory = new Path(directoryPath);
        List<String> files = new ArrayList<>();
        if (fileIO instanceof HadoopFileIO hadoop) {
            try (var fs = org.apache.hadoop.fs.FileSystem.newInstance(directory.toUri(), hadoop.getConf())) {
                for (var status : fs.listStatus(directory)) {
                    if (status.isFile()) files.add(status.getPath().toString());
                }
            }
        } else if (fileIO instanceof SupportsPrefixOperations prefixIO) {
            String prefix = directoryPath.endsWith("/") ? directoryPath : directoryPath + "/";
            for (var entry : prefixIO.listPrefix(prefix)) {
                String location = entry.location();
                if (!location.endsWith("/") && directory.equals(new Path(location).getParent())) {
                    files.add(location);
                }
            }
        } else {
            throw new IOException("Configured Iceberg FileIO does not support directory listing");
        }
        return List.copyOf(files);
    }

    @Override
    public void close() {
        // This accessor borrows the connector's FileIO. Each caller owns its streams.
    }
}
