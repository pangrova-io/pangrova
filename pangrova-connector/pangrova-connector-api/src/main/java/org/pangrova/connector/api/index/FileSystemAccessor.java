package org.pangrova.connector.api.index;

import org.pangrova.common.api.annotation.Experimental;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;

/**
 * SPI for index artifact I/O through a connector's format-level file system.
 *
 * <p>Each method operates on absolute paths in the connector's storage namespace.
 * Connector implementations borrow the catalog's file I/O; callers own the
 * streams they open, and closing an accessor must not close the catalog's I/O.
 * This contract is not the managed FILE or Stage object-storage API.</p>
 */
@Experimental
public interface FileSystemAccessor extends AutoCloseable {

    /**
     * Opens an input stream for reading the specified file.
     *
     * @param path absolute file path
     * @return input stream (caller must close)
     * @throws IOException if the file cannot be opened
     */
    InputStream openInputStream(String path) throws IOException;

    /**
     * Opens an output stream for writing to the specified file.
     * Creates parent directories if they do not exist.
     *
     * @param path absolute file path
     * @return output stream (caller must close)
     * @throws IOException if the file cannot be created or opened
     */
    OutputStream openOutputStream(String path) throws IOException;

    /** Serializes a prepared artifact to the supplied sink. The accessor owns the sink. */
    @FunctionalInterface
    interface ArtifactWriter {
        void writeTo(OutputStream sink) throws IOException;
    }

    /** Publish only after successful serialization. Versioned providers must retain the exact receipt. */
    default void writeArtifact(String path, long size, ArtifactWriter writer) throws IOException {
        try (var stream = openOutputStream(path)) {
            writer.writeTo(stream);
        }
    }

    /**
     * Deletes the specified file.
     *
     * @param path absolute file path
     * @throws IOException if deletion fails
     */
    void deleteFile(String path) throws IOException;

    /** Reclaim under the current owner. Exact providers must prove absence of the authorized version. */
    default void reclaimArtifact(String path, Runnable requireCurrent) throws IOException {
        if (exists(path)) {
            requireCurrent.run();
            deleteFile(path);
        }
    }

    /**
     * Checks whether the specified file exists.
     *
     * @param path absolute file path
     * @return true if the file exists
     * @throws IOException if the check fails
     */
    boolean exists(String path) throws IOException;

    /**
     * Returns the size of the specified file in bytes.
     *
     * @param path absolute file path
     * @return file size in bytes
     * @throws IOException if the file does not exist or size cannot be determined
     */
    long fileSize(String path) throws IOException;

    /**
     * Lists all files under the specified directory path.
     *
     * @param directoryPath absolute directory path
     * @return list of absolute file paths (non-recursive)
     * @throws IOException if the directory cannot be listed
     */
    List<String> listFiles(String directoryPath) throws IOException;
}
