package org.pangrova.persistence.file.api.directory;

import org.pangrova.file.api.directory.DirectoryRefresh;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.file.api.directory.FileDirectoryReference;

import java.util.List;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.file.api.space.FileSpace;

/** Durable directory metadata with attempt fencing and complete-scan publication; no bytes or database handles. */
@Experimental
public interface FileDirectoryIndex extends DirectoryRefresh {
    /** Resolves the exact current published generation, after a completed full-scope refresh. */
    FileDirectoryReference reference(FileSpace space);

    /** Pins one exact complete published generation in a single bounded, authorized read. */
    List<FileStat> snapshot(FileDirectoryReference reference);

    /** Reads a diagnostic page under the exact captured Stage definition; not a relational execution path. */
    List<FileStat> page(FileSpace space, String after, int limit);

}
