package org.pangrova.file.api.access;

import org.pangrova.common.api.annotation.Experimental;

import org.pangrova.filesystem.api.object.FileListing;

/** Returns one recursive LIST page or a single exact HEAD selection (zero or one file, no cursor). */
@FunctionalInterface
@Experimental
public interface FileListingClient {

    FileListing list(FileAccessGrant grant, String pageToken);
}
