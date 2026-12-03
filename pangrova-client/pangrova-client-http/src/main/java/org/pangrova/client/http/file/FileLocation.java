package org.pangrova.client.http.file;

import org.pangrova.common.file.RelativeObjectPath;

import java.util.Objects;

/** Exact logical FILE path within one authorized Stage or Volume. */
public record FileLocation(FileSpace space, String path) {
    public FileLocation {
        Objects.requireNonNull(space, "FILE space");
        RelativeObjectPath.require(path);
    }
}
