package org.pangrova.metastore.api;

import org.pangrova.common.api.annotation.Internal;

import java.util.Objects;
import java.util.regex.Pattern;

/** Stable business-owned identity of a versioned, typed metadata command. */
@Internal
public record MetadataWriteSchema(String domain, String command, int version) {
    private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9]*(?:-[a-z0-9]+)*");

    public MetadataWriteSchema {
        Objects.requireNonNull(domain, "domain");
        Objects.requireNonNull(command, "command");
        if (!NAME.matcher(domain).matches() || !NAME.matcher(command).matches() || version <= 0) {
            throw new IllegalArgumentException("Invalid metadata write schema identity");
        }
    }
}
