package org.pangrova.metastore.api;

import org.pangrova.common.api.annotation.Internal;

import java.util.Objects;
import java.util.regex.Pattern;

/** Stable business-owned identity of a versioned, typed metadata read projection. */
@Internal
public record MetadataReadSchema(String domain, String projection, int version) {
    private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9]*(?:-[a-z0-9]+)*");

    public MetadataReadSchema {
        Objects.requireNonNull(domain, "domain");
        Objects.requireNonNull(projection, "projection");
        if (!NAME.matcher(domain).matches() || !NAME.matcher(projection).matches() || version <= 0) {
            throw new IllegalArgumentException("Invalid metadata read schema identity");
        }
    }
}
