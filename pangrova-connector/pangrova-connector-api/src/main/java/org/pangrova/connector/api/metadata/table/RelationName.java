package org.pangrova.connector.api.metadata.table;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.enums.MetadataTableKind;

import java.util.Objects;
import java.util.Optional;

/**
 * A typed relation leaf. Its physical base identity and metadata kind are distinct even when
 * their display spelling is identical to a physical name containing a dollar character.
 */
@Experimental
public record RelationName(String base, Optional<MetadataTableKind> metadataKind) {
    public RelationName {
        Objects.requireNonNull(metadataKind);
        if (base == null || base.isBlank() || base.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Invalid relation identity");
        }
        if (metadataKind.isPresent() && base.indexOf('$') >= 0) {
            throw new IllegalArgumentException("Metadata syntax requires an undecorated physical base");
        }
    }

    public static RelationName physical(String name) {
        return new RelationName(name, Optional.empty());
    }

    public static RelationName metadata(String base, MetadataTableKind kind) {
        return new RelationName(base, Optional.of(kind));
    }

    /** Display spelling only; never use it as the physical identity or an authorization key. */
    public String displayName() {
        return metadataKind.map(kind -> base + "$" + kind.suffix()).orElse(base);
    }
}
