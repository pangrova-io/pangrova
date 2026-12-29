package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.persistence.file.api.profile.StorageProfileRegistry;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;
import org.pangrova.security.api.authorization.AccessControl;

import java.util.Objects;

/** One FILE namespace, profile registry and subject authority for this Coordinator. */
record QueryFileServices(FileSpaceRegistry spaces, StorageProfileRegistry profiles, FileSpaceAuthority subjects) {
    QueryFileServices {
        Objects.requireNonNull(spaces, "spaces");
        Objects.requireNonNull(profiles, "profiles");
        Objects.requireNonNull(subjects, "subjects");
    }

    static QueryFileServices fromMeta(CoordinatorMetaRuntime meta) {
        Objects.requireNonNull(meta, "Meta runtime");
        return new QueryFileServices(new MetaFileSpaceRegistry(meta), new MetaStorageProfileRegistry(meta),
                new CoordinatorMetaFileAuthority(meta));
    }

    CoordinatorMetaFileAuthority metaAuthority() {
        return subjects instanceof CoordinatorMetaFileAuthority meta ? meta : null;
    }

    AccessControl accessControl(AccessControl delegate) {
        var authority = metaAuthority();
        return authority == null || delegate == null ? delegate
                : new CoordinatorMetaFileAccessControl(authority, delegate);
    }
}
