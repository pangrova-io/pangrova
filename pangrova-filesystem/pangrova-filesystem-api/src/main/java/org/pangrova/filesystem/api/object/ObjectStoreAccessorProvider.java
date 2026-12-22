package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;

/** Owns one backend's accessor cache and provider resources, without exposing SDK types. */
@Experimental
public interface ObjectStoreAccessorProvider extends AutoCloseable {
    /** Returns the only backend accepted by this provider. */
    StorageType storageType();

    /** Resolves the complete immutable profile while the provider is open; the returned accessor is borrowed. */
    ObjectStoreAccessor accessor(StorageProfile profile);

    /**
     * Creates an independently owned provider that retains only the supplied
     * explicit catalog credentials for later credential-free route profiles.
     * Discovery owners are closed after selection; the returned owner must
     * not borrow them or fall back to a process credential chain.
     */
    default ObjectStoreAccessorProvider openExplicitScope(StorageProfile profile) {
        throw new UnsupportedOperationException("Explicit catalog scope is unavailable for " + storageType());
    }

    /**
     * Opens a separately owned immutable namespace with single-attempt conditional creation,
     * verified checksums and fenced version enumeration. Unsupported providers fail closed.
     */
    default VersionedObjectNamespace openVersionedNamespace(ObjectLocation location,
            VersionedObjectNamespace.Timeouts limits) {
        throw new UnsupportedOperationException("Versioned namespace is unavailable for " + storageType());
    }

    /**
     * Rejects new allocations and closes owned resources, preserving failure on repeated calls.
     * The host retires active reads before closing their provider.
     */
    @Override
    void close();
}
