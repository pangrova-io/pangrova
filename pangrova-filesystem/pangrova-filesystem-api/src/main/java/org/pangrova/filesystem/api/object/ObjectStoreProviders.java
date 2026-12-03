package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.lifecycle.ResourceCloser;

import java.util.Objects;
import java.util.ServiceLoader;

/** Discovers one dedicated provider; no provider type receives another backend's profile. */
@Experimental
public final class ObjectStoreProviders {
    private ObjectStoreProviders() {}

    /** Transfers ownership of the unique requested provider to the caller. */
    public static ObjectStoreAccessorProvider open(StorageType type, ClassLoader loader) {
        return select(type, ServiceLoader.load(ObjectStoreAccessorProvider.class, loader));
    }

    static ObjectStoreAccessorProvider select(StorageType type,
            Iterable<? extends ObjectStoreAccessorProvider> installed) {
        Objects.requireNonNull(type, "type");
        ObjectStoreAccessorProvider selected = null;
        try {
            for (var candidate : installed) {
                try {
                    if (candidate.storageType() == type) {
                        if (selected != null) {
                            throw new IllegalStateException("Duplicate object store provider for " + type);
                        }
                        selected = candidate;
                        continue;
                    }
                } catch (RuntimeException | Error failure) {
                    ResourceCloser.closeOnFailure(failure, candidate);
                    throw failure;
                }
                candidate.close();
            }
            if (selected == null) {
                throw new IllegalStateException("Object store provider is not installed for " + type);
            }
            return selected;
        } catch (RuntimeException | Error failure) {
            if (selected != null) ResourceCloser.closeOnFailure(failure, selected);
            throw failure;
        }
    }
}
