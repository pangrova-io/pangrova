package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.util.Objects;
import java.util.ServiceLoader;

/** Discovers one dedicated provider; no provider type receives another backend's profile. */
@Experimental
public final class ObjectStoreProviders {
    private ObjectStoreProviders() {}

    /**
     * Opens the provider installed beside the shared filesystem API. An isolated
     * connector can use this contract without carrying its own cloud provider
     * implementation or leaking its SDK classloader into the process.
     */
    public static ObjectStoreAccessorProvider open(StorageType type) {
        return open(type, ObjectStoreProviders.class.getClassLoader());
    }

    /**
     * Opens the shared provider's independent explicit catalog credential
     * owner. The original discovery owner is always retired before return.
     */
    public static ObjectStoreAccessorProvider openExplicit(StorageProfile profile) {
        Objects.requireNonNull(profile, "profile");
        return explicit(profile, open(profile.type()));
    }

    static ObjectStoreAccessorProvider explicit(StorageProfile profile, ObjectStoreAccessorProvider installed) {
        ObjectStoreAccessorProvider scoped = null;
        try (installed) {
            scoped = Objects.requireNonNull(installed.openExplicitScope(profile), "Explicit filesystem owner");
            if (scoped == installed || scoped.storageType() != profile.type()) {
                throw new IllegalStateException("Explicit filesystem scope did not return an independent provider");
            }
        } catch (RuntimeException | Error failure) {
            if (scoped != null && scoped != installed) ResourceCloser.closeOnFailure(failure, scoped);
            throw failure;
        }
        return scoped;
    }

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
