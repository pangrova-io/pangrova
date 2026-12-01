package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.file.api.copy.CopySourceEndpointPolicy;

import java.util.Objects;
import java.util.function.Function;

/** Shared actual source profile validation and task-owned provider acquisition, independent of the destination. */
@Internal
public final class SourceObjectAccess {
    private final Function<StorageType, ObjectStoreAccessorProvider> providers;
    private final boolean loopbackTest;

    public SourceObjectAccess(Function<StorageType, ObjectStoreAccessorProvider> providers) {
        this(providers, false);
    }

    SourceObjectAccess(Function<StorageType, ObjectStoreAccessorProvider> providers, boolean loopbackTest) {
        this.providers = Objects.requireNonNull(providers);
        this.loopbackTest = loopbackTest;
    }

    /** Explicit integration-only source endpoint policy, matching the existing COPY loopback fixture. */
    public static SourceObjectAccess forLoopbackTest(Function<StorageType, ObjectStoreAccessorProvider> providers) {
        return new SourceObjectAccess(providers, true);
    }

    StorageProfile authorizedProfile(StorageProfile profile) {
        if (profile.region().isBlank()) throw new IllegalArgumentException("COPY source region is required");
        var endpoint = CopySourceEndpointPolicy.require(profile.endpoint(), loopbackTest);
        return new StorageProfile(profile.name(), profile.type(), profile.bucket(), profile.prefix(),
                endpoint.toASCIIString(), profile.region(), profile.credentials(), profile.options());
    }

    ObjectStoreAccessor acquire(StorageProfile profile, CopyPreparation budget) {
        var owner = Objects.requireNonNull(providers.apply(profile.type()), "source provider");
        try {
            budget.ownSourceClient(owner);
        } catch (RuntimeException | Error failure) {
            try {
                owner.close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        var accessor = owner.accessor(profile);
        if (accessor.storageType() != profile.type() || !accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("COPY source provider cannot prove exact historical reads");
        }
        return accessor;
    }
}
