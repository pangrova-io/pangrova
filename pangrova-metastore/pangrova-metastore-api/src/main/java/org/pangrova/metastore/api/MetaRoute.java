package org.pangrova.metastore.api;

import org.pangrova.common.api.annotation.Internal;

import java.util.Arrays;
import java.util.Objects;

/** Exact immutable directory binding. This value is not an authorization grant. */
@Internal
public record MetaRoute(
        byte[] clusterIncarnation,
        byte[] groupId,
        byte[] scopeId,
        long ownerEpoch,
        long directoryRevision,
        long authorityEpoch) {

    public MetaRoute {
        clusterIncarnation = copyId(clusterIncarnation);
        groupId = copyId(groupId);
        scopeId = copyId(scopeId);
        // These are uint64 bit patterns, not signed Java leases.
        if (ownerEpoch == 0 || directoryRevision == 0 || authorityEpoch == 0) {
            throw new IllegalArgumentException("Directory epochs and revision must be nonzero");
        }
    }

    @Override
    public byte[] clusterIncarnation() { return clusterIncarnation.clone(); }
    @Override
    public byte[] groupId() { return groupId.clone(); }
    @Override
    public byte[] scopeId() { return scopeId.clone(); }

    private static byte[] copyId(byte[] value) {
        Objects.requireNonNull(value, "identifier must not be null");
        if (value.length == 0 || value.length > 128) {
            throw new IllegalArgumentException("Invalid directory identifier length");
        }
        return value.clone();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof MetaRoute route
                && Arrays.equals(clusterIncarnation, route.clusterIncarnation)
                && Arrays.equals(groupId, route.groupId)
                && Arrays.equals(scopeId, route.scopeId)
                && ownerEpoch == route.ownerEpoch
                && directoryRevision == route.directoryRevision
                && authorityEpoch == route.authorityEpoch;
    }

    @Override
    public int hashCode() {
        return Objects.hash(Arrays.hashCode(clusterIncarnation), Arrays.hashCode(groupId),
                Arrays.hashCode(scopeId), ownerEpoch, directoryRevision, authorityEpoch);
    }
}
