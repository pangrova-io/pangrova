package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** One exact accepted event table base, official mutable-store incarnation and original private staging scope. */
@Experimental
public record RealtimeCdcEventAllocation(AcceptedSourceSnapshot acceptedBase, String eventStoreIncarnation,
        UUID writeId) {
    public RealtimeCdcEventAllocation {
        Objects.requireNonNull(acceptedBase, "original accepted event table base");
        Objects.requireNonNull(writeId, "original event staging identity");
        if (eventStoreIncarnation == null || eventStoreIncarnation.isBlank() || eventStoreIncarnation.length() > 1024) {
            throw new IllegalArgumentException("Realtime events require the observed official store incarnation");
        }
    }

    /** Deterministic unique owner path, never inferred from a later storage listing. */
    public String stagingPrefix() { return "_pangrova/realtime-staging/" + writeId; }

    public List<String> writeColumns() { return RealtimeCdcEventSchema.names(); }

    /** The accepted snapshot contains defensively copied digests, not record reference identity. */
    public boolean matchesAcceptedBase(AcceptedSourceSnapshot observed) {
        return acceptedBase.deployment().equals(observed.deployment())
                && acceptedBase.tenant().equals(observed.tenant())
                && acceptedBase.tableId().equals(observed.tableId())
                && acceptedBase.generation() == observed.generation()
                && acceptedBase.datasetUri().equals(observed.datasetUri())
                && acceptedBase.version() == observed.version()
                && acceptedBase.manifestRelativePath().equals(observed.manifestRelativePath())
                && Arrays.equals(acceptedBase.manifestSha256(), observed.manifestSha256())
                && Arrays.equals(acceptedBase.schemaSha256(), observed.schemaSha256())
                && acceptedBase.manifestSize() == observed.manifestSize()
                && acceptedBase.namingScheme().equals(observed.namingScheme())
                && acceptedBase.membershipId().equals(observed.membershipId())
                && acceptedBase.acceptedOriginRevision() == observed.acceptedOriginRevision()
                && acceptedBase.exactRevisionScopeSha256().equals(observed.exactRevisionScopeSha256());
    }
}
