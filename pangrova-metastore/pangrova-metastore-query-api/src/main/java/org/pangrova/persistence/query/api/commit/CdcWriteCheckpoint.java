package org.pangrova.persistence.query.api.commit;

import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.common.api.annotation.Stable;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import java.util.Objects;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Exact journal identity and source ranges needed to decide whether CDC can admit another batch. */
@Stable(since = "1.0")
public record CdcWriteCheckpoint(
        String queryId, String commitFingerprint, WriteCommitState state, CdcSourceCommitIdentity cdcSource) {

    /** Only original decoded-envelope evidence can prove a committed interval has no event rows. */
    public boolean provenEmptyEvents() {
        return state == WriteCommitState.COMMITTED && cdcSource.physicalSource().isPresent()
                && cdcSource.eventTimeEvidence().filter(evidence ->
                        evidence.ranges().stream().allMatch(range -> range.decodedEnvelopes() == 0)).isPresent();
    }

    public CdcWriteCheckpoint {
        requireText(queryId, "queryId");
        requireText(commitFingerprint, "commitFingerprint");
        if (state != WriteCommitState.PENDING && state != WriteCommitState.COMMITTED) {
            throw new IllegalArgumentException("CDC checkpoint must be pending or committed");
        }
        Objects.requireNonNull(cdcSource, "cdcSource");
    }
}
