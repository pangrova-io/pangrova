package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IndexBuildClient;
import org.pangrova.metastore.client.IndexBuildClient.Action;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.indexing.api.build.IndexBuildClaimRepository;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** The Meta observation clock owns the heartbeat. Caller timestamps cannot extend the claim. */
record MetaIndexBuildClaims(CoordinatorMetaRuntime runtime) implements IndexBuildClaimRepository {
    private static final Duration BUDGET = Duration.ofSeconds(5);

    MetaIndexBuildClaims {
        Objects.requireNonNull(runtime);
    }

    @Override
    public boolean tryClaim(String indexId, int generation, String ownerId, Instant claimedAt) {
        Objects.requireNonNull(claimedAt);
        return apply(indexId, generation, ownerId, Action.ACQUIRE).accepted();
    }

    @Override
    public boolean release(String indexId, int generation, String ownerId) {
        return apply(indexId, generation, ownerId, Action.RELEASE).accepted();
    }

    @Override
    public boolean heartbeat(String indexId, int generation, String ownerId, Instant heartbeatAt) {
        Objects.requireNonNull(heartbeatAt);
        return apply(indexId, generation, ownerId, Action.HEARTBEAT).accepted();
    }

    IndexBuildClient.Result apply(String index, int generation, String owner, Action action) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var budget = MetaCallDeadline.start(deadline, BUDGET);
        return select(deadline, budget).apply(index, generation, owner, action, deadline, budget);
    }

    Selected select(Instant deadline, MetaCallDeadline budget) {
        try {
            runtime.requireConfirmedReady(budget);
            var enrollment = runtime.readCoordinatorEnrollment(deadline);
            return new Selected(runtime.indexBuilds(), enrollment);
        } catch (IllegalStateException | StatusRuntimeException unavailable) {
            throw new CatalogBackendException("Index build membership unavailable", unavailable);
        }
    }

    /** Only mutating original-owner receipts can advance the revision used for publication. */
    static IndexBuildClient.Result advance(IndexBuildClient.Result prior, IndexBuildClient.Result next) {
        if (!prior.accepted() || prior.revision() <= 0 || prior.heartbeat().isEmpty()
                || !next.accepted() || next.revision() <= prior.revision() || next.heartbeat().isEmpty()
                || next.heartbeat().orElseThrow().isBefore(prior.heartbeat().orElseThrow())) {
            throw new IllegalStateException("Original scalar index claim did not advance");
        }
        return next;
    }

    record Selected(IndexBuildClient client, CurrentCoordinatorEnrollment enrollment) {
        IndexBuildClient.Result apply(String index, int generation, String owner, Action action,
                Instant deadline, MetaCallDeadline budget) {
            var id = UUID.fromString(index);
            if (!id.toString().equals(index)) throw new IllegalArgumentException("Expected a canonical index UUID");
            try {
                return client.apply(enrollment, id, generation, owner, action, deadline, budget);
            } catch (IllegalStateException | StatusRuntimeException unavailable) {
                throw new CatalogBackendException("Index build operation unconfirmed", unavailable);
            }
        }
    }
}
