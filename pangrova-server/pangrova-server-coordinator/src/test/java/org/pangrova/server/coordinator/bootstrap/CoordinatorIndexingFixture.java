package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.coordinator.generation.DurableGenerationPublisher;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.persistence.coordination.api.provider.CoordinationProvider;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.generation.api.publication.GenerationPublicationStore;

import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

/** SQL integration host using the Coordinator's election and loss callbacks for index work. */
public final class CoordinatorIndexingFixture implements AutoCloseable {
    private final CoordinationProvider provider;
    private final IndexingBootstrap indexing;
    private final MaintenanceLeadershipBootstrap leadership;

    /** Open the selected backend without granting leadership before the index listeners are ready. */
    public CoordinatorIndexingFixture(DataSource source, String root, GenerationJobStore jobs,
            GenerationPublicationStore publications) {
        provider = CoordinatorLeaseBootstrap.resolve(source);
        try {
            var election = new MaintenanceLeaderElection(provider.lease(), "sql-e2e/" + UUID.randomUUID());
            indexing = new IndexingBootstrap(root, election, jobs, publications, null,
                    DurableGenerationPublisher.defaultSettings());
            leadership = new MaintenanceLeadershipBootstrap(election, indexing);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, provider);
            throw failure;
        }
    }

    /** Return the single index host sharing this election. */
    public IndexingBootstrap indexing() {
        return indexing;
    }

    /** Require a live term for the first recovery, then run the normal renewal and demotion loop. */
    public void startLeadership() {
        leadership.poll();
        if (leadership.verifiedActiveEpoch() == 0) {
            throw new IllegalStateException("SQL integration host did not acquire maintenance leadership");
        }
        leadership.start(Optional.empty());
    }

    @Override
    public void close() {
        ResourceCloser.closeAll(null, leadership::close, indexing::close, provider::close);
    }
}
