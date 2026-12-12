package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import java.util.Locale;
import java.util.Optional;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.port.CommitRecovery;
import org.pangrova.materialization.api.port.PhysicalGenerationStore;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;

/**
 * Authoritative Native commit recovery for unsettled materialization attempts.
 *
 * <p>A capture row is exact commit evidence. Without it, only an aborted write
 * journal or a proven-absent candidate table counts as uncommitted; every other
 * observation stays ambiguous so the candidate remains quarantined.</p>
 */
public final class NativeCommitRecovery implements CommitRecovery {

    private final NativeMaterializationCommits commits;
    private final PhysicalGenerationStore store;
    private final CatalogRegistry catalogs;

    public NativeCommitRecovery(NativeMaterializationCommits commits, PhysicalGenerationStore store,
            CatalogRegistry catalogs) {
        this.commits = java.util.Objects.requireNonNull(commits, "commits");
        this.store = java.util.Objects.requireNonNull(store, "store");
        this.catalogs = java.util.Objects.requireNonNull(catalogs, "catalogs");
    }

    @Override
    public Outcome recover(RefreshAttempt attempt) {
        var capture = commits.capture(attempt.fence().executionAnchor());
        if (capture.isPresent()) {
            var found = capture.orElseThrow();
            if (!found.belongsTo(attempt)) {
                return new Unknown("native commit capture belongs to a different candidate");
            }
            return new Committed(found.evidence(connectorId(attempt.candidateTable().catalog())));
        }
        Optional<String> journalState = commits.journalState(attempt.fence().executionAnchor());
        if (journalState.isPresent()) {
            String state = journalState.orElseThrow();
            if (state.equals("ABORTED")) {
                return new Uncommitted("durable write journal recorded an abort");
            }
            return new Unknown("write journal state " + state + " has no native commit capture");
        }
        if (store.exists(attempt.object(), attempt.candidateTable())) {
            return new Unknown("candidate table exists without a durable commit record");
        }
        return new Uncommitted("no commit record and the candidate table is absent");
    }

    private String connectorId(String catalog) {
        return catalogs.getCatalog(catalog).getDescriptor().provider().toLowerCase(Locale.ROOT);
    }

}
