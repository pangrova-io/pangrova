package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.coordinator.query.QueryManagerCollaborators;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.query.lifecycle.QueryAuditPort;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.table.api.maintenance.TableControlMaintenanceStore;

import java.util.Optional;

/** The same running Coordinator owns the logical version, Stage registry and physical leases. */
public final class MetaDatasetReleaseFixture {
    private MetaDatasetReleaseFixture() {}

    public static QueryJournalLifecyclePort journal(MetaFileFixture authority, ExecutionAnchorStore anchors,
            ObjectLocation location, ObjectStoreAccessorProvider provider, AuthenticationManager auth,
            QueryAuditPort audit) {
        var publisher = new MetaQueryJournalPublisher(authority.runtime(), location, provider);
        var store = (MetaExecutionAnchorStore) anchors;
        var configured = new MetaQueryJournalLifecycle.Authority(publisher, store::current, auth,
                store::reserveCoordinatorStatement, store::recordCoordinatorExit);
        var metadata = new CoordinatorMetaTaskSelectionEmitter(authority::runtime, null, null);
        var state = new MetaQueryStateJournal(configured, metadata,
                worker -> { throw new AssertionError("Metadata request tried to dispatch a Worker task"); },
                query -> { throw new AssertionError("Metadata request tried to select a Worker"); },
                MetaFileFixture.OWNER, MetaFileFixture.INCARNATION);
        return configured.open(QueryManagerCollaborators.journal(state, audit), null, state);
    }

    public static FeatureCatalogStore catalog(MetaFileFixture authority) {
        return new MetaFeatureCatalog(authority::runtime, new MetaTrainingDatasets(authority::runtime));
    }

    public static org.pangrova.coordinator.feature.TrainingDatasetStatementService.ExportOwner exports(
            MetaFileFixture authority) {
        return new MetaTrainingDatasets(authority::runtime).exports();
    }

    public static TrainingDatasetLifecycleStore lifecycle(MetaFileFixture authority) {
        return new MetaDatasetLifecycle(authority::runtime);
    }

    public static TableControlMaintenanceStore maintenance(MetaFileFixture authority) {
        return new MetaTableMaintenanceStore(authority.runtime());
    }

    /** Capture a real admission before an ancestor changes. The target's own revision is deliberately unchanged. */
    public static Runnable pendingAdmission(MetaFileFixture authority, ReadRequest request) {
        var op = new MetaDatasetLifecycle(authority::runtime).operation();
        var before = op.require(request.key());
        var ledger = DatasetLedger.decode(before.row());
        if (!before.lineageAvailable() || !ledger.snapshot.manifestSha256().equals(request.manifestSha256())
                || ledger.reads.containsKey(request.readId())) {
            throw new AssertionError("Expected an available retained publication before withdrawal");
        }
        var lease = new ReadLease(request, null, TrainingDatasetReadState.PREPARING);
        ledger.reads.put(request.readId(), DatasetLedger.Admission.from(lease));
        var next = before.row().withControl(ledger.encode(before.row()));
        return () -> op.apply(Optional.of(before), next);
    }
}
