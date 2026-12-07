package org.pangrova.connector.paimon;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Retained Paimon compaction execution port. The host supplies the original durable
 * owner, exact storage route and independent Worker reservations. No Paimon SDK
 * type crosses this port; opening a session grants neither dispatch nor publication.
 */
@Internal
public interface PaimonRetainedCompactionSession extends AutoCloseable {
    record PhysicalBudget(int maxInputObjects, long maxInputBytes, int maxOutputObjects, long maxOutputBytes) {}

    /** Opens the exact original retained SDK session with borrowed host and storage authority. */
    static PaimonRetainedCompactionSession open(PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, PhysicalBudget budget, Runnable checkpoint)
            throws IOException {
        var physical = new PaimonCompactionGroupBudget(budget.maxInputObjects(), budget.maxInputBytes(),
                budget.maxOutputObjects(), budget.maxOutputBytes());
        return PaimonRetainedCompactionPlanning.open(authority, recorded, location, stores, physical,
                PaimonManifestClosure.Budget.maximum(), checkpoint);
    }

    CompactionPlan plan(CompactionPlan.Budget budget, Runnable checkpoint);

    CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable checkpoint);

    List<CatalogObjectMembership.ExactReceipt> retainedInputs(CompactionPlanPage page,
            CompactionPlan.Group group, Runnable checkpoint) throws IOException;

    StageResult stage(CompactionPlanPage page, CompactionStage.Attempt attempt,
            PaimonCompactionAuthority.StageReservations reservations, Path drafts,
            Path spill, long fileBytes, long spoolBytes, Runnable checkpoint) throws IOException;

    /** Reassemble actual completed SDK stage effects and publish only through the original fenced owner. */
    PaimonRetainedPublication publish(CompactionPlan plan, PaimonCompactionAuthority.Preparation preparation,
            Path drafts, long fileBytes, long spoolBytes, Runnable checkpoint) throws Exception;

    /** Exact output evidence after the SDK closes; not a Worker drain or a publication receipt. */
    record StageResult(CompactionStage.Receipt receipt, List<CatalogObjectMembership.ExactReceipt> outputs) {
        public StageResult {
            Objects.requireNonNull(receipt);
            outputs = List.copyOf(outputs);
        }
    }

    @Override void close() throws IOException;
}
