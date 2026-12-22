package org.pangrova.connector.lance.compaction;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceRecordedCompactionPlanningFormat;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** A bounded immutable SDK selection from the qualified Worker. Does not stage, publish or settle an empty run. */
@Internal
public final class LanceSdkRecordedCompactionPlanning implements LanceRecordedCompactionPlanningFormat {
    @Override
    public Lease open(CompactionPlanningRequest request, OriginalAccess host, Map<String, String> resolvedCatalog,
            Runnable requireOwned) {
        if (!"lance".equals(request.catalog().getConnectorProvider())
                || !"LANCE".equals(request.table().format())
                || !LanceCompactionStorageRoute.originalVersionedRoute(resolvedCatalog.get("warehouse"),
                        request.table().location())) {
            throw new IllegalArgumentException(
                    "Recorded ordinary Lance planning requires its qualified exact deployment");
        }
        requireOwned.run();
        var original = Objects.requireNonNull(host.prepare(request, requireOwned));
        requireOwned.run();
        original.requireOriginal(request, host.reopen(request, requireOwned));
        requireOwned.run();
        return new RecordedPlan(request, original);
    }

    private static final class RecordedPlan implements Lease {
        private final CompactionPlanningRequest request;
        private final LanceOrdinaryPlanResult.Prepared prepared;
        private final Map<CompactionPlanPage.Cursor, CompactionPlanPage> pages;
        private volatile boolean closed;

        private RecordedPlan(CompactionPlanningRequest request, LanceOrdinaryPlanResult.Prepared prepared) {
            this.request = request;
            this.prepared = prepared;
            var exact = new HashMap<CompactionPlanPage.Cursor, CompactionPlanPage>();
            for (var page : prepared.pages()) {
                if (exact.putIfAbsent(page.cursor(), page) != null) {
                    throw new IllegalArgumentException("The original Lance plan has duplicate cursors");
                }
            }
            pages = Map.copyOf(exact);
        }

        @Override
        public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity admittedTable,
                CompactionPlan.Budget budget, Runnable requireAuthority) {
            requireCurrent(requireAuthority);
            if (!request.run().equals(run) || !request.table().equals(admittedTable)
                    || !request.budget().equals(budget)) {
                throw new IllegalArgumentException("The Lance plan differs from its original admitted maintenance run");
            }
            return prepared.plan();
        }

        @Override
        public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
            requireCurrent(requireAuthority);
            var page = pages.get(cursor);
            if (page == null) throw new IllegalArgumentException("Not an original Lance plan cursor");
            return page;
        }

        @Override
        public Optional<PlanPageSource> planPages(CompactionPlan plan, Runnable requireAuthority) {
            requireCurrent(requireAuthority);
            if (!prepared.plan().equals(plan)) throw new IllegalArgumentException("The original Lance plan changed");
            return Optional.of(visitor -> {
                for (var page : prepared.pages()) {
                    requireCurrent(requireAuthority);
                    visitor.accept(page);
                }
                requireCurrent(requireAuthority);
            });
        }

        @Override
        public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            throw new UnsupportedOperationException("Recorded Lance planning cannot execute a physical Worker stage");
        }

        @Override
        public void close() {
            closed = true;
        }

        private void requireCurrent(Runnable requireAuthority) {
            if (closed) throw new IllegalStateException("The original Lance recorded plan was retired");
            requireAuthority.run();
        }
    }
}
