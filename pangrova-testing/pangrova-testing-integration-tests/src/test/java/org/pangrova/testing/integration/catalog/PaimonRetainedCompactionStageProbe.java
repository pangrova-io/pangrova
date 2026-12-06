package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.paimon.PaimonRetainedCompactionSession;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;

import java.nio.file.Path;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK bridge used only from the catalog/PostgreSQL integration tests. */
final class PaimonRetainedCompactionStageProbe {
    private PaimonRetainedCompactionStageProbe() {}

    @FunctionalInterface
    public interface Issuer {
        PaimonCompactionAuthority.StageReservations issue(CompactionPlanPage page) throws Exception;
    }

    public static void execute(PaimonCompactionAuthority authority, PaimonCompactionAuthority.Recorded recorded,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores, Path drafts, Issuer issuer)
            throws Exception {
        try (var planner = PaimonRetainedCompactionSession.open(authority, recorded, location, stores,
                new PaimonRetainedCompactionSession.PhysicalBudget(16, 16_000_000, 8, 16_000_000), () -> {})) {
            var plan = planner.plan(new CompactionPlan.Budget(1, 65_536, 16, 16_000_000,
                    16_000_000_000L, 8, 16_000_000), () -> {});
            var page = planner.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
            assertThat(page.groups()).hasSize(1);
            assertThat(page.groups().get(0).inputFiles()).isGreaterThanOrEqualTo(2);
            var owner = issuer.issue(page);
            var result = planner.stage(page, owner.attempt(), owner, drafts, drafts.resolve("spill"),
                    16_000_000, 128_000_000, () -> {});
            assertThat(result.receipt().outputFiles()).isOne();
            assertThat(result.outputs()).hasSizeGreaterThanOrEqualTo(1);
            assertThat(result.outputs().stream().mapToLong(r -> r.revision().sizeBytes()).sum())
                    .isEqualTo(result.receipt().outputBytes());
            assertThatThrownBy(() -> planner.stage(page, owner.attempt(), owner, drafts,
                    drafts.resolve("spill"), 16_000_000, 128_000_000, () -> {}))
                    .hasMessageContaining("already started");
        }
    }
}
