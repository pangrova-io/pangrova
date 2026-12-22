package org.pangrova.worker.catalog;

import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceFinalizationSettlementExchange;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Streams original settled groups into a locally admitted role without retaining the physical roster. */
final class LanceFinalizationStageFeed implements CatalogLanceFinalizationOwner.StageFeed {
    @FunctionalInterface
    interface ReadGroup {
        LanceFinalizationTaskClient.SettlementGroup read(LanceFinalizationSettlementExchange.Call call)
                throws IOException;
    }

    private final LanceCompactionFinalCommand locator;
    private final CompactionPlan original;
    private final ReadGroup source;
    private final AtomicBoolean visited = new AtomicBoolean();

    LanceFinalizationStageFeed(LanceCompactionFinalCommand locator, CompactionPlan original, ReadGroup source) {
        this.locator = Objects.requireNonNull(locator);
        this.original = Objects.requireNonNull(original);
        this.source = Objects.requireNonNull(source);
        if (!locator.run().equals(original.run().runId())) {
            throw new IllegalArgumentException("Original receipt feed differs from its assigned maintenance run");
        }
    }

    @Override
    public void visit(Runnable requireCurrent, Consumer<CatalogLanceFinalizationOwner.Stage> consume)
            throws IOException {
        if (!visited.compareAndSet(false, true)) throw new IOException("Original receipt feed was already traversed");
        int groups = 0;
        for (long page = 0; ; page++) {
            int width = startPage(page, groups, requireCurrent, consume);
            if (width == 0) return;
            groups++;
            for (int index = 1; index < width; index++) {
                consume(read(page, index, requireCurrent), width, groups++, consume);
            }
        }
    }

    private int startPage(long page, int groups, Runnable requireCurrent,
            Consumer<CatalogLanceFinalizationOwner.Stage> consumer) throws IOException {
        var first = read(page, 0, requireCurrent);
        int width = first.groupsInPage();
        if (width == 0) {
            if (groups == 0 || first.stage().isPresent()) {
                throw new IOException("Original finalization requires complete nonempty settlements");
            }
            return 0;
        }
        if (width < 0 || width > original.budget().maxGroupsPerPage()
                || width > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS - groups) {
            throw new IOException("Original settlements exceed the admitted group bounds");
        }
        consume(first, width, groups, consumer);
        return width;
    }

    private LanceFinalizationTaskClient.SettlementGroup read(long page, int index, Runnable requireCurrent)
            throws IOException {
        requireCurrent.run();
        var reply = source.read(new LanceFinalizationSettlementExchange.Call(locator, page, index));
        requireCurrent.run();
        return reply;
    }

    private void consume(LanceFinalizationTaskClient.SettlementGroup group, int width, int ordinal,
            Consumer<CatalogLanceFinalizationOwner.Stage> consumer) throws IOException {
        if (group.groupsInPage() != width || group.stage().isEmpty()) {
            throw new IOException("Original settled page changed its group count");
        }
        var found = group.stage().orElseThrow();
        if (!original.equals(found.attempt().plan()) || found.attempt().group().ordinal() != ordinal
                || !found.attempt().identity().equals(found.settled().receipt().identity())) {
            throw new IOException("Original settled group differs from the admitted ordered attempt");
        }
        consumer.accept(new CatalogLanceFinalizationOwner.Stage(found.attempt(), found.settled()));
    }
}
