package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceFinalizationSettlementExchange;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationStageFeedTest {
    private static final String ROOT = "s3://bucket/table.lance";
    private static final String SHA = "a".repeat(64);
    private static final UUID RUN = new UUID(0, 7);
    private static final LanceCompactionFinalCommand LOCATOR = new LanceCompactionFinalCommand(1,
            LanceFinalizationRole.OBSERVER, RUN, SHA, "1".repeat(32), SHA);

    @Test
    void checksLiveAdmissionAndStreamsOneGroupAtATimeInOriginalOrder() throws IOException {
        var plan = plan();
        var events = new ArrayList<String>();
        var feed = new LanceFinalizationStageFeed(LOCATOR, plan, call -> {
            events.add("read:" + call.page() + ":" + call.groupIndex());
            return switch ((int) call.page()) {
                case 0 -> page(plan, 2, call.groupIndex());
                case 1 -> page(plan, 1, 2);
                case 2 -> new LanceFinalizationTaskClient.SettlementGroup(0, Optional.empty());
                default -> throw new AssertionError(call);
            };
        });
        assertThat(events).isEmpty();
        feed.visit(() -> events.add("live"), stage -> events.add("consume:" + stage.attempt().group().ordinal()));
        assertThat(events).containsExactly("live", "read:0:0", "live", "consume:0",
                "live", "read:0:1", "live", "consume:1", "live", "read:1:0", "live", "consume:2",
                "live", "read:2:0", "live");
        assertThatThrownBy(() -> feed.visit(() -> {}, stage -> {})).isInstanceOf(IOException.class);
    }

    @Test
    void rejectsChangedWidthOrMissingGroupAndDoesNotConsumeIt() {
        var plan = plan();
        var consumed = new ArrayList<Long>();
        var feed = new LanceFinalizationStageFeed(LOCATOR, plan,
                call -> page(plan, call.groupIndex() == 0 ? 2 : 1, call.groupIndex()));
        assertThatThrownBy(() -> feed.visit(() -> {}, stage -> consumed.add(stage.attempt().group().ordinal())))
                .isInstanceOf(IOException.class).hasMessageContaining("changed its group count");
        assertThat(consumed).containsExactly(0L);
    }

    @Test
    void refusesEmptySettlementAndDoesNotReadWhenAdmissionIsLost() {
        var plan = plan();
        var empty = new LanceFinalizationStageFeed(LOCATOR, plan,
                call -> new LanceFinalizationTaskClient.SettlementGroup(0, Optional.empty()));
        assertThatThrownBy(() -> empty.visit(() -> {}, stage -> { throw new AssertionError(stage); }))
                .isInstanceOf(IOException.class).hasMessageContaining("nonempty");
        var denied = new LanceFinalizationStageFeed(LOCATOR, plan, call -> { throw new AssertionError(call); });
        assertThatThrownBy(() -> denied.visit(() -> { throw new IllegalStateException("expired"); }, stage -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessage("expired");
    }

    private static LanceFinalizationTaskClient.SettlementGroup page(CompactionPlan plan, int width, long ordinal) {
        var group = new CompactionPlan.Group(ordinal, new CompactionPlan.Scope(SHA, SHA, OptionalInt.empty()),
                SHA, "original-group-" + ordinal, 1, 10, 10);
        var attempt = new CompactionStage.Attempt(plan, group, new UUID(0, 9 + ordinal));
        var result = object("_pangrova/maintenance/" + attempt.attemptId() + ".rewrite", 4);
        var data = object("data/group-" + ordinal + ".lance", 12);
        var receipt = new CompactionStage.Receipt(attempt.identity(), SHA,
                MaintenanceStageObjectAuthority.resultReference(result), 2, 16);
        var settled = new MaintenanceStageObjectAuthority.Settled(receipt, result, List.of(data));
        return new LanceFinalizationTaskClient.SettlementGroup(width,
                Optional.of(new LanceFinalizationSettlementExchange.Opened(attempt, settled)));
    }

    private static CompactionPlan plan() {
        var version = LanceCompactionAuthority.version("table", 1, 2);
        return new CompactionPlan(new ConnectorMaintenanceRun(new UUID(0, 8), RUN, "owner", 1, version.token()),
                new TableIdentity("LANCE", "table", ROOT, SHA), version, SHA,
                new CompactionPlan.Budget(2, 4096, 2, 32, 32, 2, 32));
    }

    private static CatalogObjectMembership.ExactReceipt object(String path, long bytes) {
        return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + path,
                new ExactObjectRevision(StorageType.S3, SHA, "table.lance/" + path, "version", bytes), SHA);
    }
}
