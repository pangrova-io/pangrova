package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceFinalizationTaskExchange;
import org.pangrova.protocol.catalog.LanceFinalizationObjectExchange;
import org.pangrova.protocol.catalog.LanceFinalizationSourceExchange;
import org.pangrova.protocol.catalog.LanceFinalizationSettlementExchange;
import org.pangrova.protocol.catalog.LanceFinalizationCatalogExchange;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.util.Objects;

/** Publishes only the already issued original task seal on the private Worker stage listener. */
final class LanceFinalizationTaskEndpoint {
    private LanceFinalizationTaskEndpoint() {}

    @FunctionalInterface
    interface OriginalTasks {
        TaskAdmissionSealRequest reopen(IssuedCompactionStages.Peer peer, LanceCompactionFinalCommand locator)
                throws IOException;
    }

    static CompactionStageControlTransport.Endpoint<LanceCompactionFinalCommand> bind(OriginalTasks tasks) {
        Objects.requireNonNull(tasks);
        return new CompactionStageControlTransport.Endpoint<>(LanceFinalizationTaskExchange.PATH,
                LanceCompactionFinalCommand.class, (peer, locator) -> CompactionStageFrames.encode(
                        LanceFinalizationTaskExchange.Opened.from(locator, tasks.reopen(peer, locator)),
                        LanceCompactionFinalCommand.MAX_BYTES));
    }

    @FunctionalInterface
    interface OriginalCatalog {
        LanceFinalizationCatalogExchange.Resolved reopen(
                IssuedCompactionStages.Peer peer, LanceCompactionFinalCommand locator) throws IOException;
    }

    static CompactionStageControlTransport.Endpoint<LanceCompactionFinalCommand> bindCatalog(OriginalCatalog tasks) {
        Objects.requireNonNull(tasks);
        return new CompactionStageControlTransport.Endpoint<>(LanceFinalizationCatalogExchange.PATH,
                LanceCompactionFinalCommand.class, (peer, locator) -> CompactionStageFrames.encode(
                        tasks.reopen(peer, locator), LanceFinalizationCatalogExchange.MAX_CONTEXT_FRAME_BYTES));
    }

    @FunctionalInterface
    interface OriginalSettlement {
        LanceFinalizationSettlementExchange.Reply reopen(
                IssuedCompactionStages.Peer peer, LanceFinalizationSettlementExchange.Call call) throws IOException;
    }

    static CompactionStageControlTransport.Endpoint<LanceFinalizationSettlementExchange.Call> bindSettlement(
            OriginalSettlement receipts) {
        Objects.requireNonNull(receipts);
        return new CompactionStageControlTransport.Endpoint<>(LanceFinalizationSettlementExchange.PATH,
                LanceFinalizationSettlementExchange.Call.class, (peer, call) -> CompactionStageFrames.encode(
                        receipts.reopen(peer, call), LanceFinalizationSettlementExchange.MAX_FRAME_BYTES));
    }
    @FunctionalInterface
    interface OriginalObjects {
        Object execute(IssuedCompactionStages.Peer peer, LanceFinalizationObjectExchange.Call call) throws IOException;
    }

    static CompactionStageControlTransport.Endpoint<LanceFinalizationObjectExchange.Call> bindObjects(
            OriginalObjects objects) {
        Objects.requireNonNull(objects);
        return new CompactionStageControlTransport.Endpoint<>(LanceFinalizationObjectExchange.PATH,
                LanceFinalizationObjectExchange.Call.class, (peer, call) -> CompactionStageFrames.encode(
                        objects.execute(peer, call), LanceFinalizationObjectExchange.MAX_REPLY_BYTES));
    }
    @FunctionalInterface
    interface OriginalSource {
        LanceFinalizationSourceExchange.Opened reopen(IssuedCompactionStages.Peer peer,
                LanceCompactionFinalCommand locator) throws IOException;
    }

    static CompactionStageControlTransport.Endpoint<LanceCompactionFinalCommand> bindSource(OriginalSource source) {
        Objects.requireNonNull(source);
        return new CompactionStageControlTransport.Endpoint<>(LanceFinalizationSourceExchange.PATH,
                LanceCompactionFinalCommand.class, (peer, locator) -> CompactionStageFrames.encode(
                        source.reopen(peer, locator), LanceFinalizationSourceExchange.MAX_FRAME_BYTES));
    }
}
