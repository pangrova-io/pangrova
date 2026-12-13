package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceFinalizationTaskExchange;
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
        LanceFinalizationCatalogExchange.Opened reopen(
                IssuedCompactionStages.Peer peer, LanceCompactionFinalCommand locator) throws IOException;
    }

    static CompactionStageControlTransport.Endpoint<LanceCompactionFinalCommand> bindCatalog(OriginalCatalog tasks) {
        Objects.requireNonNull(tasks);
        return new CompactionStageControlTransport.Endpoint<>(LanceFinalizationCatalogExchange.PATH,
                LanceCompactionFinalCommand.class, (peer, locator) -> CompactionStageFrames.encode(
                        tasks.reopen(peer, locator), LanceFinalizationCatalogExchange.MAX_FRAME_BYTES));
    }

}
