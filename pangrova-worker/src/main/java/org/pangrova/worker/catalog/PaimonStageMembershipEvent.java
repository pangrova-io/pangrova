package org.pangrova.worker.catalog;

import jdk.jfr.Category;
import jdk.jfr.Enabled;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;
import jdk.jfr.StackTrace;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.enums.PaimonStageOperation;

/** Successful remote membership access only. Never records object paths, credentials or metadata content. */
@Name("org.pangrova.PaimonStageMembership")
@Label("Paimon original stage membership")
@Category({"Pangrova", "Worker"})
@Enabled(false)
@StackTrace(false)
final class PaimonStageMembershipEvent extends Event {
    @Label("Original attempt") public String attempt;
    @Label("Access kind") public String operation;

    static void observed(CompactionStageLocator original, PaimonStageOperation operation) {
        var event = new PaimonStageMembershipEvent();
        if (event.isEnabled()) {
            event.attempt = original.attempt().toString();
            event.operation = operation.name();
            event.commit();
        }
    }
}
