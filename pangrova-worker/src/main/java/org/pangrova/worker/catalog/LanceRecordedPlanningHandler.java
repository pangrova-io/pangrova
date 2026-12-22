package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceRecordedPlanObservation;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;

import java.io.IOException;
import java.security.cert.X509Certificate;

/** Host-authenticated handler for one original recorded Lance planning role. */
@Internal
@FunctionalInterface
public interface LanceRecordedPlanningHandler {
    LanceRecordedPlanObservation prepare(X509Certificate caller, LanceRecordedPlanningCommand command)
            throws IOException;
}
