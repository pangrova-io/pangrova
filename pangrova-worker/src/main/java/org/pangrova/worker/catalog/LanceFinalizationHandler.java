package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.Optional;

/** Host-authenticated handler for one original Lance finalization role. */
@Internal
public interface LanceFinalizationHandler {
    LanceCompactionFinalJoin execute(X509Certificate caller, LanceCompactionFinalCommand command)
            throws IOException;

    default Optional<LanceCompactionFinalJoin> reopenReply(X509Certificate caller,
            LanceCompactionFinalCommand command) throws IOException {
        return Optional.empty();
    }
}
