package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.storage.FrozenStageReadCommand;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.UUID;

/** Host-authenticated handler for one original frozen Stage FILE read. */
@Internal
@FunctionalInterface
public interface FrozenStageReadHandler {
    JoinedRead read(X509Certificate coordinator, FrozenStageReadCommand command) throws IOException;

    record JoinedRead(UUID issuanceEventId, StageFrozenFileReadback.Readback evidence) {
        public JoinedRead {
            Objects.requireNonNull(issuanceEventId);
            Objects.requireNonNull(evidence);
        }
    }
}
