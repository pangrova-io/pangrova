package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.security.api.exception.AccessDeniedException;

/** Preserve Meta's rejection class without disclosing protected object identities. */
final class MetaMaterializationRejection {
    private MetaMaterializationRejection() {}

    static PangrovaException classify(Reason reason) {
        if (reason == Reason.PERMISSION_DENIED) return new AccessDeniedException("Materialization access denied");
        var code = switch (reason) {
            case STALE_PUBLICATION_EPOCH -> PangrovaErrorCode.MATERIALIZATION_FENCE_REJECTED;
            case CONFLICT -> PangrovaErrorCode.MATERIALIZATION_REQUEST_REJECTED;
            default -> PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE;
        };
        return new PangrovaException(code, "MetaServer rejected the materialization request: " + reason);
    }
}
