package org.pangrova.server.coordinator.http.enums;

import org.pangrova.common.api.annotation.Internal;

/** Operations carried by signed inter-Coordinator query commands. */
@Internal
public enum QueryPeerOperation {
    STATE,
    CANCEL,
    PROFILE,
    FLAME_GRAPH
}
