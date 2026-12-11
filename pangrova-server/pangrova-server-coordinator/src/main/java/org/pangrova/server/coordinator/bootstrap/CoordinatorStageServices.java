package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;

import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** Registered host-owned format operations for one TLS listener. Lookup never grants Worker or catalog scope. */
@Internal
public final class CoordinatorStageServices {
    private final Map<Class<?>, Supplier<?>> roles;

    CoordinatorStageServices(Map<Class<?>, Supplier<?>> roles) {
        this.roles = Map.copyOf(roles);
    }

    /** Resolve only an explicitly installed host role; an absent role cannot open a listener. */
    public <T> T require(Class<T> type) {
        return type.cast(Optional.ofNullable(roles.get(type)).orElseThrow(
                () -> new IllegalStateException("No qualified operation for " + type.getSimpleName())).get());
    }
}
