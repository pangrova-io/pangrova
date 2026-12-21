package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.common.api.annotation.Internal;

import java.util.Optional;

/** Borrows a service from the existing role-owned installation; does not own its inventory. */
@Internal
public interface ConnectorServiceAccess {
    <T> Optional<ConnectorServiceLease<T>> acquireService(String provider, Class<T> service);
}
