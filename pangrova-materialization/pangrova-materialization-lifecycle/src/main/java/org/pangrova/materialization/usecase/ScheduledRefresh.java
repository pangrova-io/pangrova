package org.pangrova.materialization.usecase;

import org.pangrova.materialization.api.domain.ScheduleClaim;

/** Executes a due refresh under the exact scheduler claim and its stable command identity. */
@FunctionalInterface
public interface ScheduledRefresh {

    void refresh(ScheduleClaim claim);
}
