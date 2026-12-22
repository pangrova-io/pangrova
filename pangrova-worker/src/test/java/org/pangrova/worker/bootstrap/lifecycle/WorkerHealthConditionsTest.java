package org.pangrova.worker.bootstrap.lifecycle;

import org.junit.jupiter.api.Test;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerHealthConditionsTest {

    @Test
    void reportsStartedWorkerAndNoCatalogsWithoutCatalogRuntime() {
        var refs = new WorkerComponentRefs();
        var started = new AtomicBoolean();
        var conditions = new WorkerHealthConditions(started, refs);

        assertThat(conditions.activeWorkerCount()).isZero();
        assertThat(conditions.activeCatalogCount()).isZero();

        started.set(true);
        assertThat(conditions.activeWorkerCount()).isOne();
        assertThat(conditions.activeCatalogCount()).isZero();
    }
}
