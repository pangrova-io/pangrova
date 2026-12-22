package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationRetirementTest {
    @Test
    void cannotReportExitWhenNativeStillOwnsTheFinalization() {
        var attempts = new AtomicInteger();
        List<String> closed = new ArrayList<>();
        var lifetime = new CatalogLancePlanningResources.Lifetime(() -> {}, () -> {
            if (attempts.incrementAndGet() == 1) throw new IllegalStateException("Native still owns the handle");
            closed.add("native");
        }, () -> closed.add("plugin"), () -> closed.add("catalog"), () -> closed.add("admission"));
        assertThatThrownBy(lifetime::close).isInstanceOf(IllegalStateException.class);
        assertThat(closed).isEmpty();
        lifetime.close();
        lifetime.close();
        assertThat(closed).containsExactly("native", "plugin", "catalog", "admission");
    }

    @Test
    void doesNotReportExitUntilTheOriginalCatalogLeaseIsReleased() {
        var attempts = new AtomicInteger();
        List<String> closed = new ArrayList<>();
        var lifetime = new CatalogLancePlanningResources.Lifetime(() -> {}, () -> closed.add("native"),
                () -> closed.add("plugin"), () -> {
                    if (attempts.incrementAndGet() == 1) throw new IllegalStateException("Catalog release failed");
                    closed.add("catalog");
                }, () -> closed.add("admission"));
        assertThatThrownBy(lifetime::close).isInstanceOf(IllegalStateException.class);
        assertThat(closed).containsExactly("native", "plugin");
        lifetime.close();
        assertThat(closed).containsExactly("native", "plugin", "catalog", "admission");
    }
}
