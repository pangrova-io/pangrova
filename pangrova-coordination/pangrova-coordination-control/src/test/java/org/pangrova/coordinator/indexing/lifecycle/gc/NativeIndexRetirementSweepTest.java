package org.pangrova.coordinator.indexing.lifecycle.gc;

import org.junit.jupiter.api.Test;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredPublication;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeIndexRetirementSweepTest {
    private static final String TENANT = "qualified";
    private static final Instant CUTOFF = Instant.EPOCH;

    @Test
    void onlyTheQualifiedTenantCanReachTheExistingReservation() {
        var calls = new ArrayList<String>();
        var original = publication(TENANT);
        new NativeIndexRetirementSweep(store(original, calls), authority()).run(CUTOFF, () -> {});
        assertThat(calls).containsExactly("poll", "lock", "reserve");

        calls.clear();
        var foreign = new NativeIndexRetirementSweep(store(publication("unqualified"), calls), authority());
        assertThatThrownBy(() -> foreign.run(CUTOFF, () -> {})).isInstanceOf(SecurityException.class);
        assertThat(calls).containsExactly("poll");
    }

    private static NativeRetiredPublication publication(String tenant) {
        return new NativeRetiredPublication(tenant, "index", 1, "pin", "job", "source", "snapshot", "a".repeat(64));
    }

    private static NativeIndexRetirementSweep.OriginalRetirementRoute authority() {
        return new NativeIndexRetirementSweep.OriginalRetirementRoute() {
            @Override public String tenantId() { return TENANT; }

            @Override public ObjectLocation requireOriginal(NativeRetiredPublication publication) {
                throw new AssertionError("This regression must not open object storage");
            }
        };
    }

    private static IndexMetadataStore store(NativeRetiredPublication publication, List<String> calls) {
        return IndexMetadataStore.class.cast(Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "pollNativeRetiredPublications" -> {
                        assertThat(args).containsExactly(TENANT, CUTOFF, 8);
                        calls.add("poll");
                        yield List.of(publication);
                    }
                    case "withIndexLifecycleLock" -> {
                        assertThat(args[0]).isEqualTo(publication.indexId());
                        calls.add("lock");
                        ((Runnable) args[1]).run();
                        yield null;
                    }
                    case "reserveNativeRetirementAttempt" -> {
                        assertThat(args[0]).isEqualTo(publication);
                        calls.add("reserve");
                        yield false;
                    }
                    default -> throw new AssertionError("Unexpected call: " + method.getName());
                }));
    }
}
