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

    @Test
    void routeValidationAndOriginalExactPageHandoffPrecedeProviderIo() {
        var original = publication(TENANT);
        var route = ObjectLocation.forRoot("retirement-route", org.pangrova.common.enums.StorageType.S3,
                "s3://fixture-bucket/retired", "http://127.0.0.1:1", "us-east-1",
                java.util.Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                java.util.Map.of("path-style-access", "true"));
        var revision = route.exactRevision("object", "original-version", 1);
        for (boolean correctRoute : List.of(true, false)) {
            var calls = new ArrayList<String>();
            var output = new org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredOutput(
                    new org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeOutputCursor("page", "object"),
                    (correctRoute ? "s3://fixture-bucket/" : "s3://foreign-bucket/") + revision.objectKey(),
                    "b".repeat(64), revision);
            var page = List.of(output);
            var store = IndexMetadataStore.class.cast(Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                    new Class<?>[] {IndexMetadataStore.class}, (proxy, method, args) -> switch (method.getName()) {
                        case "pollNativeRetiredPublications" -> List.of(original);
                        case "withIndexLifecycleLock" -> {
                            ((Runnable) args[1]).run();
                            yield null;
                        }
                        case "reserveNativeRetirementAttempt" -> true;
                        case "readPendingNativeOutputs" -> {
                            calls.add("page");
                            yield java.util.Optional.of(page);
                        }
                        case "reserveNativeOutputReclaim" -> {
                            calls.add("handoff");
                            assertThat(args[0]).isEqualTo(original);
                            assertThat(args[2]).isEqualTo(page);
                            yield false;
                        }
                        default -> throw new AssertionError("Unexpected call: " + method.getName());
                    }));
            var authority = new NativeIndexRetirementSweep.OriginalRetirementRoute() {
                @Override public String tenantId() { return TENANT; }
                @Override public ObjectLocation requireOriginal(NativeRetiredPublication publication) {
                    calls.add("route");
                    return route;
                }
            };
            new NativeIndexRetirementSweep(store, authority).run(CUTOFF, () -> {});
            assertThat(calls).containsExactlyElementsOf(correctRoute ? List.of("page", "route", "handoff")
                    : List.of("page", "route"));
        }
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
