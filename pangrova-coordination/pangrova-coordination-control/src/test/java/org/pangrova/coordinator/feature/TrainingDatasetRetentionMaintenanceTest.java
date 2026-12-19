package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TrainingDatasetRetentionMaintenanceTest {
    private static final Instant NOW = Instant.parse("2026-12-11T03:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    private static final long BUDGET = 250L;

    @Test
    void unavailablePrivateIntakeDoesNotStarveReaderDrainedManifestReclamation() {
        var fixture = new Fixture();
        fixture.intakeUnavailable = true;
        fixture.retired = 2;
        var maintenance = fixture.maintenance();

        assertFalse(maintenance.poll());
        assertEquals(List.of("intake", "retired", "retired", "retired"), fixture.events);
        assertEquals(0, fixture.retired);

        fixture.intakeUnavailable = false;
        fixture.intake = 1;
        fixture.events.clear();
        assertFalse(maintenance.poll());
        assertEquals(0, fixture.intake);
        assertTrue(fixture.events.contains("intake"));
    }

    @Test
    void unavailableRetiredManifestDoesNotBlockIndependentIntakeOrDueVersions() {
        var fixture = new Fixture();
        fixture.retiredUnavailable = true;
        fixture.intake = 2;
        fixture.due.add(key("first"));
        var maintenance = fixture.maintenance();

        assertFalse(maintenance.poll());
        assertEquals(0, fixture.intake);
        assertEquals(List.of(key("first")), fixture.finished);
        assertEquals(1, fixture.events.stream().filter("retired"::equals).count());
    }

    @Test
    void boundedPassYieldsOnlyBetweenCompleteVersionsAndContinuesNextPoll() {
        var fixture = new Fixture();
        fixture.due.addAll(List.of(key("first"), key("second"), key("third")));
        fixture.versionCostNanos = BUDGET + 1;
        var maintenance = fixture.maintenance();

        assertTrue(maintenance.poll());
        assertEquals(List.of(key("first")), fixture.finished);
        assertEquals(List.of(key("second"), key("third")), fixture.due);
        assertTrue(maintenance.poll());
        assertEquals(List.of(key("first"), key("second")), fixture.finished);
        assertFalse(maintenance.poll());
        assertEquals(List.of(key("first"), key("second"), key("third")), fixture.finished);
    }

    @Test
    void failedRetryPersistenceDoesNotAcknowledgeOrBlockIndependentDueVersion() {
        var fixture = new Fixture();
        fixture.due.addAll(List.of(key("first"), key("second")));
        fixture.retireUnavailable = key("first");
        fixture.deferUnavailable = true;
        var maintenance = fixture.maintenance();

        assertFalse(maintenance.poll());
        assertEquals(List.of(key("second")), fixture.finished);
        assertEquals(List.of(key("first")), fixture.due);
        fixture.retireUnavailable = null;
        fixture.deferUnavailable = false;
        assertFalse(maintenance.poll());
        assertEquals(List.of(key("second"), key("first")), fixture.finished);
    }

    @Test
    void slowVersionWithUnavailableRetryUpdateCannotStarveLaterDueVersion() {
        var fixture = new Fixture();
        fixture.due.addAll(List.of(key("first"), key("second"), key("third")));
        fixture.retireUnavailable = key("first");
        fixture.deferUnavailable = true;
        fixture.failureCostNanos = BUDGET + 1;
        fixture.versionCostNanos = BUDGET + 1;
        var maintenance = fixture.maintenance();

        assertTrue(maintenance.poll());
        assertTrue(fixture.finished.isEmpty());
        // The original retry row remains due, but the local bounded pass rotates.
        assertTrue(maintenance.poll());
        assertEquals(List.of(key("second")), fixture.finished);
        assertTrue(maintenance.poll());
        assertEquals(List.of(key("second"), key("third")), fixture.finished);
        assertEquals(List.of(key("first")), fixture.due);
    }

    private static Key key(String name) {
        return new Key(new TrainingDatasetId("tenant", "catalog", "schema", name), 1);
    }

    private static Version terminal(Key key) {
        byte[] schema = {1};
        var definition = new Definition(key,
                new Source("catalog.schema.source", "1", "ICEBERG", "original-table",
                        "s3://bucket/source", "source-schema"),
                List.of("id"), Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema),
                NOW.minusSeconds(1), "retained-owner", TrainingDatasetReadStrategy.SNAPSHOT, "a".repeat(64));
        return new Version(definition, TrainingDatasetState.RETIRED, TrainingDatasetPinState.RELEASED,
                Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static final class Fixture {
        private final List<String> events = new ArrayList<>();
        private final List<Key> due = new ArrayList<>();
        private final List<Key> finished = new ArrayList<>();
        private final AtomicLong nanos = new AtomicLong();
        private int intake;
        private int retired;
        private boolean intakeUnavailable;
        private boolean retiredUnavailable;
        private boolean deferUnavailable;
        private Key retireUnavailable;
        private long versionCostNanos;
        private long failureCostNanos;

        TrainingDatasetRetentionMaintenance maintenance() {
            return new TrainingDatasetRetentionMaintenance(store(), null,
                    (version, claims) -> assertTrue(claims.isEmpty()),
                    version -> { throw new AssertionError("Snapshot cannot resolve an artifact"); },
                    (version, receipts, acknowledge) -> assertTrue(receipts.isEmpty()),
                    CLOCK, nanos::get, BUDGET, BUDGET);
        }

        private TrainingDatasetLifecycleStore store() {
            return (TrainingDatasetLifecycleStore) Proxy.newProxyInstance(
                    TrainingDatasetLifecycleStore.class.getClassLoader(),
                    new Class<?>[]{TrainingDatasetLifecycleStore.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "retentionCandidates" -> List.copyOf(due);
                        case "reclaimExpiredPhysicalManifestIntakes" -> {
                            assertEquals(NOW.minusSeconds(60), args[1]);
                            yield reclaimIntake();
                        }
                        case "reclaimRetiredPhysicalManifests" -> reclaimRetired();
                        case "retire" -> retire((Key) args[0]);
                        case "claimSourceReleases", "artifactReclaimCandidates" -> List.of();
                        case "find" -> Optional.of(terminal((Key) args[0]));
                        case "finishRetirement" -> finish((Key) args[0]);
                        case "deferRetention" -> defer((Key) args[0]);
                        default -> throw new AssertionError("Unexpected ordinary operation " + method.getName());
                    });
        }

        private int reclaimIntake() {
            events.add("intake");
            if (intakeUnavailable) throw new IllegalStateException("Private intake temporarily unavailable");
            if (intake == 0) return 0;
            intake--;
            return 1;
        }

        private int reclaimRetired() {
            events.add("retired");
            if (retiredUnavailable) throw new IllegalStateException("Retired metadata temporarily unavailable");
            if (retired == 0) return 0;
            retired--;
            return 1;
        }

        private Version retire(Key key) {
            if (key.equals(retireUnavailable)) {
                nanos.addAndGet(failureCostNanos);
                throw new IllegalStateException("Version temporarily unavailable");
            }
            return terminal(key);
        }

        private Version finish(Key key) {
            due.remove(key);
            finished.add(key);
            nanos.addAndGet(versionCostNanos);
            return terminal(key);
        }

        private Object defer(Key key) {
            if (deferUnavailable) throw new IllegalStateException("Retry persistence temporarily unavailable");
            due.remove(key);
            return null;
        }
    }
}
