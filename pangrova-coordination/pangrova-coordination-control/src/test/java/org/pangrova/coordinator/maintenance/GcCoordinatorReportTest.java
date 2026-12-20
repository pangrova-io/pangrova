package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.maintenance.contract.ExactGcContext;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.maintenance.GcCoordinatorReport.DomainObservation;
import org.pangrova.coordinator.maintenance.PhysicalGcExecutor.Result;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.pangrova.coordinator.maintenance.enums.DomainStatus;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

class GcCoordinatorReportTest {

    @Test
    void totalReclaimedSumsAllDomains() {
        var now = Instant.now();
        var report = new GcCoordinatorReport(Map.of(
                GcDomain.INDEX, completed(3, 2, 0),
                GcDomain.MATERIALIZATION, completed(5, 0, 1),
                GcDomain.FILE, completed(7, 0, 0),
                GcDomain.SNAPSHOT, completed(4, 0, 0),
                GcDomain.DATASET, completed(8, 0, 0)), now, now.plusSeconds(10));
        assertEquals(29, report.totalReclaimed());
        assertEquals(8, report.datasetArtifactsReclaimed());
        assertEquals(3, report.indexOrphaned());
        assertEquals(2, report.indexPurged());
        assertEquals(1, report.materializationFailed());
    }

    @Test
    void isEmptyTrueWhenNoWorkAndNoFailures() {
        var now = Instant.now();
        assertTrue(new GcCoordinatorReport(emptyObservations(), now, now).isEmpty());
    }

    @Test
    void isEmptyFalseWhenWorkDone() {
        var now = Instant.now();
        var observations = emptyObservations();
        observations.put(GcDomain.INDEX, completed(1, 0, 0));
        assertFalse(new GcCoordinatorReport(observations, now, now).isEmpty());
    }

    @Test
    void isEmptyFalseWhenResourceCollectionFailed() {
        var now = Instant.now();
        var observations = emptyObservations();
        observations.put(GcDomain.MATERIALIZATION, completed(0, 0, 1));
        assertFalse(new GcCoordinatorReport(observations, now, now).isEmpty());
    }

    @Test
    void isEmptyFalseWhenAnyDomainPassFailed() {
        var now = Instant.now();
        for (GcDomain domain : GcDomain.values()) {
            var observations = emptyObservations();
            observations.put(domain, DomainObservation.withoutResult(DomainStatus.FAILED));
            var report = new GcCoordinatorReport(observations, now, now);
            assertFalse(report.isEmpty());
            assertTrue(report.observations().get(domain).result().isEmpty());
        }
    }

    @Test
    void totalReclaimedDoesNotOverflowAtIntLimit() {
        var now = Instant.now();
        var observations = emptyObservations();
        observations.put(GcDomain.INDEX, completed(Integer.MAX_VALUE, Integer.MAX_VALUE, 0));
        var report = new GcCoordinatorReport(observations, now, now);
        assertEquals(2L * Integer.MAX_VALUE, report.totalReclaimed());
    }

    @Test
    void durationComputesCorrectly() {
        var start = Instant.now();
        var end = start.plusSeconds(30);
        var report = new GcCoordinatorReport(emptyObservations(), start, end);
        assertEquals(Duration.ofSeconds(30), report.duration());
    }

    @Test
    void negativeCountersRejected() {
        assertThrows(IllegalArgumentException.class, () -> new Result(-1, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new Result(0, -1, 0));
        assertThrows(IllegalArgumentException.class, () -> new Result(0, 0, -1));
    }

    @Test
    void nullTimestampsRejected() {
        assertThrows(NullPointerException.class, () ->
                new GcCoordinatorReport(emptyObservations(), null, Instant.now()));
        assertThrows(NullPointerException.class, () ->
                new GcCoordinatorReport(emptyObservations(), Instant.now(), null));
    }

    @Test
    void reportRejectsMissingDomainsAndIllegalCounters() {
        var now = Instant.now();
        var observations = emptyObservations();
        observations.remove(GcDomain.FILE);
        assertThrows(IllegalArgumentException.class, () -> new GcCoordinatorReport(observations, now, now));
        observations.put(GcDomain.FILE, completed(1, 1, 0));
        assertThrows(IllegalArgumentException.class, () -> new GcCoordinatorReport(observations, now, now));
    }

    @Test
    void completedStateRequiresKnownCounts() {
        assertThrows(IllegalArgumentException.class, () ->
                DomainObservation.withoutResult(DomainStatus.COMPLETED));
        assertThrows(IllegalArgumentException.class, () ->
                new DomainObservation(DomainStatus.NOT_RUN, Optional.of(new Result(0, 0, 0))));
    }

    @Test
    void observationsAreImmutable() {
        var now = Instant.now();
        var observations = emptyObservations();
        var report = new GcCoordinatorReport(observations, now, now);
        observations.clear();
        assertEquals(GcDomain.values().length, report.observations().size());
        assertThrows(UnsupportedOperationException.class, () -> report.observations().clear());
    }

    @Test
    void settingsDefaultsAreValid() {
        var settings = GcCoordinatorSettings.defaults();
        assertEquals(Duration.ofDays(1), settings.retentionFor(GcDomain.INDEX).orElseThrow());
        assertEquals(Duration.ofDays(1), settings.retentionFor(GcDomain.MATERIALIZATION).orElseThrow());
        assertTrue(settings.retentionFor(GcDomain.FILE).isEmpty());
        assertTrue(settings.retentionFor(GcDomain.DATASET).isEmpty());
        // Only domains with a periodic maintenance grant are scheduled.
        assertEquals(2, settings.domainPriority().size());
    }

    @Test
    void settingsRejectsNonPositiveRetention() {
        assertThrows(IllegalArgumentException.class, () -> new GcCoordinatorSettings(
                java.util.Map.of(GcDomain.INDEX, Duration.ofSeconds(-1)), List.of(GcDomain.INDEX)));
        assertThrows(IllegalArgumentException.class, () -> new GcCoordinatorSettings(
                java.util.Map.of(GcDomain.INDEX, Duration.ZERO), List.of(GcDomain.INDEX)));
    }

    @Test
    void settingsRejectsScheduledDomainWithoutRetention() {
        assertThrows(IllegalArgumentException.class, () -> new GcCoordinatorSettings(
                java.util.Map.of(GcDomain.INDEX, Duration.ofHours(1)),
                List.of(GcDomain.INDEX, GcDomain.MATERIALIZATION)));
    }

    @Test
    void settingsRejectsEmptyDomainPriority() {
        assertThrows(IllegalArgumentException.class, () -> new GcCoordinatorSettings(
                java.util.Map.of(GcDomain.INDEX, Duration.ofHours(1)), List.of()));
    }

    @Test
    void settingsRejectsDuplicateDomains() {
        assertThrows(IllegalArgumentException.class, () -> new GcCoordinatorSettings(
                java.util.Map.of(GcDomain.INDEX, Duration.ofHours(1)),
                List.of(GcDomain.INDEX, GcDomain.INDEX)));
    }

    @Test
    void settingsDomainPriorityIsImmutable() {
        var settings = GcCoordinatorSettings.defaults();
        assertThrows(UnsupportedOperationException.class, () -> settings.domainPriority().add(GcDomain.INDEX));
    }

    @Test
    void exactGcContextRejectsBlankCycleId() {
        assertThrows(IllegalArgumentException.class, () ->
                new ExactGcContext(Instant.now(), java.util.OptionalLong.empty(), ""));
        assertThrows(IllegalArgumentException.class, () ->
                new ExactGcContext(Instant.now(), java.util.OptionalLong.empty(), "  "));
    }

    @Test
    void exactGcContextAcceptsValidInputs() {
        var ctx = new ExactGcContext(Instant.now(), java.util.OptionalLong.of(42), "gc-123");
        assertEquals("gc-123", ctx.cycleId());
        assertEquals(42, ctx.leaderEpoch().orElseThrow());
    }

    private static DomainObservation completed(int collected, int purged, int failed) {
        return DomainObservation.completed(new Result(collected, purged, failed));
    }

    private static Map<GcDomain, DomainObservation> emptyObservations() {
        var observations = new EnumMap<GcDomain, DomainObservation>(GcDomain.class);
        for (GcDomain domain : GcDomain.values()) observations.put(domain, completed(0, 0, 0));
        return observations;
    }
}
