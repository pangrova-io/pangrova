package org.pangrova.coordinator.maintenance;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for GC coordinator report and settings.
 */
class GcCoordinatorReportTest {

    @Test
    void totalReclaimedSumsAllDomains() {
        var now = Instant.now();
        var report = new GcCoordinatorReport(3, 2, 5, 1, 7, 4, now, now.plusSeconds(10));
        assertEquals(21, report.totalReclaimed());
    }

    @Test
    void isEmptyTrueWhenNoWorkAndNoFailures() {
        var now = Instant.now();
        var report = new GcCoordinatorReport(0, 0, 0, 0, 0, 0, now, now);
        assertTrue(report.isEmpty());
    }

    @Test
    void isEmptyFalseWhenWorkDone() {
        var now = Instant.now();
        var report = new GcCoordinatorReport(1, 0, 0, 0, 0, 0, now, now);
        assertFalse(report.isEmpty());
    }

    @Test
    void isEmptyFalseWhenFailures() {
        var now = Instant.now();
        var report = new GcCoordinatorReport(0, 0, 0, 1, 0, 0, now, now);
        assertFalse(report.isEmpty());
    }

    @Test
    void durationComputesCorrectly() {
        var start = Instant.now();
        var end = start.plusSeconds(30);
        var report = new GcCoordinatorReport(0, 0, 0, 0, 0, 0, start, end);
        assertEquals(Duration.ofSeconds(30), report.duration());
    }

    @Test
    void skippedReportIsEmpty() {
        var now = Instant.now();
        var report = GcCoordinatorReport.skipped(now);
        assertTrue(report.isEmpty());
        assertEquals(Duration.ZERO, report.duration());
    }

    @Test
    void negativeCountersRejected() {
        var now = Instant.now();
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorReport(-1, 0, 0, 0, 0, 0, now, now));
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorReport(0, -1, 0, 0, 0, 0, now, now));
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorReport(0, 0, -1, 0, 0, 0, now, now));
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorReport(0, 0, 0, -1, 0, 0, now, now));
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorReport(0, 0, 0, 0, -1, 0, now, now));
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorReport(0, 0, 0, 0, 0, -1, now, now));
    }

    @Test
    void nullTimestampsRejected() {
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorReport(0, 0, 0, 0, 0, 0, null, Instant.now()));
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorReport(0, 0, 0, 0, 0, 0, Instant.now(), null));
    }

    @Test
    void settingsDefaultsAreValid() {
        var settings = GcCoordinatorSettings.defaults();
        assertEquals(Duration.ofHours(1), settings.retention());
        assertEquals(4, settings.domainPriority().size());
    }

    @Test
    void settingsRejectsNegativeRetention() {
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorSettings(Duration.ofSeconds(-1),
                        List.of(PhysicalGcExecutor.GcDomain.INDEX)));
    }

    @Test
    void settingsRejectsEmptyDomainPriority() {
        assertThrows(IllegalArgumentException.class, () ->
                new GcCoordinatorSettings(Duration.ofHours(1), List.of()));
    }

    @Test
    void settingsDomainPriorityIsImmutable() {
        var settings = GcCoordinatorSettings.defaults();
        assertThrows(UnsupportedOperationException.class, () ->
                settings.domainPriority().add(PhysicalGcExecutor.GcDomain.INDEX));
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
}
