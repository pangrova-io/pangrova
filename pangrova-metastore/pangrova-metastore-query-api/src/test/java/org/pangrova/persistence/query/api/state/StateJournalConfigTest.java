package org.pangrova.persistence.query.api.state;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link StateJournalConfig} record validation and defaults.
 */
class StateJournalConfigTest {

    @Test
    void defaultBufferLimits() {
        var config = StateJournalConfig.DEFAULTS;
        assertEquals(100, config.flushIntervalMs());
        assertEquals(50, config.batchSize());
        assertEquals(50_000, config.maxResidentEvents());
    }

    @Test
    void explicitBufferLimits() {
        var config = new StateJournalConfig(200, 100, 50_000);
        assertEquals(200, config.flushIntervalMs());
        assertEquals(100, config.batchSize());
        assertEquals(50_000, config.maxResidentEvents());
    }

    @Test
    void zeroFlushIntervalRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new StateJournalConfig(0, 50, 50_000));
    }

    @Test
    void negativeFlushIntervalRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new StateJournalConfig(-1, 50, 50_000));
    }

    @Test
    void zeroBatchSizeRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new StateJournalConfig(100, 0, 50_000));
    }

    @Test
    void rejectsNegativeBatchSize() {
        assertThrows(IllegalArgumentException.class, () -> new StateJournalConfig(100, -1, 50_000));
    }

    @Test
    void equalityAndHashCode() {
        var a = new StateJournalConfig(100, 50, 50_000);
        var b = new StateJournalConfig(100, 50, 50_000);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }

    @Test
    void nonPositiveResidentEventLimitRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new StateJournalConfig(100, 50, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new StateJournalConfig(100, 50, -1));
    }
}
