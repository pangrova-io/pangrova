package org.pangrova.connector.api.metadata;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class NativeDatasetFileLimitsTest {
    @Test
    void retainsOrdinaryExactBounds() {
        var limits = new NativeDatasetFileLimits(64L * 1024 * 1024, 1024 * 1024, 4L * 1024 * 1024);
        assertEquals(64L * 1024 * 1024, limits.maximumFileBytes());
        assertEquals(1024 * 1024, limits.maximumTransactionBytes());
        assertEquals(4L * 1024 * 1024, limits.writerCacheBytes());
    }

    @Test
    void acceptsTheFullRepresentableTotal() {
        var fileMajor = new NativeDatasetFileLimits(Long.MAX_VALUE - 1, 1, Long.MAX_VALUE - 1);
        assertEquals(Long.MAX_VALUE, Math.addExact(fileMajor.maximumFileBytes(), fileMajor.maximumTransactionBytes()));
        var transactionMajor = new NativeDatasetFileLimits(1, Long.MAX_VALUE - 1, 1);
        assertEquals(Long.MAX_VALUE,
                Math.addExact(transactionMajor.maximumFileBytes(), transactionMajor.maximumTransactionBytes()));
    }

    @Test
    void rejectsOnlyUnrepresentableOrInvalidBounds() {
        var overflow = assertThrows(ArithmeticException.class,
                () -> new NativeDatasetFileLimits(Long.MAX_VALUE, 1, 1));
        assertEquals("long overflow", overflow.getMessage());
        assertThrows(ArithmeticException.class, () -> new NativeDatasetFileLimits(1, Long.MAX_VALUE, 1));
        assertThrows(IllegalArgumentException.class, () -> new NativeDatasetFileLimits(0, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new NativeDatasetFileLimits(1, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new NativeDatasetFileLimits(1, 1, 0));
        assertThrows(IllegalArgumentException.class, () -> new NativeDatasetFileLimits(1, 1, 2));
    }
}
