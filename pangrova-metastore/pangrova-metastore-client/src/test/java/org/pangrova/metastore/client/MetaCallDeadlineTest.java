package org.pangrova.metastore.client;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class MetaCallDeadlineTest {
    @Test
    void actualForwardWallJumpShortensSdkTimeoutAndNeverReanchors() throws Exception {
        var wall = new AtomicReference<>(Instant.EPOCH);
        var monotonic = new AtomicLong();
        var deadline = samePrivateDeadline(wall, monotonic, Instant.EPOCH.plusSeconds(20), Duration.ofSeconds(10));
        assertEquals(Duration.ofSeconds(10).toNanos(), deadline.remainingNanos());
        wall.set(Instant.EPOCH.plusSeconds(18));
        monotonic.set(Duration.ofSeconds(1).toNanos());
        assertEquals(Duration.ofSeconds(2).toNanos(), deadline.remainingNanos());
        wall.set(Instant.EPOCH.plusSeconds(18));
        monotonic.set(Duration.ofSeconds(2).toNanos());
        assertEquals(Duration.ofSeconds(1).toNanos(), deadline.remainingNanos());
        deadline.limit(Instant.EPOCH.plusSeconds(100));
        assertEquals(Duration.ofSeconds(1).toNanos(), deadline.remainingNanos());
        monotonic.set(Duration.ofSeconds(3).toNanos());
        assertExpired(deadline);
    }

    @Test
    void narrowerCutAndRegressingWallFailClosedWithoutReanchor() throws Exception {
        var wall = new AtomicReference<>(Instant.EPOCH);
        var monotonic = new AtomicLong();
        var deadline = samePrivateDeadline(wall, monotonic, Instant.EPOCH.plusSeconds(20), Duration.ofSeconds(10));
        wall.set(Instant.EPOCH.plusSeconds(2));
        monotonic.set(Duration.ofSeconds(2).toNanos());
        deadline.limit(Instant.EPOCH.plusSeconds(4));
        assertEquals(Duration.ofSeconds(2).toNanos(), deadline.remainingNanos());
        wall.set(Instant.EPOCH.plusSeconds(1));
        assertExpired(deadline);
        wall.set(Instant.EPOCH.plusSeconds(2));
        assertExpired(deadline);
        var expired = samePrivateDeadline(new AtomicReference<>(Instant.EPOCH), new AtomicLong(),
                Instant.EPOCH.plusSeconds(1), Duration.ofSeconds(10));
        assertThrows(StatusRuntimeException.class, () -> expired.limit(Instant.EPOCH));
        assertExpired(expired);
        var farFuture = samePrivateDeadline(new AtomicReference<>(Instant.EPOCH), new AtomicLong(),
                Instant.MAX, Duration.ofSeconds(10));
        assertEquals(Duration.ofSeconds(10).toNanos(), farFuture.remainingNanos());
    }

    private static void assertExpired(MetaCallDeadline deadline) {
        assertEquals(Status.Code.DEADLINE_EXCEEDED,
                assertThrows(StatusRuntimeException.class, deadline::remainingNanos).getStatus().getCode());
    }

    // Exercise the actual same private constructor/remaining algorithm without changing the machine wall clock.
    private static MetaCallDeadline samePrivateDeadline(AtomicReference<Instant> wall, AtomicLong monotonic,
            Instant absolute, Duration cap) throws Exception {
        var constructor = MetaCallDeadline.class.getDeclaredConstructor(Instant.class, Duration.class,
                Supplier.class, LongSupplier.class);
        constructor.setAccessible(true);
        return constructor.newInstance(absolute, cap, (Supplier<Instant>) wall::get,
                (LongSupplier) monotonic::get);
    }
}
