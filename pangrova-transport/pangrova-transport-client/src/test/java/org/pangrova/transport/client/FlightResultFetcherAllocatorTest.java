/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.transport.client;

import org.pangrova.transport.client.security.ResultTransportSecurity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

/**
 * Validates P2-7: the {@link FlightResultFetcher} Arrow allocator upper bound is a
 * configurable hard cap (defaulting to 512 MiB), so client-side result buffering
 * cannot grow unbounded and can be tuned per deployment.
 */
class FlightResultFetcherAllocatorTest {

    private static final long MIB = 1024L * 1024L;

    @Test
    void defaultAllocatorLimitIs512MiB() {
        try (FlightResultFetcher fetcher = new FlightResultFetcher()) {
            assertThat(fetcher.allocatorLimitBytes()).isEqualTo(512 * MIB);
            assertThat(fetcher.maxFlightMessageBytes()).isEqualTo(ResultFlightLimits.MAXIMUM_MESSAGE_BYTES);
        }
    }

    @Test
    void configuredAllocatorLimitIsHonored() {
        try (FlightResultFetcher fetcher = new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), 64 * MIB)) {
            assertThat(fetcher.allocatorLimitBytes()).isEqualTo(64 * MIB);
            assertThat(fetcher.maxFlightMessageBytes()).isEqualTo(64 * MIB);
        }
    }

    @Test
    void incomingMessageLimitCanOnlyTightenTheAdmittedBounds() {
        try (var fetcher = new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), 64 * MIB, 32 * 1024)) {
            assertThat(fetcher.maxFlightMessageBytes()).isEqualTo(32 * 1024);
        }
        assertThatThrownBy(() -> new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), MIB, 2 * 1024 * 1024))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), 512 * MIB,
                Integer.MAX_VALUE)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nonPositiveAllocatorLimitRejected() {
        assertThatThrownBy(() -> new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("allocatorLimitBytes");
    }

    @Test
    void expiredCallerDeadlineDoesNotWaitForFlightIdleTimeout() {
        assertThat(FlightResultFetcher.readWaitNanos(
                System.currentTimeMillis() - 1)).isZero();
    }

    @Test
    void callerDeadlineBoundsEachFlightBatchRead() {
        long remainingNanos = FlightResultFetcher.readWaitNanos(
                System.currentTimeMillis() + 1_000);
        assertThat(remainingNanos).isPositive()
                .isLessThanOrEqualTo(java.util.concurrent.TimeUnit.SECONDS.toNanos(1));
        assertThat(FlightResultFetcher.readWaitNanos(Long.MAX_VALUE))
                .isEqualTo(java.util.concurrent.TimeUnit.SECONDS.toNanos(120));
    }
}
