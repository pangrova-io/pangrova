// SPDX-License-Identifier: Apache-2.0
package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LanceQualityPartitionBudgetTest {
    @Test
    void extentAndOrdinaryPagesUseTheSameBoundAsTheirTaskRoster() {
        for (boolean blob : new boolean[] {true, false}) {
            var pin = new LanceQualityPin(6, 64, 65, "01".repeat(32), "02".repeat(32), "03".repeat(32), blob);
            var decoded = LanceQualityPin.decode(pin.bytes());
            assertEquals(pin, decoded);
            int limit = blob ? 128 : 256;
            LanceQualityTaskContract.requirePartitionBudget(decoded, limit);
            assertThrows(IllegalArgumentException.class, () -> LanceQualityTaskContract.requirePartitionBudget(decoded, limit + 1));
            assertThrows(IllegalArgumentException.class, () -> LanceQualityTaskContract.requirePartitionBudget(decoded, 0));
        }
    }

    @Test
    void aSharedModeByteDoesNotAuthorizeAnIndexPinOrUnboundedHistory() {
        var pin = new LanceQualityPin(1, 1, 2, "01".repeat(32), "02".repeat(32), "03".repeat(32), true);
        var indexed = ByteString.copyFromUtf8("LBN1").concat(pin.bytes().substring(4));
        assertThrows(IllegalArgumentException.class, () -> LanceQualityPin.decode(indexed));
        assertThrows(IllegalArgumentException.class, () -> new LanceQualityPin(
                1, 65, 66, pin.originalPin(), pin.fingerprint(), pin.manifest(), true));
    }
}
