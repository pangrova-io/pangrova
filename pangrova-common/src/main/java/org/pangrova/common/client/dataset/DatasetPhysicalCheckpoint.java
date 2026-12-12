package org.pangrova.common.client.dataset;

import org.pangrova.common.crypto.Sha256Digests;

import java.util.regex.Pattern;

/** Immutable candidate application position in one original physical member, never a read grant. */
public record DatasetPhysicalCheckpoint(String planSha256, String memberId, long confirmedPosition,
                                        boolean exhausted) {
    private static final String PREFIX = "physical-locator-checkpoint-v1:";
    private static final Pattern TOKEN = Pattern.compile(PREFIX
            + "([0-9a-f]{64}):([0-9a-f]{64}):(-1|0|[1-9][0-9]{0,18}):([01])");

    public DatasetPhysicalCheckpoint {
        if (!Sha256Digests.isSha256Hex(planSha256) || !Sha256Digests.isSha256Hex(memberId)
                || confirmedPosition < -1) {
            throw new IllegalArgumentException("Invalid physical Dataset checkpoint");
        }
    }

    public String token() {
        return PREFIX + planSha256 + ":" + memberId + ":" + confirmedPosition + ":" + (exhausted ? "1" : "0");
    }

    /** Restores only the canonical shared physical checkpoint version. */
    public static DatasetPhysicalCheckpoint fromToken(String token) {
        if (token == null) throw new IllegalArgumentException("Missing physical Dataset checkpoint");
        var match = TOKEN.matcher(token);
        if (!match.matches()) throw new IllegalArgumentException("Invalid physical Dataset checkpoint token");
        return new DatasetPhysicalCheckpoint(match.group(1), match.group(2), Long.parseLong(match.group(3)),
                "1".equals(match.group(4)));
    }
}
