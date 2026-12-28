package org.pangrova.execution.api.ownership;

import java.nio.charset.StandardCharsets;
import java.util.Optional;
import org.pangrova.common.api.annotation.Internal;

/** An execution owner and its process incarnation, independent of an individual execution token. */
@Internal
public record ExecutionProcess(String ownerId, String incarnation) {
    private static final String PREFIX = "process:";

    public ExecutionProcess {
        requirePart(ownerId);
        requirePart(incarnation);
    }

    private static void requirePart(String part) {
        if (part == null || part.isBlank() || part.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(part)) {
            throw new IllegalArgumentException("Invalid execution process identity");
        }
    }

    /** Length framing keeps distinct pairs separate even when either field contains separators. */
    public String leaseHolderId() {
        return PREFIX + ownerId.length() + ":" + ownerId + incarnation;
    }

    /** A logical, unbound holder has no process identity. Invalid process records fail closed. */
    public static Optional<ExecutionProcess> fromLeaseHolder(String holderId) {
        if (!holderId.startsWith(PREFIX)) return Optional.empty();
        int separator = holderId.indexOf(':', PREFIX.length());
        if (separator > PREFIX.length()) {
            int length = Integer.parseInt(holderId, PREFIX.length(), separator, 10);
            int start = separator + 1;
            if (length > 0 && length < holderId.length() - start) {
                var owner = new ExecutionProcess(holderId.substring(start, start + length),
                        holderId.substring(start + length));
                if (owner.leaseHolderId().equals(holderId)) return Optional.of(owner);
            }
        }
        throw new IllegalArgumentException("Invalid execution process holder");
    }
}
