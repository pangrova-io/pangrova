package org.pangrova.streaming.format.json;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.Optional;
import org.pangrova.common.api.annotation.Internal;

/** Only an explicitly typed source timestamp may become event-time evidence. */
@Internal
public final class SourceEventTime {
    private SourceEventTime() { }

    public static Optional<Instant> milliseconds(JsonNode node) {
        return read(node, Instant::ofEpochMilli);
    }

    public static Optional<Instant> seconds(JsonNode node) {
        return read(node, Instant::ofEpochSecond);
    }

    private static Optional<Instant> read(JsonNode node, java.util.function.LongFunction<Instant> convert) {
        if (node == null || !node.isIntegralNumber() || !node.canConvertToLong()) {
            return Optional.empty();
        }
        try {
            return Optional.of(convert.apply(node.longValue()));
        } catch (DateTimeException invalid) {
            return Optional.empty();
        }
    }
}
