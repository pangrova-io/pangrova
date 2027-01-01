package org.pangrova.testing.testkit.file;

import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.regex.Pattern;

/** Bounded parser for the actual SDK fixture's tiny retention XML; no external entities. */
final class ExactVersionRetentionFixtureBody {
    private static final Pattern MODE = Pattern.compile("<Mode>COMPLIANCE</Mode>");
    private static final Pattern DATE = Pattern.compile("<RetainUntilDate>([^<]+)</RetainUntilDate>");

    private ExactVersionRetentionFixtureBody() {}

    static Instant read(HttpExchange exchange) throws IOException {
        byte[] raw = exchange.getRequestBody().readNBytes(8193);
        String xml = new String(raw, StandardCharsets.UTF_8);
        var date = DATE.matcher(xml);
        if (raw.length > 8192 || !MODE.matcher(xml).find() || !date.find()) {
            throw new IOException("Expected bounded COMPLIANCE retention XML");
        }
        return Instant.parse(date.group(1));
    }
}
