package org.pangrova.testing.integration.e2e.speculation;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;

/** Test-only comparison with an already observed provider request, not a request parser for storage. */
final class OriginalVersionQuery {
    private OriginalVersionQuery() {}

    static boolean selects(String rawQuery, String expected) {
        if (rawQuery == null || expected == null || expected.isEmpty()) return false;
        boolean found = false;
        try {
            for (String part : rawQuery.split("&", -1)) {
                int separator = part.indexOf('=');
                String name = separator < 0 ? part : part.substring(0, separator);
                if (!decode(name).equals("versionId")) continue;
                if (found || !name.equals("versionId") || separator < 0
                        || !decode(part.substring(separator + 1)).equals(expected)) return false;
                found = true;
            }
        } catch (IllegalArgumentException malformedEscape) {
            return false;
        }
        return found;
    }

    private static String decode(String component) {
        // A raw URI query here is not an HTML form. An opaque provider identifier may really contain '+'.
        return URLDecoder.decode(component.replace("+", "%2B"), StandardCharsets.UTF_8);
    }
}
