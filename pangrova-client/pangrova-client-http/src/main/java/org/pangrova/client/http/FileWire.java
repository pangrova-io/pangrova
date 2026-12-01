package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;

import java.io.IOException;
import java.net.URI;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;

/** Strict public FILE control wire decoding; no provider or authorization logic. */
final class FileWire {
    static final int GRANT_BYTES = 64 * 1024;
    static final int METADATA_BYTES = 64 * 1024;
    static final int LIST_BYTES = 4 * 1024 * 1024;
    static final int MAX_PAGE_SIZE = 1000;
    private static final int MAX_PAGE_TOKEN_CHARS = 8192;

    private FileWire() {}

    static AuthorizedFileRequest grant(byte[] bytes, FileTransportConfig config, String path, String operation) {
        try {
            JsonNode json = object(bytes);
            if (!path.equals(textAllowEmpty(json, "path")) || !operation.equals(text(json, "operation"))) {
                throw invalid();
            }
            URI origin = config.approvedOrigin(URI.create(text(json, "workerUrl")));
            var grant = new AuthorizedFileRequest(origin, text(json, "descriptor"), text(json, "signature"),
                    Instant.ofEpochMilli(exactLong(json, "expiresAtEpochMillis")));
            grant.remaining(config.timeout());
            return grant;
        } catch (IOException | IllegalArgumentException | DateTimeException failure) {
            throw invalid();
        }
    }

    static FileStat metadata(byte[] bytes, FileLocation location) {
        try {
            FileStat stat = stat(object(bytes));
            if (!location.path().equals(stat.path())) throw invalid();
            return stat;
        } catch (IOException | IllegalArgumentException | DateTimeException failure) {
            throw invalid();
        }
    }

    static FileListing listing(byte[] bytes, String prefix, String previousToken, int pageSize) {
        try {
            JsonNode root = object(bytes);
            JsonNode raw = root.get("files");
            if (raw == null || !raw.isArray() || raw.size() > pageSize) throw invalid();
            var files = new ArrayList<FileStat>(raw.size());
            var seen = new HashSet<String>();
            for (JsonNode entry : raw) {
                FileStat stat = stat(entry);
                String path = stat.path();
                if (!seen.add(path) || (!prefix.isEmpty() && !path.equals(prefix)
                        && !path.startsWith(prefix + "/"))) {
                    throw invalid();
                }
                files.add(stat);
            }
            String token = optionalText(root, "nextPageToken");
            requirePageToken(token);
            if (token != null && Objects.equals(previousToken, token)) throw invalid();
            return new FileListing(files, token);
        } catch (IOException | IllegalArgumentException | DateTimeException failure) {
            throw invalid();
        }
    }

    static void requirePageToken(String token) {
        if (token != null && (token.isBlank() || token.length() > MAX_PAGE_TOKEN_CHARS)) {
            throw new IllegalArgumentException("Invalid FILE page token");
        }
    }

    private static FileStat stat(JsonNode json) {
        String path = RelativeObjectPath.require(text(json, "path"));
        return new FileStat(path, exactLong(json, "size"), Instant.parse(text(json, "lastModified")),
                optionalText(json, "etag"), optionalText(json, "contentType"),
                optionalText(json, "providerVersion"), optionalText(json, "md5"),
                optionalText(json, "immutableVersionId"));
    }

    private static JsonNode object(byte[] bytes) throws IOException {
        JsonNode node = JsonMapperFactory.reader().readTree(bytes);
        if (node == null || !node.isObject()) throw invalid();
        return node;
    }

    private static long exactLong(JsonNode object, String key) {
        JsonNode value = object.get(key);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToLong()) throw invalid();
        return value.longValue();
    }

    private static String optionalText(JsonNode object, String key) {
        JsonNode node = object.get(key);
        if (node == null) throw invalid();
        return node.isNull() ? null : text(object, key);
    }

    private static String text(JsonNode object, String key) {
        String value = textAllowEmpty(object, key);
        if (value.isBlank()) throw invalid();
        return value;
    }

    private static String textAllowEmpty(JsonNode object, String key) {
        JsonNode node = object.get(key);
        if (node == null || !node.isTextual()
                || node.textValue().codePoints().anyMatch(FileWire::invalidCodePoint)) throw invalid();
        return node.textValue();
    }

    private static boolean invalidCodePoint(int codePoint) {
        return Character.isISOControl(codePoint)
                || (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE);
    }

    static byte[] json(Map<String, Object> body) {
        try {
            return JsonMapperFactory.writer().writeValueAsBytes(body);
        } catch (IOException failure) {
            throw new IllegalArgumentException("Could not encode FILE request");
        }
    }

    static void requireStatus(int actual, int expected) {
        if (actual >= HttpStatusCodes.BAD_REQUEST) {
            throw new PangrovaProtocolException("FILE_HTTP_" + actual,
                    "FILE service rejected the operation with HTTP " + actual, actual);
        }
        if (actual != expected) {
            throw BoundedHttpExchange.invalidResponse("FILE service did not complete the requested operation", actual);
        }
    }

    static RuntimeException invalid() {
        return BoundedHttpExchange.invalidResponse("FILE reply differs from the requested contract", -1);
    }
}
