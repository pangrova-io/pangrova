package org.pangrova.client.http;

import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.file.MultipartPart;
import org.pangrova.client.http.file.MultipartReceipt;
import org.pangrova.client.http.constants.HttpStatusCodes;
import org.pangrova.client.http.constants.FileTime;
import org.pangrova.client.http.enums.HttpExchangePurpose;
import org.pangrova.client.http.enums.ProviderUrlMode;
import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.net.URI;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Strict public FILE control wire decoding; no provider or authorization logic. */
final class FileWire {
    static final int GRANT_BYTES = 64 * 1024;
    static final int METADATA_BYTES = 64 * 1024;
    static final int LIST_BYTES = 4 * 1024 * 1024;
    private static final int MAX_PAGE_TOKEN_CHARS = 8192;
    private static final int MAX_ASCII = 127;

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

    static ProviderUrl providerUrl(byte[] bytes, FileLocation location, ProviderUrlMode mode, long ttlSeconds) {
        try {
            JsonNode json = object(bytes);
            if (!location.path().equals(text(json, "path")) || !mode.wire().equals(text(json, "mode"))) {
                throw invalid();
            }
            Instant received = Instant.now();
            long expiryMillis = exactLong(json, "expiresAtEpochMillis");
            if (expiryMillis < 1 || expiryMillis > FileTime.MAX_EPOCH_MILLIS) throw invalid();
            Instant expiry = Instant.ofEpochMilli(expiryMillis);
            if (!expiry.isAfter(received) || expiry.isAfter(received.plusSeconds(ttlSeconds))) throw invalid();
            return new ProviderUrl(URI.create(text(json, "url")), location, mode, expiry);
        } catch (IOException | IllegalArgumentException | DateTimeException malformed) {
            throw invalid();
        }
    }

    static URI stageUrl(byte[] bytes, URI request, FileLocation location) {
        try {
            URI url = URI.create(text(object(bytes), "url"));
            String prefix = "/v1/stage-files/";
            String path = url.getRawPath();
            if (url.getRawUserInfo() != null || url.getRawFragment() != null || path == null
                    || !path.startsWith(prefix) || !origin(url).equals(origin(request))) throw invalid();
            String id = path.substring(prefix.length());
            if (!UUID.fromString(id).toString().equals(id)) throw invalid();
            String query = url.getRawQuery();
            if (query == null || !query.startsWith("path=") || query.indexOf('&') >= 0
                    || !location.path().equals(decodeQueryValue(query.substring("path=".length())))) throw invalid();
            return url;
        } catch (IOException | IllegalArgumentException | URISyntaxException malformed) {
            throw invalid();
        }
    }

    private static URI origin(URI uri) throws URISyntaxException {
        return FileTransportConfig.canonicalOrigin(new URI(uri.getScheme(), null, uri.getHost(), uri.getPort(),
                null, null, null), true);
    }

    private static String decodeQueryValue(String encoded) throws IOException {
        byte[] bytes = new byte[encoded.length()];
        int used = 0;
        for (int index = 0; index < encoded.length(); index++) {
            char next = encoded.charAt(index);
            if (next == '%') {
                if (index + 2 >= encoded.length()) throw invalid();
                int high = Character.digit(encoded.charAt(++index), 16);
                int low = Character.digit(encoded.charAt(++index), 16);
                if (high < 0 || low < 0) throw invalid();
                bytes[used++] = (byte) ((high << 4) | low);
            } else {
                if (next > MAX_ASCII) throw invalid();
                bytes[used++] = (byte) (next == '+' ? ' ' : next);
            }
        }
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes, 0, used)).toString();
    }

    static MultipartReceipt multipartReceipt(byte[] bytes, AuthorizedFileRequest grant, FileLocation location,
            long total, String mime) {
        try {
            JsonNode json = object(bytes);
            if (!grant.descriptor().equals(text(json, "descriptor"))
                    || !grant.signature().equals(text(json, "signature"))) throw invalid();
            return MultipartReceipt.begin(location, text(json, "uploadId"), total, exactLong(json, "partSize"),
                    exactLong(json, "expiresAtEpochMillis"), mime);
        } catch (IOException | IllegalArgumentException | IllegalStateException failure) {
            throw invalid();
        }
    }

    static MultipartPart multipartPart(byte[] bytes, int number, long size, String sourceDigest) {
        try {
            JsonNode json = object(bytes);
            if (exactLong(json, "partNumber") != number || exactLong(json, "size") != size) throw invalid();
            return new MultipartPart(number, text(json, "etag"), size, sourceDigest);
        } catch (IOException | IllegalArgumentException failure) {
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

    static boolean multipartPartNotAdmitted(byte[] bytes) {
        try {
            var payload = JsonMapperFactory.reader()
                    .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(bytes);
            return payload != null && payload.isObject() && payload.size() == 3
                    && "FILE-0008".equals(payload.path("error_code").textValue())
                    && "USER_ERROR".equals(payload.path("error_type").textValue())
                    && payload.path("message").isTextual();
        } catch (IOException invalid) {
            return false;
        }
    }

    static void requireStatus(int actual, int expected) {
        if (actual >= HttpStatusCodes.BAD_REQUEST) {
            throw new PangrovaProtocolException(ClientFailureCode.UNEXPECTED_FILE_STATUS.code(),
                    "FILE service rejected the operation with HTTP " + actual, actual);
        }
        if (actual != expected) {
            throw BoundedHttpExchange.invalidResponse(HttpExchangePurpose.FILE,
                    "FILE service did not complete the requested operation", actual);
        }
    }

    static RuntimeException invalid() {
        return BoundedHttpExchange.invalidResponse(HttpExchangePurpose.FILE,
                "FILE reply differs from the requested contract", -1);
    }
}
