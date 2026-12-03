package org.pangrova.client.http;

import org.pangrova.client.http.constants.HttpStatusCodes;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.exception.PangrovaServerException;

import java.net.http.HttpResponse;

/**
 * Validates HTTP responses and maps error payloads to client exceptions.
 * Package-private helper extracted from {@link PangrovaRestClient}.
 */
final class RestResponseHandler {

    private final ObjectMapper objectMapper;

    RestResponseHandler(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * Deserializes a response body into the requested type.
     *
     * @param body         the raw response body
     * @param responseType target type
     * @param context      human-readable request description for error messages
     * @param <T>          response type
     * @return the deserialized response object
     */
    <T> T deserialize(String body, Class<T> responseType, String context) {
        try {
            return objectMapper.readValue(body, responseType);
        } catch (JsonProcessingException | IllegalArgumentException e) {
            throw new PangrovaProtocolException(
                    "DESERIALIZATION_FAILED",
                    "Failed to deserialize response for " + context, HttpStatusCodes.OK, e);
        }
    }

    /**
     * Verifies the response status is 2xx, mapping error responses to exceptions.
     *
     * @param response the HTTP response to check
     */
    void check(HttpResponse<String> response) {
        check(response.statusCode(), response.body(), true);
    }

    /** Bounded control responses retain typed errors without echoing malformed response bodies. */
    void checkBounded(HttpResponse<byte[]> response) {
        int status = response.statusCode();
        if (status < HttpStatusCodes.OK || status >= HttpStatusCodes.MULTIPLE_CHOICES) {
            check(status, new String(response.body(), java.nio.charset.StandardCharsets.UTF_8), false);
        }
    }

    private void check(int statusCode, String body, boolean includeRawFallback) {
        if (statusCode >= HttpStatusCodes.OK && statusCode < HttpStatusCodes.MULTIPLE_CHOICES) {
            return;
        }
        if (statusCode >= HttpStatusCodes.INTERNAL_SERVER_ERROR) {
            throw parseServerError(statusCode, body, includeRawFallback);
        }
        if (statusCode >= HttpStatusCodes.BAD_REQUEST) {
            throw parseClientHttpError(statusCode, body, includeRawFallback);
        }
        throw new PangrovaProtocolException("UNEXPECTED_STATUS",
                "Unexpected HTTP status " + statusCode + (includeRawFallback ? ": " + body : ""), statusCode);
    }

    private PangrovaServerException parseServerError(int statusCode, String body, boolean includeRawFallback) {
        try {
            ErrorDetail error = readError(body);
            return new PangrovaServerException(error.errorCode(), error.message(), statusCode);
        } catch (JsonProcessingException | IllegalArgumentException e) {
            return new PangrovaServerException("SERVER_ERROR",
                    "HTTP " + statusCode + (includeRawFallback ? ": " + body : ""), statusCode,
                    includeRawFallback ? e : null);
        }
    }

    private PangrovaClientException parseClientHttpError(int statusCode, String body, boolean includeRawFallback) {
        try {
            ErrorDetail error = readError(body);
            return new PangrovaClientException(error.errorCode(), error.message());
        } catch (JsonProcessingException | IllegalArgumentException e) {
            return new PangrovaProtocolException("HTTP_" + statusCode,
                    "HTTP " + statusCode + (includeRawFallback ? ": " + body : ""), statusCode,
                    includeRawFallback ? e : null);
        }
    }

    private ErrorDetail readError(String body) throws JsonProcessingException {
        ErrorDetail error = objectMapper.readValue(body, ErrorDetail.class);
        if (error == null || error.errorCode() == null || error.errorCode().isBlank() || error.message() == null) {
            throw new IllegalArgumentException("Error response must contain an error code and message");
        }
        return error;
    }
}
