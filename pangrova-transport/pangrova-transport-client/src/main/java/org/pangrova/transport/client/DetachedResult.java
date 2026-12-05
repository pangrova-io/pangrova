package org.pangrova.transport.client;

import org.pangrova.common.client.result.ResultEndpoint;

import java.util.Objects;

/**
 * Resume authority for a detached result stream.
 *
 * <p>The producer retains the unconsumed remainder of a detached attempt until the token expires
 * or the result is resumed. Reopening resumes from the producer's recorded detach position; the
 * transport never promises exactly-once delivery across a detach.</p>
 *
 * @param endpoint        result endpoint that retained the detached attempt
 * @param token           opaque producer-signed resume token
 * @param deadlineEpochMs read deadline the resumed cursor must still honour
 */
public record DetachedResult(ResultEndpoint endpoint, String token, long deadlineEpochMs) {

    public DetachedResult {
        Objects.requireNonNull(endpoint, "endpoint");
        Objects.requireNonNull(token, "token");
        if (token.isEmpty()) {
            throw new IllegalArgumentException("Detached result requires its resume token");
        }
    }
}
