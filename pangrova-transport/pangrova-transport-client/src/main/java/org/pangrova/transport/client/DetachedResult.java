package org.pangrova.transport.client;

import org.pangrova.common.client.result.ResultEndpoint;

import java.util.Objects;

/**
 * Resume authority for a detached result stream.
 *
 * <p>The producer retains the unconsumed remainder of a detached attempt until the token expires
 * or the result is resumed. Reopening is strictly forward: it starts at the first batch the
 * producer has not handed out and never repeats one it has. Batches already delivered to this
 * process but not surfaced by the reader are discarded when the detached stream closes, so the
 * transport never promises exactly-once delivery across a detach. An attempt whose last batch has
 * already left the producer is complete, and detaching it is refused.</p>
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
