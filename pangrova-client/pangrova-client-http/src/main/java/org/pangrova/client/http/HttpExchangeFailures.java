package org.pangrova.client.http;

import org.pangrova.common.client.enums.ClientFailureCode;

import java.net.ConnectException;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpTimeoutException;

/**
 * The one mapping from a JDK HTTP exchange failure onto the shared client failure catalog.
 *
 * <p>Callers classify through {@code ClientFailureCode}, so a code minted here that is not a catalog
 * member silently leaves endpoint fail-over, query-deadline attribution and JDBC SQLSTATE resolution.
 * Both HTTP paths (the retried control request and the bounded one-shot exchange) must agree, otherwise
 * the same network condition means two different things depending on which API surface an SDK caller
 * happened to use.</p>
 */
final class HttpExchangeFailures {
    private HttpExchangeFailures() {}

    /** Resolves the catalog code for a request that produced no response. */
    static ClientFailureCode catalogCode(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof HttpConnectTimeoutException) return ClientFailureCode.CONNECTION_TIMEOUT;
            if (cause instanceof HttpTimeoutException) return ClientFailureCode.REQUEST_TIMEOUT;
            if (cause instanceof ConnectException) return ClientFailureCode.CONNECTION_REFUSED;
            if (cause instanceof UnknownHostException) return ClientFailureCode.DNS_RESOLUTION_FAILED;
        }
        return ClientFailureCode.CONNECTION_FAILED;
    }

    /** Names the failing peer without repeating the code that the exception already carries. */
    static String detail(ClientFailureCode code, URI uri) {
        String target = uri.getHost() + ":" + uri.getPort();
        return switch (code) {
            case CONNECTION_TIMEOUT -> "connection to " + target + " did not establish in time";
            case REQUEST_TIMEOUT -> "request to " + target + " exceeded its deadline";
            case CONNECTION_REFUSED -> "connection to " + target + " was refused";
            case DNS_RESOLUTION_FAILED -> "host " + uri.getHost() + " could not be resolved";
            default -> "connection to " + target + " failed";
        };
    }
}
