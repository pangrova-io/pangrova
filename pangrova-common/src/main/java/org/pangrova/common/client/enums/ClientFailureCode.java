package org.pangrova.common.client.enums;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Every failure code a Pangrova client library can originate on its own behalf.
 *
 * <p>The Coordinator's domain codes are owned by {@code PangrovaErrorCode}; this catalog owns the codes
 * produced locally by the HTTP SDK, the Flight result transport and the JDBC driver before, or
 * independently of, a server response. A constant's name is its wire value, so a producer cannot drift
 * from a consumer and a caller can branch on a resolved constant instead of a string no compiler checks.</p>
 */
public enum ClientFailureCode {

    /** No endpoint could be reached for the configured Coordinator or Worker. */
    CONNECTION_FAILED,
    /** The address resolved but actively refused the connection. */
    CONNECTION_REFUSED,
    /** The connection did not establish within the configured connect budget. */
    CONNECTION_TIMEOUT,
    /** The host name could not be resolved. */
    DNS_RESOLUTION_FAILED,
    /** The Flight layer reported that it could not open a channel. */
    TRANSPORT_CONNECTION_FAILED,
    /** The peer is known but not currently serving. */
    TRANSPORT_UNAVAILABLE,
    /** The Flight method or endpoint does not exist on the peer. */
    TRANSPORT_NOT_FOUND,
    /** The peer accepts only TLS and the client is configured for plaintext. */
    TRANSPORT_TLS_REQUIRED,
    /** The client's own TLS material is unusable, so no attempt can succeed. */
    TRANSPORT_TLS_CONFIGURATION_INVALID,

    /** An established exchange was broken before it completed. */
    CONNECTION_INTERRUPTED,
    /** An idle channel was reclaimed while a result was still open. */
    TRANSPORT_IDLE_TIMEOUT,
    /** A channel or stream could not complete its open/close handshake. */
    TRANSPORT_LIFECYCLE_FAILED,
    /** The transport reported a failure it could not classify more precisely. */
    TRANSPORT_ERROR,

    /** A single HTTP exchange exceeded its budget. */
    REQUEST_TIMEOUT,
    /** The query did not reach a terminal state before the caller's observation deadline. */
    QUERY_STATUS_DEADLINE_EXCEEDED,
    /** The transport exceeded its own call deadline. */
    TRANSPORT_TIMED_OUT,
    /** The Coordinator expired the result read for this query, so a retry re-executes it. */
    TRANSPORT_QUERY_DEADLINE_EXCEEDED,
    /** A staged import did not settle within the caller's wait budget. */
    STAGE_IMPORT_WAIT_TIMEOUT,

    /** The calling thread was interrupted while the client waited. */
    INTERRUPTED,
    /** The query reached a cancelled terminal state. */
    QUERY_CANCELLED,
    /** Status observation was interrupted, so the query state is simply unknown. */
    QUERY_OBSERVATION_INTERRUPTED,
    /** The result stream was cancelled at the transport. */
    TRANSPORT_CANCELLED,
    /** A staged import wait was interrupted. */
    STAGE_IMPORT_WAIT_INTERRUPTED,
    /** A metadata cancellation was issued but its effect could not be confirmed. */
    METADATA_CANCEL_UNCONFIRMED,

    /** Flight authority for the result was revoked, typically because the task ended. */
    TRANSPORT_UNAUTHORIZED,
    /** The client supplied no usable identity for the Flight call. */
    TRANSPORT_UNAUTHENTICATED,

    /** A result the query declared streamable could not be opened. */
    RESULT_UNAVAILABLE,
    /** A successful query carried no result endpoint despite a streaming disposition. */
    RESULT_ENDPOINT_MISSING,
    /** The reported result disposition cannot be consumed by this call path. */
    INVALID_QUERY_RESULT_DISPOSITION,
    /** An Arrow stream frame did not decode against the declared schema. */
    DECODE_FAILED,
    /** The stream schema differs from the schema the query declared. */
    TRANSPORT_RESULT_SCHEMA_MISMATCH,
    /** The stream carried no schema, so its batches cannot be interpreted. */
    TRANSPORT_RESULT_SCHEMA_MISSING,
    /** A detachable result was requested but the peer cannot detach it. */
    TRANSPORT_RESULT_DETACH_MISSING,
    /** The stream returned a row count that contradicts the query's contract. */
    TRANSPORT_RESULT_CARDINALITY_MISMATCH,
    /** A single batch exceeded the row bound the client will materialize. */
    RESULT_ROW_LIMIT_EXCEEDED,
    /** A paged read returned rows for a different relation than requested. */
    DATASET_READ_CARDINALITY_MISMATCH,

    /** A dataset read failed against the storage layer. */
    DATASET_READ_FAILED,
    /** The dataset version the cursor was issued for is no longer retained. */
    DATASET_RETENTION_EXPIRED,
    /** A file stream failed while transferring content. */
    FILE_STREAM_FAILED,
    /** A file stream could not be released, which may leak a remote reader. */
    FILE_STREAM_CLOSE_FAILED,
    /** A catalog schema manifest exceeded the client's bound. */
    CATALOG_SCHEMA_MANIFEST_LIMIT,
    /** The peer is serving but has no capacity for this call right now. */
    TRANSPORT_RESOURCE_EXHAUSTED,

    /**
     * A control-plane response body did not match the contract its endpoint publishes.
     *
     * <p>Each member names the exchange whose decoder rejected the payload, because a caller deciding
     * whether to retry needs to know which contract was broken; the HTTP status is carried separately on
     * the exception rather than encoded into a synthesized, unresolvable code.</p>
     */
    INVALID_FILE_RESPONSE,
    /** A Blob window response did not match the requested exact byte range or manifest. */
    INVALID_BLOB_WINDOW,
    /** A dataset metadata response did not match the version that was requested. */
    INVALID_DATASET_METADATA_RESPONSE,
    /** A paged dataset read returned a body the client cannot interpret as its own cursor state. */
    INVALID_DATASET_READ_RESPONSE,
    /** A diagnostics or history response did not match the requested contract. */
    INVALID_QUERY_DIAGNOSTICS_RESPONSE,
    /** A SQL session response did not match the state machine the driver is driving. */
    INVALID_SQL_SESSION_RESPONSE,
    /** A cancellation response did not confirm the outcome the contract requires. */
    INVALID_CANCEL_RESPONSE,
    /** A query status body was not the owner projection the waiter is contractually owed. */
    INVALID_QUERY_STATUS_RESPONSE,
    /** A recovery receipt could not be replayed as the durable intent it claims. */
    INVALID_QUERY_RECOVERY_RESPONSE,
    /** The advertised server identity or supported REST API range is invalid for this client. */
    INVALID_SERVER_INFO_RESPONSE,
    /** A native catalog metadata response did not match its expected schema or row contract. */
    INVALID_CATALOG_METADATA_RESPONSE,
    /** A lineage response was not the JSON document the contract declares. */
    INVALID_LINEAGE_RESPONSE,
    /** A staged import response did not match the intent that was submitted. */
    INVALID_STAGE_IMPORT_RESPONSE,
    /** A control response was complete but exceeded the byte bound the client will admit. */
    CONTROL_RESPONSE_LIMIT_EXCEEDED,
    /** A status outside the documented range for the call arrived, so no result can be inferred. */
    UNEXPECTED_HTTP_STATUS,
    /** The FILE service answered with a status its own contract does not define. */
    UNEXPECTED_FILE_STATUS,
    /** A request body could not be encoded, so nothing was sent. */
    SERIALIZATION_FAILED,
    /** A response body could not be decoded against the declared type. */
    DESERIALIZATION_FAILED,
    /** The peer returned a server fault whose body carries no classifiable code. */
    SERVER_ERROR_UNPARSEABLE,
    /** The peer answered the health probe with a status that does not affirm health. */
    HEALTH_CHECK_FAILED;

    private static final Map<String, ClientFailureCode> BY_NAME =
            Arrays.stream(values()).collect(Collectors.toUnmodifiableMap(Enum::name, Function.identity()));

    /** The value carried by {@code errorCode()}; identical to the constant name by construction. */
    public String code() {
        return name();
    }

    /**
     * Resolves a code reported by a client operation.
     *
     * @param code the reported value, typically {@code errorCode()}
     * @return the matching constant, or empty when the code belongs to the Coordinator domain instead
     */
    public static Optional<ClientFailureCode> find(String code) {
        return code == null ? Optional.empty() : Optional.ofNullable(BY_NAME.get(code));
    }
}
