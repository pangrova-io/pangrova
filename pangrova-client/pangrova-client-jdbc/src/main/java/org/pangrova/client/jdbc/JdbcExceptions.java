package org.pangrova.client.jdbc;

import org.pangrova.client.jdbc.exception.PangrovaSQLException;
import org.pangrova.client.jdbc.exception.PangrovaSQLTimeoutException;
import org.pangrova.client.jdbc.exception.QueryCancelledException;
import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.transport.client.exception.TransportConnectionException;
import org.pangrova.transport.client.exception.TransportException;

import java.sql.SQLException;
import java.util.EnumSet;
import java.util.Optional;

/** Maps the shared client and transport error codes once for JDBC statement and lifecycle operations. */
final class JdbcExceptions {
    private JdbcExceptions() {}

    private static final String SQLSTATE_GENERAL = "HY000";
    private static final String SQLSTATE_AUTHORIZATION = "28000";
    private static final String SQLSTATE_CANCELLED = "HY008";
    private static final String SQLSTATE_CONNECTION = "08001";
    private static final String SQLSTATE_CONNECTION_LOST = "08006";
    private static final String SQLSTATE_PROTOCOL = "08P01";
    private static final String SQLSTATE_TIMEOUT = "HYT00";

    /** Codes whose JDBC contract is a timeout, so callers may keep catching {@code SQLTimeoutException}. */
    private static final EnumSet<ClientFailureCode> TIMEOUT_CODES = EnumSet.of(
            ClientFailureCode.REQUEST_TIMEOUT,
            ClientFailureCode.QUERY_STATUS_DEADLINE_EXCEEDED,
            ClientFailureCode.TRANSPORT_TIMED_OUT,
            ClientFailureCode.TRANSPORT_QUERY_DEADLINE_EXCEEDED,
            ClientFailureCode.STAGE_IMPORT_WAIT_TIMEOUT);

    static SQLException toSqlException(Exception e) {
        if (e instanceof PangrovaClientException failure) {
            return classified(failure);
        }
        return new SQLException("Query execution failed: " + e.getMessage(), e);
    }

    /** Keeps the code in the message for text consumers and as data for programmatic ones. */
    private static SQLException classified(PangrovaClientException failure) {
        String message = labelled(failure.errorCode(), failure.getMessage());
        Optional<ClientFailureCode> code = failure.failureCode();
        if (code.isPresent()) {
            return build(code.orElseThrow(), message, failure.errorCode(), failure);
        }
        // A Coordinator domain code declares its own SQLSTATE family, which only the server can know.
        Optional<String> declared = PangrovaErrorCode.find(failure.errorCode()).map(PangrovaErrorCode::sqlState);
        String sqlState = declared.orElseGet(() ->
                failure instanceof PangrovaConnectionException ? SQLSTATE_CONNECTION
                        : failure instanceof PangrovaProtocolException ? SQLSTATE_PROTOCOL : SQLSTATE_GENERAL);
        return new PangrovaSQLException(message, sqlState, failure.errorCode(), null, failure);
    }

    /** A result-stream failure carries a transport code rather than the client exception hierarchy. */
    static SQLException transportFailure(TransportException failure) {
        String code = failure.transportErrorCode();
        String message = labelled(code, failure.getMessage());
        Optional<ClientFailureCode> resolved = ClientFailureCode.find(code);
        if (resolved.isPresent()) {
            return build(resolved.orElseThrow(), message, code, failure);
        }
        return new PangrovaSQLException(message,
                failure instanceof TransportConnectionException ? SQLSTATE_CONNECTION : SQLSTATE_GENERAL,
                code, null, failure);
    }

    /** A driver-detected deadline, keeping the SQLSTATE of a timeout in one place. */
    static PangrovaSQLTimeoutException timeout(String message, ClientFailureCode code, Throwable cause) {
        return new PangrovaSQLTimeoutException(message, sqlState(code), code.code(), null, cause);
    }

    /** A Coordinator-confirmed cancellation, so its SQLSTATE matches a locally detected one. */
    static QueryCancelledException cancelled(String queryId) {
        return new QueryCancelledException(queryId, sqlState(ClientFailureCode.QUERY_CANCELLED));
    }

    /** A driver-reported condition, so its code and SQLSTATE come from the same catalog entry. */
    static SQLException failure(String message, ClientFailureCode code, Throwable cause) {
        return build(code, message, code.code(), cause);
    }

    private static String labelled(String code, String message) {
        return "[" + code + "] " + message;
    }

    private static SQLException build(ClientFailureCode code, String message, String errorCode,
            Throwable cause) {
        String sqlState = sqlState(code);
        return TIMEOUT_CODES.contains(code)
                ? new PangrovaSQLTimeoutException(message, sqlState, errorCode, null, cause)
                : new PangrovaSQLException(message, sqlState, errorCode, null, cause);
    }

    /**
     * The SQLSTATE family of a locally produced condition.
     *
     * <p>A switch expression over the whole catalog, so a new {@link ClientFailureCode} cannot reach a
     * JDBC caller until an explicit family has been chosen for it here.</p>
     */
    private static String sqlState(ClientFailureCode code) {
        return switch (code) {
            case CONNECTION_FAILED, CONNECTION_REFUSED, CONNECTION_TIMEOUT, DNS_RESOLUTION_FAILED,
                    // The endpoint answered but refused to affirm its own health, which is the condition
                    // a caller probes for before deciding the server is usable.
                    HEALTH_CHECK_FAILED,
                    TRANSPORT_CONNECTION_FAILED, TRANSPORT_UNAVAILABLE, TRANSPORT_TLS_REQUIRED,
                    TRANSPORT_TLS_CONFIGURATION_INVALID -> SQLSTATE_CONNECTION;
            case CONNECTION_INTERRUPTED, TRANSPORT_IDLE_TIMEOUT, TRANSPORT_LIFECYCLE_FAILED,
                    TRANSPORT_ERROR -> SQLSTATE_CONNECTION_LOST;
            case REQUEST_TIMEOUT, QUERY_STATUS_DEADLINE_EXCEEDED, TRANSPORT_TIMED_OUT,
                    TRANSPORT_QUERY_DEADLINE_EXCEEDED, STAGE_IMPORT_WAIT_TIMEOUT -> SQLSTATE_TIMEOUT;
            case INTERRUPTED, QUERY_CANCELLED, QUERY_OBSERVATION_INTERRUPTED, TRANSPORT_CANCELLED,
                    STAGE_IMPORT_WAIT_INTERRUPTED, METADATA_CANCEL_UNCONFIRMED -> SQLSTATE_CANCELLED;
            case TRANSPORT_UNAUTHORIZED, TRANSPORT_UNAUTHENTICATED -> SQLSTATE_AUTHORIZATION;
            case RESULT_ENDPOINT_MISSING, INVALID_QUERY_RESULT_DISPOSITION, DECODE_FAILED,
                    TRANSPORT_RESULT_SCHEMA_MISMATCH, TRANSPORT_RESULT_SCHEMA_MISSING,
                    TRANSPORT_RESULT_DETACH_MISSING, TRANSPORT_RESULT_CARDINALITY_MISMATCH,
                    DATASET_READ_CARDINALITY_MISMATCH,
                    // The peer answered in a way its own published contract does not allow, which is a
                    // wire defect regardless of which exchange observed it.
                    INVALID_FILE_RESPONSE, INVALID_BLOB_WINDOW, INVALID_DATASET_METADATA_RESPONSE,
                    INVALID_DATASET_READ_RESPONSE,
                    INVALID_QUERY_DIAGNOSTICS_RESPONSE, INVALID_SQL_SESSION_RESPONSE, INVALID_CANCEL_RESPONSE,
                    INVALID_QUERY_STATUS_RESPONSE, INVALID_QUERY_RECOVERY_RESPONSE,
                    INVALID_SERVER_INFO_RESPONSE,
                    INVALID_CATALOG_METADATA_RESPONSE, INVALID_LINEAGE_RESPONSE, INVALID_STAGE_IMPORT_RESPONSE,
                    UNEXPECTED_HTTP_STATUS, UNEXPECTED_FILE_STATUS, SERIALIZATION_FAILED,
                    DESERIALIZATION_FAILED -> SQLSTATE_PROTOCOL;
            case TRANSPORT_NOT_FOUND, DATASET_READ_FAILED, DATASET_RETENTION_EXPIRED, FILE_STREAM_FAILED,
                    FILE_STREAM_CLOSE_FAILED, CATALOG_SCHEMA_MANIFEST_LIMIT, TRANSPORT_RESOURCE_EXHAUSTED,
                    // The peer broke its promise about a result, which is neither a protocol defect nor a
                    // connection failure; the code tells the caller which one it was.
                    RESULT_UNAVAILABLE,
                    // A client-side materialization bound, so the caller's limit was hit rather than the
                    // stream being malformed.
                    RESULT_ROW_LIMIT_EXCEEDED,
                    // A complete response that exceeded the client's admitted byte bound: the caller's
                    // limit was reached, so this is not a defect in what the peer sent.
                    CONTROL_RESPONSE_LIMIT_EXCEEDED,
                    // A server fault the peer reported without a classifiable code, so nothing more
                    // specific than a general error is honest.
                    SERVER_ERROR_UNPARSEABLE -> SQLSTATE_GENERAL;
        };
    }
}
