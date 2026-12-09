package org.pangrova.client.jdbc;

import org.pangrova.client.jdbc.exception.PangrovaSQLException;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.exception.PangrovaServerException;

import java.sql.SQLException;

/** Maps the shared client protocol errors once for JDBC statement and lifecycle operations. */
final class JdbcExceptions {
    private JdbcExceptions() {}

    /** SQLSTATE for a transport-classified failure; the Pangrova code carries the precise condition. */
    private static final String GENERAL_ERROR = "HY000";

    static SQLException toSqlException(Exception e) {
        if (e instanceof PangrovaConnectionException ace) {
            return classified(ace, "08001");
        }
        if (e instanceof PangrovaProtocolException ape) {
            return classified(ape, "08P01");
        }
        if (e instanceof PangrovaServerException ase) {
            return classified(ase, GENERAL_ERROR);
        }
        if (e instanceof PangrovaClientException acl) {
            return classified(acl, GENERAL_ERROR);
        }
        return new SQLException("Query execution failed: " + e.getMessage(), e);
    }

    /** Keeps the code in the message for text consumers and as data for programmatic ones. */
    private static SQLException classified(PangrovaClientException failure, String sqlState) {
        return new PangrovaSQLException("[" + failure.errorCode() + "] " + failure.getMessage(),
                sqlState, failure.errorCode(), null, failure);
    }
}
