package org.pangrova.client.jdbc;

import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.exception.PangrovaServerException;

import java.sql.SQLException;

/** Maps the shared client protocol errors once for JDBC statement and lifecycle operations. */
final class JdbcExceptions {
    private JdbcExceptions() {}

    static SQLException toSqlException(Exception e) {
        if (e instanceof PangrovaConnectionException ace) {
            return new SQLException("[" + ace.errorCode() + "] " + ace.getMessage(), "08001", ace);
        }
        if (e instanceof PangrovaProtocolException ape) {
            return new SQLException("[" + ape.errorCode() + "] " + ape.getMessage(), "08P01", ape);
        }
        if (e instanceof PangrovaServerException ase) {
            return new SQLException("[" + ase.errorCode() + "] " + ase.getMessage(), "HY000", ase);
        }
        if (e instanceof PangrovaClientException acl) {
            return new SQLException("[" + acl.errorCode() + "] " + acl.getMessage(), acl);
        }
        return new SQLException("Query execution failed: " + e.getMessage(), e);
    }
}
