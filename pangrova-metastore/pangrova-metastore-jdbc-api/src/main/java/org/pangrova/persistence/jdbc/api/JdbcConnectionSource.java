package org.pangrova.persistence.jdbc.api;

import org.pangrova.common.api.annotation.Internal;

import java.sql.Connection;
import java.sql.SQLException;

/** Opens a caller-owned connection without exposing the shared pool or its mutable configuration. */
@Internal
@FunctionalInterface
public interface JdbcConnectionSource {
    Connection open() throws SQLException;
}
