package org.pangrova.query.api.session;

import org.pangrova.common.api.annotation.Experimental;

/** Read-only SQL session authority used during query admission. */
@Experimental
@FunctionalInterface
public interface SqlSessionRevisionReader {
    /** Reads the current exact revision; stale or expired sessions cannot admit new work. */
    SqlSessionState current(SqlSessionState.Owner owner, SqlSessionState.Selection expected);
}
