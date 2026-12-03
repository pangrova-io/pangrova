package org.pangrova.persistence.table.api.provider;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.table.api.ownership.TableControlRecord;

import java.sql.Connection;
import java.sql.SQLException;

/** The installed table persistence owner can reserve one new stable registration on a borrowed transaction. */
@Internal
@FunctionalInterface
public interface TableControlRegistrationTransaction {
    /** Inserts a new registration and its normal name reservation and invalidation, never replacing an old owner. */
    void insertFresh(Connection connection, TableControlRecord record) throws SQLException;
}
