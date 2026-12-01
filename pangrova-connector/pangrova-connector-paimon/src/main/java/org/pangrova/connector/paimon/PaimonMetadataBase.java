package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;

/** Fences metadata selection to the captured physical table, not its decorated relation spelling. */
final class PaimonMetadataBase {
    private PaimonMetadataBase() { }

    /**
     * Controlled discovery checks the captured schema before and after selection.
     * An ordinary selector may re-observe a later schema of the same physical table; an
     * already-selected read verifies its immutable objects. UUID and location are always mandatory.
     */
    static FileStoreTable requireCurrent(Catalog catalog, PaimonTableHandle captured, boolean requireCapturedSchema) {
        try {
            var source = PaimonTableIdentity.loadPhysical(catalog, captured.schemaName(), captured.tableName());
            if (!(source instanceof FileStoreTable table)
                    || !captured.tableUuid().equals(table.uuid())
                    || !captured.tableLocation().equals(table.location().toString())) {
                throw new IllegalStateException(
                        "Paimon metadata base physical identity changed (incarnation changed or location moved)");
            }
            if (requireCapturedSchema
                    && !captured.schemaFingerprint().equals(PaimonTableIdentity.schemaFingerprint(table.schema()))) {
                throw new IllegalStateException("Paimon metadata base schema changed during selection");
            }
            return table;
        } catch (Catalog.TableNotExistException missing) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Selected Paimon metadata base is unavailable", missing);
        }
    }
}
