package org.pangrova.connector.paimon.handle;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.exception.ConnectorException;

/**
 * Stable physical identity of a Paimon table.
 *
 * <p>The SDK may synthesize {@code uuid()} from the table name and earliest schema time, so
 * the identity combines the UUID, the location, and a schema fingerprint. Comparing it before a
 * write or replay fences a same-name table that was dropped and recreated.</p>
 */
public final class PaimonTableIdentity {

    private PaimonTableIdentity() {}

    /**
     * Reconstructs an explicit physical identity at the SDK boundary. Identifier.create parses
     * dollar suffixes as system/branch decorations. Do not send such literal names through
     * another catalog implementation until its typed round-trip has been qualified.
     */
    public static Identifier physicalIdentifier(Catalog catalog, String schema, String name) {
        if (name.indexOf('$') >= 0 && catalog.getClass() != FileSystemCatalog.class) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Paimon catalog has not qualified literal dollar table names");
        }
        return new Identifier(schema, name, null, null);
    }

    /** Loads a physical identity without interpreting any decorated SDK spelling. */
    public static Table loadPhysical(Catalog catalog, String schema, String name)
            throws Catalog.TableNotExistException {
        return loadFresh(catalog, physicalIdentifier(catalog, schema, name));
    }

    /**
     * Resolves authoritative metadata after evicting the SDK's name cache.
     * A peer may have renamed, recreated or altered the table since this catalog last read it.
     * In particular, SDK uuid() can read the new creation time while a cached table retains
     * the old schema; that mixed observation must never become a new write/read binding.
     */
    public static Table loadFresh(org.apache.paimon.catalog.Catalog catalog,
            org.apache.paimon.catalog.Identifier identifier)
            throws org.apache.paimon.catalog.Catalog.TableNotExistException {
        catalog.invalidateTable(identifier);
        return catalog.getTable(identifier);
    }

    /** Identifies one exact SDK table and its immutable snapshot metadata. */
    public static String snapshotIdentity(FileStoreTable table, Snapshot snapshot) {
        // The SDK may synthesize uuid() from the name and earliest schema time.
        // The actual manifest metadata remains part of the physical identity.
        return Sha256Digests.sha256Hex(table.uuid() + "\0" + table.location() + "\0"
                + (snapshot == null ? "EMPTY" : snapshot.toJson()));
    }

    /** Fingerprints the schema fields, primary keys and partition keys. */
    public static String schemaFingerprint(TableSchema schema) {
        StringBuilder canonical = new StringBuilder("paimon-schema:").append(schema.id());
        for (DataField field : schema.fields()) {
            canonical.append('|').append(field.id()).append(':').append(field.name())
                    .append(':').append(field.type().asSQLString());
        }
        for (String primaryKey : schema.primaryKeys()) {
            canonical.append("|pk:").append(primaryKey);
        }
        for (String partition : schema.partitionKeys()) {
            canonical.append("|p:").append(partition);
        }
        return Sha256Digests.sha256Hex(canonical.toString());
    }

    /**
     * Requires the freshly loaded table to be the exact table captured by the write handle.
     *
     * @param table             freshly loaded SDK table
     * @param tableUuid         identity captured when the write was planned
     * @param tableLocation     location captured when the write was planned
     * @param schemaFingerprint schema captured when the write was planned
     * @param operation         operation name used in the failure message
     * @return the fresh table as a {@link FileStoreTable}
     * @throws ConnectorException if the table was replaced, moved, or had its schema changed
     */
    public static FileStoreTable requireSame(Table table, String tableUuid, String tableLocation,
            String schemaFingerprint, String operation) {
        if (!(table instanceof FileStoreTable fileStore)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    operation + " requires a physical Paimon FileStoreTable");
        }
        if (!fileStore.uuid().equals(tableUuid)
                || !fileStore.location().toString().equals(tableLocation)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    operation + " target table identity changed since the write was planned: "
                            + fileStore.location());
        }
        if (!schemaFingerprint(fileStore.schema()).equals(schemaFingerprint)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    operation + " target schema changed since the write was planned: "
                            + fileStore.location());
        }
        return fileStore;
    }
}
