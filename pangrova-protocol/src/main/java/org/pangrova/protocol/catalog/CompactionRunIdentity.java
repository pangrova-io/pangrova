package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.util.HexFormat;

/** Exact original durable Worker maintenance table identity, shared by its admission and original planning owner. */
@Internal
public final class CompactionRunIdentity {
    private CompactionRunIdentity() {}

    /** Returns the original durable table digest using the admitted qualified schema and table name. */
    public static String tableSha256(TableIdentity table, String schema, String name) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {schema, name, table.format(), table.formatTableUuid(),
                table.location(), table.schemaFingerprint()}) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
