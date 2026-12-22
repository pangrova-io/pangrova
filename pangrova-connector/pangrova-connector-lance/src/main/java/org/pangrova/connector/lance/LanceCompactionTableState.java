package org.pangrova.connector.lance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;

import java.util.HexFormat;

/** Re-encodes a same-schema physical rewrite using the original connector metadata codec. */
@Internal
public final class LanceCompactionTableState {
    private LanceCompactionTableState() {}

    /** Produces the exact next connector payload without changing table identity or logical data. */
    public static SourceTableState replacement(LanceCompactionAuthority.Admission original,
            LanceCompactionVerifiedClosure.Observed observed) {
        var source = original.source();
        var base = LanceCatalogStore.decode(source.table());
        var hex = HexFormat.of();
        if (observed.version() != Math.addExact(base.version(), 1)
                || observed.rows() != base.rowCount()
                || !Sha256Digests.equalSha256(observed.schemaSha256(), hex.formatHex(source.reference().schemaSha256()))
                || !Sha256Digests.equalSha256(observed.parentManifestSha256(),
                        hex.formatHex(source.reference().manifestSha256()))) {
            throw new IllegalArgumentException("Lance compaction replacement differs from its original table");
        }
        return LanceCatalogStore.state(new LanceTableHandle(base.catalog(), base.tenantId(), base.table(),
                base.tableId(),
                base.datasetUri(), base.columns(), base.properties(), base.schemaFence(), observed.version(),
                Math.addExact(base.revision(), 1), observed.rows()));
    }
}
