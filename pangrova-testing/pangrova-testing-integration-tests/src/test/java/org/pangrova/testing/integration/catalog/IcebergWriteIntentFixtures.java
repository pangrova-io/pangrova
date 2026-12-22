package org.pangrova.testing.integration.catalog;

import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;

/** Projects test journal rows into the same neutral contract as the production host. */
final class IcebergWriteIntentFixtures {
    private IcebergWriteIntentFixtures() {}

    static IcebergOriginalWriteIntent originalIntent(WriteCommitEntry entry) {
        return IcebergOriginalWriteIntent.of(entry.catalogName(), entry.tableName(), entry.writeMode(),
                entry.commitContext(), entry.fragments());
    }

    static IcebergOriginalWriteIntent planIntent(WriteCommitEntry entry) {
        return IcebergOriginalWriteIntent.of(entry.catalogName(), entry.tableName(), entry.writeMode(),
                entry.commitContext(), java.util.List.of());
    }
}
