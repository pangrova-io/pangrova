package org.pangrova.connector.paimon;

import java.util.Map;
import java.util.Optional;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

/** Read-only connector for catalog-enrolled publications. Workers only consume admitted Native splits. */
final class PaimonServingConnector implements Connector {
    private final Optional<PaimonServingReads> reads;

    PaimonServingConnector(String name, Map<String, String> config, Optional<PaimonServingCatalog> authority) {
        PaimonObjectStoreCatalog.route(config);
        reads = authority.map(host -> new PaimonServingReads(name, config, host));
    }

    @Override public ConnectorMetadata getMetadata(ConnectorSession session) { return coordinator(); }
    @Override public ConnectorSplitManager getSplitManager() { return coordinator(); }
    @Override public ConnectorPageSourceProvider getPageSourceProvider() {
        return (transaction, session, split, table, columns, dynamic) -> {
            throw new UnsupportedOperationException("Paimon accepted files require a version-aware Native task");
        };
    }

    private PaimonServingReads coordinator() {
        return reads.orElseThrow(() -> new IllegalStateException("Paimon serving metadata requires the Coordinator"));
    }
}
