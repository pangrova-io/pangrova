package org.pangrova.connector.paimon;

import java.util.Map;
import java.util.function.Function;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import java.util.Optional;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;

/** Catalog-enrolled reads and host-bound maintenance candidates; public maintenance remains gated by the host. */
final class PaimonServingConnector implements Connector {
    private final Optional<PaimonServingReads> reads;
    private final ConnectorOutputHandleCodec outputCodec;

    PaimonServingConnector(String name, Map<String, String> config, Optional<PaimonServingCatalog> authority,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers) {
        this(name, config, authority, compaction, providers, PaimonCompactionAuthority.MowQualification.NONE);
    }

    PaimonServingConnector(String name, Map<String, String> config, Optional<PaimonServingCatalog> authority,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers,
            PaimonCompactionAuthority.MowQualification mow) {
        this(name, config, authority, compaction, providers, mow, Optional.empty());
    }

    PaimonServingConnector(String name, Map<String, String> config, Optional<PaimonServingCatalog> authority,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers,
            PaimonCompactionAuthority.MowQualification mow,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        this(name, config, authority, compaction, providers, mow,
                PaimonCompactionAuthority.DynamicHashQualification.NONE, externalRegistration);
    }

    PaimonServingConnector(String name, Map<String, String> config, Optional<PaimonServingCatalog> authority,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers,
            PaimonCompactionAuthority.MowQualification mow,
            PaimonCompactionAuthority.DynamicHashQualification dynamicHash,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        this(name, config, authority, compaction, providers, mow, dynamicHash,
                PaimonCompactionAuthority.LookupMorQualification.NONE, externalRegistration);
    }

    PaimonServingConnector(String name, Map<String, String> config, Optional<PaimonServingCatalog> authority,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers,
            PaimonCompactionAuthority.MowQualification mow,
            PaimonCompactionAuthority.DynamicHashQualification dynamicHash,
            PaimonCompactionAuthority.LookupMorQualification lookupMor,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        outputCodec = PaimonOutputHandleCodec.forServingCatalog(name);
        reads = authority.map(host -> new PaimonServingReads(
                name, config, host, compaction, providers, mow, dynamicHash, lookupMor, externalRegistration));
    }

    @Override public ConnectorMetadata getMetadata(ConnectorSession session) { return coordinator(); }
    @Override public ConnectorOutputHandleCodec getOutputHandleCodec() { return outputCodec; }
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
