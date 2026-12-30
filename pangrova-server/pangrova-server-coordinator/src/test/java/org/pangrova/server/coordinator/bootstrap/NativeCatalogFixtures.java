package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.QueryJournalWrite;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

/** Observes the actual Meta-backed coordinator, enrolled Native peers and durable SQL write receipts. */
final class NativeCatalogFixtures implements AutoCloseable {
    private final QueryBootstrapMetadataFixture metadata;
    private final Supplier<NativeDatasetControlClient> controls;

    private NativeCatalogFixtures(QueryBootstrapMetadataFixture metadata,
            Supplier<NativeDatasetControlClient> controls) {
        this.metadata = metadata;
        this.controls = controls;
    }

    static NativeCatalogFixtures open(Path directory, MetaOrdinaryFixture live,
            OrdinaryFileDeployment.Roster roster, Supplier<NativeDatasetControlClient> controls) throws Exception {
        Objects.requireNonNull(controls, "actual Native control client supplier");
        Objects.requireNonNull(roster, "original worker roster");
        Files.createDirectories(directory);
        var metadata = new QueryBootstrapMetadataFixture(live);
        try {
            if (roster.version() != 1 || roster.peers().isEmpty()) {
                throw new IllegalArgumentException("Expected a nonempty original Native roster");
            }
            for (var peer : roster.peers().values()) {
                if (!live.registry().getWorker(peer.workerId()).orElseThrow().registrationIdentity().equals(peer)) {
                    throw new SecurityException("Native worker differs from its original Meta registration");
                }
            }
            if (!live.configuredRoster().filter(roster::equals).isPresent()
                    || !live.runtime().lancePublication().matchesRoster(roster)) {
                throw new SecurityException("Original custody listener/roster was not installed at Coordinator startup");
            }
            return new NativeCatalogFixtures(metadata, controls);
        } catch (Exception | Error failure) {
            try { metadata.close(); } catch (Exception close) { failure.addSuppressed(close); }
            throw failure;
        }
    }

    CoordinatorBootstrap host() { return metadata.live().host(); }
    CoordinatorMetaRuntime runtime() { return metadata.live().runtime(); }
    MetadataBootstrap metadata() { return metadata.bootstrap(); }
    MetaLancePublication publication() { return runtime().lancePublication(); }
    NativeDatasetControlClient client() {
        host().runningQuery();
        return Objects.requireNonNull(controls.get(), "actual Native control client");
    }

    CatalogDescriptor requireCurrent(CatalogDescriptor descriptor) {
        metadata.live().requireCurrent(descriptor);
        return descriptor;
    }

    record Original(UUID tableId, long headRevision, String manifestSha256,
            QueryJournalWrite.Originals journal) {}

    Original readOriginal(String queryId, String fingerprint) {
        var original = host().runningQuery().originalPublisher()
                .historicalWriteOriginals(queryId, "alice", "tenant", fingerprint).orElseThrow();
        var receipt = original.receipt();
        var head = receipt.committedSourceHead();
        if (head.sourceKind() != SourceIntentKind.SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT
                && head.sourceKind() != SourceIntentKind.SOURCE_INTENT_KIND_ACCEPT) {
            throw new SecurityException("Original committed write is not a Lance publication");
        }
        return new Original(head.table(), head.committedRevision(), receipt.committedPublicationSha256(), original);
    }

    @Override public void close() throws Exception { metadata.close(); }
}
