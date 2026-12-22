package org.pangrova.connector.paimon;

import java.util.Optional;
import java.util.OptionalLong;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

/** Existing exact serving source retention owned by a committed materialization generation, not the live head. */
final class PaimonGenerationOutputRetention implements RetainedGenerationOutput {
    private final PaimonServingCatalog host;
    private final String tenant;

    PaimonGenerationOutputRetention(PaimonServingCatalog host, String tenant) {
        this.host = java.util.Objects.requireNonNull(host);
        this.tenant = java.util.Objects.requireNonNull(tenant);
    }

    @Override public void acquire(Receipt receipt) {
        var key = key(receipt);
        var selected = host.select(key, OptionalLong.of(receipt.version())).orElseThrow(
                () -> new IllegalStateException("Original Paimon generation publication is not present"));
        var publication = PaimonServingCatalog.requireGenerationReceipt(key, receipt, selected.publication());
        host.pin(publication, receipt.owner());
        host.validate(publication, receipt.owner());
    }

    @Override public Optional<Selection> restore(Receipt receipt) {
        return held(receipt).map(publication -> new Selection(publication.snapshot(),
                publication.reference().readIdentity()));
    }

    @Override public void requireSelection(Receipt receipt, ConnectorReadSelection selected) {
        var publication = held(receipt).orElseThrow(
                () -> new IllegalStateException("Original Paimon generation owner is not held"));
        new PaimonRetainedPublication.ObservedMetadata(publication, selected);
    }

    @Override public void release(Receipt receipt) {
        // The coordinator already proved retirement and no readers. Only the existing original owner is revoked.
        host.retainedGenerationOutput(key(receipt), receipt).ifPresent(publication -> {
            PaimonServingCatalog.requireGenerationReceipt(key(receipt), receipt, publication);
            host.revoke(publication, receipt.owner());
        });
    }

    private Optional<PaimonRetainedPublication> held(Receipt receipt) {
        var key = key(receipt);
        return host.retainedGenerationOutput(key, receipt).map(publication -> {
            PaimonServingCatalog.requireGenerationReceipt(key, receipt, publication);
            host.validate(publication, receipt.owner());
            return publication;
        });
    }

    private SourceTableKey key(Receipt receipt) {
        return new SourceTableKey(tenant, receipt.table());
    }
}
