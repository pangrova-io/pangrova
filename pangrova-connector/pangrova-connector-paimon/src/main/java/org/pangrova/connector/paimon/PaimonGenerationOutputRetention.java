package org.pangrova.connector.paimon;

import java.util.Optional;
import java.util.OptionalLong;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

/** Existing exact serving source retention owned by a committed materialization generation, not the live head. */
final class PaimonGenerationOutputRetention implements RetainedGenerationOutput {
    private final ConnectorSession session;
    private final PaimonServingCatalog host;
    private final String tenant;

    PaimonGenerationOutputRetention(ConnectorSession session, PaimonServingCatalog host, String tenant) {
        this.session = java.util.Objects.requireNonNull(session);
        this.host = java.util.Objects.requireNonNull(host);
        this.tenant = java.util.Objects.requireNonNull(tenant);
    }

    @Override public void acquire(Receipt receipt) {
        var key = key(receipt);
        var selected = host.select(session, key, OptionalLong.of(receipt.version())).orElseThrow(
                () -> new IllegalStateException("Original Paimon generation publication is not present"));
        var publication = PaimonServingCatalog.requireGenerationReceipt(key, receipt, selected.publication());
        host.pin(session, publication, receipt.owner());
        host.validate(session, publication, receipt.owner());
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
        host.retainedGenerationOutput(session, key(receipt), receipt).ifPresent(publication -> {
            PaimonServingCatalog.requireGenerationReceipt(key(receipt), receipt, publication);
            host.revoke(session, publication, receipt.owner());
        });
    }

    private Optional<PaimonRetainedPublication> held(Receipt receipt) {
        var key = key(receipt);
        return host.retainedGenerationOutput(session, key, receipt).map(publication -> {
            PaimonServingCatalog.requireGenerationReceipt(key, receipt, publication);
            host.validate(session, publication, receipt.owner());
            return publication;
        });
    }

    private SourceTableKey key(Receipt receipt) {
        return new SourceTableKey(tenant, receipt.table());
    }
}
