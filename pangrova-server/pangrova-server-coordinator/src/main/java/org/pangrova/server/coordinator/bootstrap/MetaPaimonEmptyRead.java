package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.EmptyPaimonReadProof;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.metastore.client.PaimonCatalogClient.Foreground;
import org.pangrova.metastore.client.PaimonCatalogClient.ReadPolicy;

import java.util.Objects;
import java.util.Optional;

/** Process-local original read. Reconstructing its public declaration never reconstructs the owner's permit. */
final class MetaPaimonEmptyRead implements EmptyPaimonReadProof {
    private final ConnectorQueryAuthority owner;
    private final Declaration declaration;
    private final ConnectorReadSelection binding;
    private final Optional<ReadPolicy> policy;

    private MetaPaimonEmptyRead(ConnectorQueryAuthority owner, Declaration declaration, ConnectorReadSelection binding,
            Optional<ReadPolicy> policy) {
        this.owner = Objects.requireNonNull(owner);
        this.declaration = declaration;
        this.binding = binding;
        this.policy = policy;
        requireBinding(binding);
    }

    static MetaPaimonEmptyRead capture(ConnectorQueryAuthority owner, Foreground cut,
            MetaPaimonTables.Selection target, PaimonSchema schema, ConnectorReadSelection binding) {
        var row = cut.schema();
        var root = schema.root();
        if (owner.isClosed() || row.published().isPresent() || !root.tableUuid().equals(row.uuid())
                || !root.scope().tableRoot().equals(row.root()) || !schema.seed().sha256().equals(row.schemaSha256())) {
            throw denied();
        }
        // Never allow a self-consistent but unrelated SDK binding to supply the identity of the Meta cut.
        var identity = new TableIdentity(ConnectorFormat.PAIMON.formatName(), row.uuid().toString(),
                row.root(), row.fingerprint());
        var declaration = new Declaration(row.tenant(), row.actor(), row.authorizationRevision(), root.deployment(),
                target.target(), identity, row.reference(), row.schemaRevision(), row.schemaSha256(),
                row.declarationSha256(), cut.observedAt());
        return new MetaPaimonEmptyRead(owner, declaration, binding, row.readPolicy());
    }

    @Override public Declaration declaration() { return declaration; }

    Optional<ReadPolicy> policy() { return policy; }

    static MetaPaimonEmptyRead original(EmptyPaimonReadProof proof, ConnectorQueryAuthority owner) {
        if (!(proof instanceof MetaPaimonEmptyRead issued) || issued.owner != owner || owner.isClosed()) throw denied();
        return issued;
    }

    ConnectorReadSelection recheck(Foreground current) {
        var row = current.schema();
        var expected = declaration;
        if (owner.isClosed() || current.observedAt() < expected.observedAt()
                || !policy.equals(row.readPolicy())
                || row.authorizationRevision() != expected.authorizationRevision() || !row.actor().equals(expected.principal())
                || !row.tenant().equals(expected.tenant()) || !row.catalog().equals(expected.deployment().catalog())
                || !row.incarnation().equals(expected.deployment().incarnation())
                || row.catalogRevision() != expected.deployment().revision()
                || !row.schema().equals(expected.name().schema()) || !row.table().equals(expected.name().table())
                || !row.uuid().toString().equals(expected.identity().formatTableUuid())
                || !row.root().equals(expected.identity().location())
                || !row.fingerprint().equals(expected.identity().schemaFingerprint())
                || !row.reference().equals(expected.emptyReference()) || row.schemaRevision() != expected.schemaRevision()
                || !row.schemaSha256().equals(expected.schemaSha256())
                || !row.declarationSha256().equals(expected.declarationSha256())) throw denied();
        // The current view may now contain native files. The original owner's binding never gains one.
        return binding;
    }

    private static SecurityException denied() {
        return new SecurityException("Empty Paimon read differs from its original admitted query or declaration");
    }
}
