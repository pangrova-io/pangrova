package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

/** Verifies the original metadata receipt in the publication's declared storage namespace. */
final class PaimonSchemaReceipt {
    private PaimonSchemaReceipt() {}

    static MetadataReceipt original(CatalogObjectMembership.Scope scope, CatalogObjectMembership.Receipt member,
            String originalSchemaSha256) {
        if (!originalSchemaSha256.equals(member.sha256())) throw new IllegalArgumentException("Paimon schema differs from its original publication");
        var provider = StorageObjectScope.requireRemoteProvider(scope.tableRoot());
        var scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        // A member may never change provider, bucket, table directory or object namespace.
        StorageObjectScope.object(scheme, scope.tableRoot(), member.uri());
        var uri = StorageObjectScope.canonical(scheme, member.uri());
        var exact = new ExactObjectRevision(provider, member.namespaceId(), uri.getRawPath().substring(1),
                member.version(), member.bytes());
        if (!member.equals(new CatalogObjectMembership.ExactReceipt(member.uri(), exact, member.sha256())
                .toMembershipReceipt(scope))) throw new IllegalArgumentException("Paimon schema differs from its original publication");
        return new MetadataReceipt(member.uri(), exact, member.sha256());
    }
}
