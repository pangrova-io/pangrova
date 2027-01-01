package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metastore.client.IcebergInputReader.Target;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.LoadTable;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Observation;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ReadResult;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ReadUnavailable;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Table;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Refresh;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.security.api.secret.SecretResolver;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** A private CREATE head and the single exact metadata object authenticated by the foreground refresh. */
record MetaRefreshSeed(Intent intent, Target target, QualifiedTableName source, Table head, MetadataReceipt metadata) {
    static MetaRefreshSeed select(Intent intent, Target target) {
        var scope = intent.scope();
        if (!(intent.operation() instanceof Refresh refresh) || intent.sources().size() != 1
                || !target.tenant().equals(scope.tenant()) || !target.principal().equals(scope.principal())
                || target.authorizationRevision() != scope.authorizationRevision()
                || !target.catalog().equals(intent.name().catalog())
                || !target.incarnation().equals(intent.catalogIncarnation())
                || target.catalogRevision() != intent.catalogRevision()
                || !target.schema().equals(refresh.prepared().namespace())
                || !target.table().equals(refresh.prepared().table())) {
            throw new SecurityException("Changed private refresh admission or deployment");
        }
        var input = intent.sources().get(0);
        if (!input.catalogIncarnation().equals(target.incarnation()) || !input.name().catalog().equals(target.catalog())
                || input.tableUuid().equals(refresh.prepared().tableUuid())) {
            throw new SecurityException("Changed refresh source");
        }
        var source = new QualifiedTableName(target.catalog(), input.name().schema(), input.name().table());
        var physical = refresh.prepared();
        var head = new Table(target.schema(), target.table(), physical.tableUuid().toString(),
                physical.location(), physical.metadataLocation(), null, physical.formatVersion(), 1);
        var receipt = new MetadataReceipt(head.metadataLocation(), refresh.metadata().revision(),
                refresh.metadata().contentSha256());
        return new MetaRefreshSeed(intent, target, source, head, receipt);
    }

    void requireCurrent(CoordinatorMetaCatalogAuthority.Access access) {
        var found = access.runtime().managedIcebergCatalogAuthority().read(target.tenant(), target.principal(),
                target.catalog(), target.incarnation(), target.catalogRevision(),
                new LoadTable(target.schema(), target.table()), access.deadline(), access.workflow());
        var observation = observation(found);
        access.workflow().limit(observation.expiresAt());
        requireHead(observation);
        access.requireLive();
    }

    static Observation observation(ReadResult result) {
        if (result instanceof ReadUnavailable rejection) throw MetaMaterializationRejection.classify(rejection.reason());
        return (Observation) result;
    }

    void requireHead(Observation observation) {
        if (!observation.value().present() || !observation.value().tables().equals(List.of(head))) {
            throw new SecurityException("Refresh candidate no longer has its initial CREATE head");
        }
    }

    MetaIcebergOriginals originals(Map<String, String> properties, SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access) {
        return MetaIcebergOriginals.open(properties, secrets, access, head.location(), metadata);
    }

    Map<Integer, String> fields(Map<String, String> properties, SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access) {
        requireCurrent(access);
        var object = originals(properties, secrets, access).primary();
        var publication = MetaIcebergOriginals.decoder().publication(java.util.UUID.fromString(head.tableUuid()),
                head.location(), object, Optional.empty());
        var columns = Set.copyOf(publication.fields().values());
        if (publication.snapshot().isPresent() || columns.size() != publication.fields().size()) {
            throw new SecurityException("Invalid refresh CREATE fields");
        }
        return publication.fields();
    }

    void requireDeclaration(ConnectorTableMetadata declaration, Map<Integer, String> fields) {
        var identity = declaration.identity().orElseThrow(() -> new SecurityException("Missing refresh identity"));
        if (!"ICEBERG".equals(identity.format()) || !head.tableUuid().equals(identity.formatTableUuid())
                || !head.location().equals(identity.location())
                || !new SchemaTableName(head.namespace(), head.table()).equals(declaration.table())
                || fields.size() != declaration.columns().size()
                || Set.copyOf(declaration.columns()).size() != fields.size()
                || declaration.typedColumns().stream().anyMatch(column -> column.fieldId().isEmpty()
                        || !column.name().equals(fields.get(column.fieldId().getAsInt())))
                || !declaration.columns().equals(declaration.typedColumns().stream()
                        .map(ConnectorTableMetadata.Column::name).toList())) {
            throw new SecurityException("Changed private refresh declaration");
        }
    }

    IcebergOriginalWriteParent parent() {
        var scope = new CatalogObjectMembership.Scope(metadata.revision().scopeSha256(), head.location());
        var exact = new CatalogObjectMembership.ExactReceipt(metadata.uri(), metadata.revision(), metadata.sha256());
        var roster = CatalogObjectMembership.retained(scope, List.of(exact.toMembershipReceipt(scope)).iterator());
        var identity = new IcebergOriginalWriteParent.Identity(java.util.UUID.fromString(head.tableUuid()),
                head.location(), metadata.uri(), -1, 0, roster.digest(scope));
        return new IcebergOriginalWriteParent(identity, exact);
    }
}
