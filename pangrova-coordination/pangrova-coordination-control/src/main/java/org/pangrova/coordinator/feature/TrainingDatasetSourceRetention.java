package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadStrategy;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import java.util.Objects;
import java.util.Map;
import java.util.Optional;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;

/** Exact connector-level holds; the caller persists the independent dataset intent before pinning. */
final class TrainingDatasetSourceRetention {
    private final CatalogRegistry catalogs;

    TrainingDatasetSourceRetention(CatalogRegistry catalogs) {
        this.catalogs = Objects.requireNonNull(catalogs);
    }

    Source observe(QualifiedTableName name, String snapshot, ConnectorSession session,
            ReadStrategy strategy, ConnectorReadSelection selected, String catalogSha256) {
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        if (!selected.declaration().metadata().table().equals(new SchemaTableName(name.schema(), name.table()))
                || selected.snapshotId().isEmpty()
                || !Long.toString(selected.snapshotId().getAsLong()).equals(snapshot)) {
            throw new IllegalStateException("Dataset read selection does not match its declared source version");
        }
        metadata.validateReadBinding(session, selected);
        var identity = selected.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                .or(() -> selected.handle().tableIdentity()).orElseThrow(
                        () -> new IllegalStateException("Dataset selection lacks exact physical table identity"));
        requireSupported(strategy, identity.format());
        if (!identity.hasFormatUuid() || ("LANCE".equals(identity.format())
                && !selected.sourceIdentity().matches("lance-v1:[0-9a-f]{64}:[0-9a-f]{64}"))) {
            throw new IllegalStateException("Dataset source lacks accepted incarnation or manifest evidence");
        }
        provider(metadata, session);
        deployment.verifyCurrent();
        return new Source(name.toString(), snapshot, identity.format(), identity.formatTableUuid(),
                identity.location(), identity.schemaFingerprint());
    }

    static void requireSupported(ReadStrategy strategy, String format) {
        if (!"ICEBERG".equals(format) && !(strategy == ReadStrategy.SNAPSHOT && "LANCE".equals(format))) {
            throw new IllegalStateException("Dataset retained read strategy is not qualified for this source format");
        }
    }

    void pin(Source source, String ownerId, ConnectorSession session, String catalogSha256) {
        QualifiedTableName name = name(source);
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        requireIncarnation(source, identity(metadata, name, session));
        SnapshotPinProvider provider = provider(metadata, session);
        SnapshotPinOwner owner = SnapshotPinOwner.fromId(ownerId);
        provider.pinRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), owner, expected(source));
        provider.validateRetainedSnapshot(name.catalog(), name.schema(), name.table(), source.snapshot(), owner,
                expected(source));
        requireIncarnation(source, identity(metadata, name, session));
        deployment.verifyCurrent();
    }

    void validate(Source source, String ownerId, ConnectorSession session, String catalogSha256) {
        QualifiedTableName name = name(source);
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        requireIncarnation(source, identity(metadata, name, session));
        provider(metadata, session).validateRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), SnapshotPinOwner.fromId(ownerId), expected(source));
        requireIncarnation(source, identity(metadata, name, session));
        deployment.verifyCurrent();
    }

    void unpin(Source source, String ownerId, ConnectorSession session, String catalogSha256) {
        QualifiedTableName name = name(source);
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        // The provider owns the exact physical guard; a same-name replacement is not the owner of this hold.
        provider(metadata, session).unpinRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), SnapshotPinOwner.fromId(ownerId), expected(source));
        deployment.verifyCurrent();
    }

    boolean revokeUnconfirmed(Version version) {
        return revokeUnconfirmed(version.definition().source(), version.definition().pinOwner(),
                retainedSession(version), version.definition().sourceCatalogSha256());
    }

    boolean revokeUnconfirmed(Source source, String owner, ConnectorSession session, String catalogSha256) {
        var name = name(source);
        var deployment = deployment(name, session, catalogSha256);
        var metadata = deployment.serving().getMetadata(session);
        boolean revoked = provider(metadata, session).revokeUnconfirmedRetainedSnapshot(
                name.catalog(), name.schema(), name.table(), source.snapshot(),
                SnapshotPinOwner.fromId(owner), expected(source));
        deployment.verifyCurrent();
        return revoked;
    }

    private static TableIdentity expected(Source source) {
        return new TableIdentity(source.format(), source.uuid(), source.location(), source.schemaFingerprint());
    }

    RetainedCatalogDeployment deployment(QualifiedTableName name, ConnectorSession session, String expected) {
        if (!name.catalog().equals(session.getCatalog().orElse(null))
                || !name.schema().equals(session.getSchema().orElse(null))) {
            throw new IllegalStateException("Training Dataset connector scope differs from its source");
        }
        return requireDeployment(name, session.getProperties().get("tenant_id"), expected);
    }

    RetainedCatalogDeployment requireDeployment(QualifiedTableName name, String tenant, String expected) {
        return RetainedCatalogDeployment.open(catalogs, name.catalog(), tenant).requireExpected(expected);
    }

    private static SnapshotPinProvider provider(ConnectorMetadata metadata, ConnectorSession session) {
        return metadata.getRetainedSnapshotPinProvider(session)
                .orElseThrow(() -> new IllegalStateException("Connector does not provide durable snapshot holds"));
    }

    private static TableIdentity identity(ConnectorMetadata metadata, QualifiedTableName name,
            ConnectorSession session) {
        var handle = metadata.getTableHandle(session, new SchemaTableName(name.schema(), name.table()));
        if (handle == null) {
            throw new IllegalStateException("Training Dataset source table disappeared");
        }
        return metadata.getTableIdentity(session, handle).orElseThrow(
                () -> new IllegalStateException("Training Dataset source does not prove physical table identity"));
    }

    private static void requireIncarnation(Source expected, TableIdentity actual) {
        if (!expected.format().equals(actual.format()) || !expected.uuid().equals(actual.formatTableUuid())
                || !expected.location().equals(actual.location())) {
            throw new IllegalStateException("Training Dataset source table incarnation changed");
        }
    }

    /** Only the persisted exact version supplies the connector scope for maintenance. */
    static ConnectorSession retainedSession(Version version) {
        return retainedSession(version, version.definition().source());
    }

    static ConnectorSession retainedSession(Version version, Source source) {
        var name = name(source);
        String tenant = version.definition().key().id().tenantId();
        String principal = version.intent().orElseThrow().principal();
        return new RetainedSession(principal, tenant, name.catalog(), name.schema());
    }

    private record RetainedSession(String principal, String tenant, String catalog, String schema)
            implements ConnectorSession {
        @Override public String getUser() { return principal; }
        @Override public Optional<String> getCatalog() { return Optional.of(catalog); }
        @Override public Optional<String> getSchema() { return Optional.of(schema); }
        @Override public Map<String, String> getProperties() {
            return Map.of("tenant_id", tenant, "catalog", catalog, "schema", schema);
        }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    }

    static QualifiedTableName name(Source source) {
        String[] parts = source.id().split("\\.", -1);
        if (parts.length != 3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank)) {
            throw new IllegalStateException("Training Dataset stored source identity is invalid");
        }
        return new QualifiedTableName(parts[0], parts[1], parts[2]);
    }
}
