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

    Source observe(QualifiedTableName name, String snapshot, ConnectorSession session) {
        ConnectorMetadata metadata = metadata(name, session);
        TableIdentity identity = identity(metadata, name, session);
        // The first supported cohort uses Iceberg's durable format UUID and physical tags.
        // Do not advertise a connector based only on a name-derived or unqualified token.
        if (!identity.format().equals("ICEBERG") || !identity.hasFormatUuid()) {
            throw new IllegalStateException("Training Dataset retained-source cohort requires an Iceberg UUID");
        }
        provider(metadata);
        return new Source(name.toString(), snapshot, identity.format(), identity.formatTableUuid(),
                identity.location(), identity.schemaFingerprint());
    }

    void pin(Source source, String ownerId, ConnectorSession session) {
        QualifiedTableName name = name(source);
        ConnectorMetadata metadata = metadata(name, session);
        requireIncarnation(source, identity(metadata, name, session));
        SnapshotPinProvider provider = provider(metadata);
        SnapshotPinOwner owner = SnapshotPinOwner.fromId(ownerId);
        provider.pinRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), owner, expected(source));
        provider.validateRetainedSnapshot(name.catalog(), name.schema(), name.table(), source.snapshot(), owner,
                expected(source));
        requireIncarnation(source, identity(metadata, name, session));
    }

    void validate(Source source, String ownerId, ConnectorSession session) {
        QualifiedTableName name = name(source);
        ConnectorMetadata metadata = metadata(name, session);
        requireIncarnation(source, identity(metadata, name, session));
        provider(metadata).validateRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), SnapshotPinOwner.fromId(ownerId), expected(source));
        requireIncarnation(source, identity(metadata, name, session));
    }

    void unpin(Source source, String ownerId, ConnectorSession session) {
        QualifiedTableName name = name(source);
        ConnectorMetadata metadata = metadata(name, session);
        requireIncarnation(source, identity(metadata, name, session));
        provider(metadata).unpinRetainedSnapshot(name.catalog(), name.schema(), name.table(),
                source.snapshot(), SnapshotPinOwner.fromId(ownerId), expected(source));
    }

    private static TableIdentity expected(Source source) {
        return new TableIdentity(source.format(), source.uuid(), source.location(), source.schemaFingerprint());
    }

    private ConnectorMetadata metadata(QualifiedTableName name, ConnectorSession session) {
        if (!name.catalog().equals(session.getCatalog().orElse(null))
                || !name.schema().equals(session.getSchema().orElse(null))) {
            throw new IllegalStateException("Training Dataset connector scope differs from its source");
        }
        return catalogs.getCatalog(name.catalog()).getMetadata(session);
    }

    private static SnapshotPinProvider provider(ConnectorMetadata metadata) {
        return metadata.getIndexSupport().flatMap(support -> support.getSnapshotPinProvider())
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
        Source source = version.definition().source();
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
