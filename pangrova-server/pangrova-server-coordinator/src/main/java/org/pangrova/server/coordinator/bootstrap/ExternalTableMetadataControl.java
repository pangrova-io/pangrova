package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcExternalTableMetadata;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

/** Host-owned fixed-format external metadata registration; separate from the Native data-plane role. */
final class ExternalTableMetadataControl {
    record Cohort(String provider, StorageType storage) {
        Cohort {
            if (provider == null || provider.isBlank() || (storage != StorageType.S3 && storage != StorageType.OSS)) {
                throw new IllegalArgumentException("External metadata requires its exact remote format cohort");
            }
        }
    }

    record Qualification(Cohort cohort, String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String serviceArtifactSha256, String loaderClosureSha256, long totalObservationBytes,
            Optional<ExternalIcebergInventoryFiles.Document> inventory) {
        Qualification(Cohort cohort, String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
                String serviceArtifactSha256, String loaderClosureSha256, long totalObservationBytes) {
            this(cohort, coordinatorArtifactSha256, acceptanceEvidenceSha256, serviceArtifactSha256,
                    loaderClosureSha256, totalObservationBytes, Optional.empty());
        }
        Qualification {
            Objects.requireNonNull(cohort);
            Objects.requireNonNull(inventory);
            if (!Sha256Digests.isSha256Hex(coordinatorArtifactSha256)
                    || !Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                    || !Sha256Digests.isSha256Hex(serviceArtifactSha256)
                    || !Sha256Digests.isSha256Hex(loaderClosureSha256) || totalObservationBytes < 2
                    || totalObservationBytes > 2 * ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
                throw new IllegalArgumentException(
                        "External metadata registration requires independent exact evidence");
            }
        }

        void requireArtifact(ConnectorServiceLease.ArtifactIdentity actual) {
            if (!Sha256Digests.equalSha256(serviceArtifactSha256, actual.serviceArtifactSha256())
                    || !Sha256Digests.equalSha256(loaderClosureSha256, actual.loaderClosureSha256())) {
                throw new IllegalStateException("External metadata format differs from its accepted isolated artifact");
            }
        }
    }

    record Dependencies(Supplier<ConnectorServiceAccess> formats,
            Function<SourceCatalogDeployment, JdbcManagedSourceCatalog> catalogs,
            SecretResolver secrets, ExternalRegistrationQuery queries) {
        Dependencies {
            Objects.requireNonNull(formats);
            Objects.requireNonNull(catalogs);
            Objects.requireNonNull(secrets);
            Objects.requireNonNull(queries);
        }
    }

    private final Map<Cohort, Qualification> qualifications;
    private final Dependencies dependencies;
    private final Optional<TrustedExternalIcebergReadPlanning> readPlanning;

    ExternalTableMetadataControl(String coordinatorArtifact, Map<Cohort, Qualification> qualifications,
            Dependencies dependencies) {
        this(coordinatorArtifact, qualifications, dependencies, Optional.empty());
    }

    ExternalTableMetadataControl(String coordinatorArtifact, Map<Cohort, Qualification> qualifications,
            Dependencies dependencies, Optional<TrustedExternalIcebergReadPlanning> readPlanning) {
        this.readPlanning = Objects.requireNonNull(readPlanning);
        this.qualifications = Map.copyOf(qualifications);
        this.dependencies = Objects.requireNonNull(dependencies);
        this.qualifications.forEach((cohort, role) -> {
            if (!cohort.equals(role.cohort())
                    || !Sha256Digests.equalSha256(coordinatorArtifact, role.coordinatorArtifactSha256())) {
                throw new IllegalArgumentException("External metadata role belongs to another installed release");
            }
        });
    }

    void requireReadPlanning(org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot selected, long budget) {
        var planning = readPlanning.orElseThrow(() ->
                new IllegalStateException("No independent external Iceberg planning release"));
        var registered = qualifications.get(new Cohort("iceberg", StorageType.OSS));
        if (registered == null || registered.inventory().isEmpty()) {
            throw new IllegalStateException("External Iceberg planning needs its original signed inventory");
        }
        try (var lease = acquireFormat(registered.cohort().provider())) {
            var actual = lease.requireIsolatedArtifactIdentity();
            registered.requireArtifact(actual);
            var fingerprint = Sha256Digests.sha256Hex((actual.serviceArtifactSha256()
                    + ":" + actual.loaderClosureSha256()).getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            planning.require(selected, fingerprint, budget);
        }
    }

    /** Check all explicitly selected installed artifacts before opening any serving catalog handles. */
    void requireInstalledArtifacts() {
        qualifications.forEach((cohort, role) -> {
            try (var lease = acquireFormat(cohort.provider())) {
                role.requireArtifact(lease.requireIsolatedArtifactIdentity());
            }
        });
    }

    private ConnectorServiceLease<ExternalTableMetadataFormat> acquireFormat(String provider) {
        return dependencies.formats().get().acquireService(provider, ExternalTableMetadataFormat.class).orElseThrow(
                () -> new IllegalStateException("The selected external metadata role has no installed format service"));
    }

    Optional<org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery> forReadDiscovery(
            CatalogDescriptor catalog) {
        if (!"iceberg".equals(catalog.provider())
                || !catalog.properties().containsKey("external_read_root")) return Optional.empty();
        return Optional.of((session, table, check) -> {
            try {
                return readIcebergHint(catalog, session, table, check);
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot reselect the original external Iceberg registry", failure);
            }
        });
    }

    Optional<ExternalSourceRegistrationService> forCatalog(CatalogDescriptor catalog) {
        if (qualifications.keySet().stream().noneMatch(cohort -> cohort.provider().equals(catalog.provider()))) {
            return Optional.empty();
        }
        var storage = StorageObjectScope.remoteProvider(catalog.properties().get("external_read_root"));
        var role = storage.map(type -> qualifications.get(new Cohort(catalog.provider(), type)));
        return role.map(qualified -> new Registry(catalog, qualified, catalog(catalog)));
    }

    private JdbcManagedSourceCatalog catalog(CatalogDescriptor catalog) {
        return dependencies.catalogs().apply(new SourceCatalogDeployment(
                catalog.name(), catalog.incarnationId(), catalog.revision()));
    }

    private final class Registry implements ExternalSourceRegistrationService {
        private final CatalogDescriptor catalog;
        private final Qualification role;
        private final JdbcManagedSourceCatalog source;

        private Registry(CatalogDescriptor catalog, Qualification role, JdbcManagedSourceCatalog source) {
            this.catalog = catalog;
            this.role = role;
            this.source = source;
        }

        @Override public void register(ConnectorSession session, SchemaTableName table, String location, long version) {
            var key = ExternalRegistrationQuery.sessionKey(catalog, session, table);
            var original = dependencies.queries().open(catalog, session, key);
            original.requireRegister(location, version);
            original.requireCurrent().run();
            var existing = source.loadExternal(key);
            String externalRoot = catalog.properties().get("external_read_root");
            var route = role.cohort().storage() == StorageType.S3 ? s3Route(catalog, key, externalRoot, location)
                    : ossRoute(catalog, key, externalRoot, location);
            var owner = new JdbcExternalTableMetadata.Owner(original.anchor(),
                    original.requireCurrent(), original.requireLocal());
            var registry = source.externalTableMetadata();
            try {
                var inventory = role.inventory();
                var signedId = inventory.isPresent() ? registry.readClosureRegistrationId(key, location, version,
                        inventory.orElseThrow().bytes(), inventory.orElseThrow().sha256()) : Optional.<String>empty();
                String registrationId = signedId.orElseGet(() -> existing.map(value -> value.registrationId())
                        .orElseGet(() -> UUID.randomUUID().toString()));
                var intent = new JdbcExternalTableMetadata.Intent(key, registrationId, catalog.provider(), externalRoot,
                        location, version, route, role.totalObservationBytes(), original.deadline());
                try (var lease = acquireFormat(catalog.provider())) {
                    role.requireArtifact(lease.requireIsolatedArtifactIdentity());
                    var format = observer(lease, role);
                    var registered = signedId.isPresent()
                            ? registry.observeAndRegisterReadClosure(intent, format, owner,
                                    inventory.orElseThrow().bytes(), inventory.orElseThrow().sha256())
                            : registry.observeAndRegister(intent, format, owner);
                    if (!key.equals(registered.key()) || !registrationId.equals(registered.registrationId())
                            || registered.version() != version || registered.originRevision() != catalog.revision()) {
                        throw new IllegalStateException("External metadata returned a different original registration");
                    }
                }
                original.requireCurrent().run();
            } catch (IOException failed) {
                throw new UncheckedIOException("Cannot observe the original external table metadata", failed);
            }
        }

        @Override public void unregister(ConnectorSession session, SchemaTableName table) {
            var key = ExternalRegistrationQuery.sessionKey(catalog, session, table);
            var original = dependencies.queries().open(catalog, session, key);
            original.requireUnregister();
            original.requireCurrent().run();
            var registration = source.loadExternal(key).orElseThrow(
                    () -> new IllegalStateException("External table is not registered"));
            try {
                source.externalTableMetadata().requireRetirement(registration, catalog.provider());
            } catch (IOException failed) {
                throw new UncheckedIOException("Cannot decode the original external table registration", failed);
            }
            source.unregisterExternal(registration, original.anchor(), original.requireLocal());
        }
    }

    private static ExternalTableMetadataFormat observer(ConnectorServiceLease<ExternalTableMetadataFormat> lease,
            Qualification role) {
        return new LeasedObservationFormat(lease, role, ConnectorServiceLease.captureHostContext());
    }

    private record LeasedObservationFormat(ConnectorServiceLease<ExternalTableMetadataFormat> lease,
            Qualification role, ConnectorServiceLease.HostContext host) implements ExternalTableMetadataFormat {
        @Override
        public Observation observe(Selection selection, MetadataReader reader) throws IOException {
            try {
                var result = lease.call(format -> {
                    try {
                        return format.observe(selection, boundedHost(reader));
                    } catch (IOException failed) {
                        throw new UncheckedIOException(failed);
                    }
                });
                role.requireArtifact(lease.requireIsolatedArtifactIdentity());
                return result;
            } catch (UncheckedIOException failed) {
                throw failed.getCause();
            }
        }

        @Override
        public void verifyReadClosure(Selection selection, Observation metadata, long sequence,
                Map<String, MetadataReceipt> roster, MetadataReader reader) throws IOException {
            if (role.inventory().isEmpty()) throw new IOException("No signed external Iceberg read inventory");
            try {
                lease.call(format -> {
                    try {
                        format.verifyReadClosure(selection, metadata, sequence, roster, boundedHost(reader));
                        return null;
                    } catch (IOException failed) {
                        throw new UncheckedIOException(failed);
                    }
                });
                role.requireArtifact(lease.requireIsolatedArtifactIdentity());
            } catch (UncheckedIOException failed) {
                throw failed.getCause();
            }
        }

        private MetadataReader boundedHost(MetadataReader reader) {
            return (uri, limit) -> host.call(() -> {
                try {
                    return reader.read(uri, limit);
                } catch (IOException failed) {
                    throw new UncheckedIOException(failed);
                }
            });
        }
    }

    Optional<org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot> readIcebergHint(
            CatalogDescriptor catalog, ConnectorSession session, SchemaTableName table,
            org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck authorized) throws IOException {
        if (!"iceberg".equals(catalog.provider())) return Optional.empty();
        var key = ExternalRegistrationQuery.sessionKey(catalog, session, table);
        var resolved = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                catalog.name(), table.schema(), table.table());
        Objects.requireNonNull(authorized).require(session, resolved);
        var original = dependencies.queries().requireReadOwner(catalog, session, key);
        var selected = catalog(catalog).externalTableMetadata().selectReadClosure(key);
        original.run();
        return selected;
    }

    ExternalIcebergPlanningLease openReadPlanning(CatalogDescriptor catalog, SourceTableKey key,
            org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot selected, long budget,
            Runnable requireOriginalRead) throws IOException {
        Objects.requireNonNull(requireOriginalRead).run();
        var deployment = new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision());
        if (!selected.key().equals(key) || !selected.deployment().equals(deployment) || budget <= 0) {
            throw new SecurityException("External Iceberg planning no longer matches its original read selection");
        }
        var registry = catalog(catalog).externalTableMetadata();
        Runnable current = () -> {
            requireOriginalRead.run();
            try {
                if (registry.selectReadClosure(key, selected.snapshot()).filter(selected::equals).isEmpty()) {
                    throw new IllegalStateException("External Iceberg read registration changed before object access");
                }
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        };
        current.run();
        requireReadPlanning(selected, budget);
        current.run();
        String root = catalog.properties().get("external_read_root");
        var location = ossRoute(catalog, key, root, selected.metadataUri());
        var owner = org.pangrova.filesystem.api.object.ObjectStoreProviders.openExplicit(location.profile());
        try {
            return new ExternalIcebergPlanningLease(selected, root, location, owner, budget, current);
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    private ObjectLocation s3Route(CatalogDescriptor catalog, SourceTableKey key, String externalRoot,
            String metadataUri) {
        var properties = catalog.properties();
        StorageObjectScope.object("s3", externalRoot, metadataUri);
        CatalogStorageRoutingContract.requireS3Routing(properties);
        String prefix = "native.storage.s3.";
        String tenant = key.tenant();
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", secret(properties.get(prefix + "access-key"), tenant));
        credentials.put("secret-access-key", secret(properties.get(prefix + "secret-key"), tenant));
        String token = properties.getOrDefault(prefix + "security-token", "");
        if (!token.isEmpty()) credentials.put("session-token", secret(token, tenant));
        return ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.S3, externalRoot,
                properties.get(prefix + "endpoint"), properties.get(prefix + "region"), credentials,
                Map.of("path-style-access", properties.get(prefix + "path-style-access")));
    }

    private ObjectLocation ossRoute(CatalogDescriptor catalog, SourceTableKey key, String externalRoot,
            String metadataUri) {
        StorageObjectScope.object("oss", externalRoot, metadataUri);
        return ExternalOssMetadataLocation.forRoot(catalog.properties(), dependencies.secrets(), key.tenant(),
                externalRoot, JdbcExternalTableMetadata.PROFILE);
    }

    private String secret(String template, String tenant) {
        String value = SecretTemplates.resolve(dependencies.secrets(), template, tenant);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("External metadata requires its original configured credentials");
        }
        return value;
    }
}
