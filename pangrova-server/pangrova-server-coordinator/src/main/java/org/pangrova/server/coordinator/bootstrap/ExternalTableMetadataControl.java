package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ConnectorCatalogProperties;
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
import java.util.regex.Pattern;

/** Host-owned fixed-format external metadata registration; separate from the Native data-plane role. */
final class ExternalTableMetadataControl {
    private static final Pattern EXTERNAL_OSS_SECRET = Pattern.compile("\\$\\{[A-Z]+:[^{}]+\\}");

    record Cohort(String provider, StorageType storage) {
        Cohort {
            if (provider == null || provider.isBlank() || (storage != StorageType.S3 && storage != StorageType.OSS)) {
                throw new IllegalArgumentException("External metadata requires its exact remote format cohort");
            }
        }
    }

    record Qualification(Cohort cohort, String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String serviceArtifactSha256, String loaderClosureSha256, long totalObservationBytes) {
        Qualification {
            Objects.requireNonNull(cohort);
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

    ExternalTableMetadataControl(String coordinatorArtifact, Map<Cohort, Qualification> qualifications,
            Dependencies dependencies) {
        this.qualifications = Map.copyOf(qualifications);
        this.dependencies = Objects.requireNonNull(dependencies);
        this.qualifications.forEach((cohort, role) -> {
            if (!cohort.equals(role.cohort())
                    || !Sha256Digests.equalSha256(coordinatorArtifact, role.coordinatorArtifactSha256())) {
                throw new IllegalArgumentException("External metadata role belongs to another installed release");
            }
        });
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
            String registrationId = existing.map(value -> value.registrationId())
                    .orElseGet(() -> UUID.randomUUID().toString());
            String externalRoot = catalog.properties().get("external_read_root");
            var route = role.cohort().storage() == StorageType.S3 ? s3Route(catalog, key, externalRoot, location)
                    : ossRoute(catalog, key, externalRoot, location);
            var intent = new JdbcExternalTableMetadata.Intent(key, registrationId, catalog.provider(), externalRoot,
                    location, version, route, role.totalObservationBytes(), original.deadline());
            var owner = new JdbcExternalTableMetadata.Owner(original.anchor(),
                    original.requireCurrent(), original.requireLocal());
            var registry = source.externalTableMetadata();
            try {
                try (var lease = acquireFormat(catalog.provider())) {
                    role.requireArtifact(lease.requireIsolatedArtifactIdentity());
                    var registered = registry.observeAndRegister(intent, observer(lease, role), owner);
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
        var host = ConnectorServiceLease.captureHostContext();
        return (selection, reader) -> {
            try {
                var result = lease.call(format -> {
                    try {
                        // SDK code stays under its artifact loader; exact provider I/O is host-owned.
                        return format.observe(selection, (uri, limit) -> host.call(() -> {
                            try {
                                return reader.read(uri, limit);
                            } catch (IOException failed) {
                                throw new UncheckedIOException(failed);
                            }
                        }));
                    } catch (IOException failed) {
                        throw new UncheckedIOException(failed);
                    }
                });
                role.requireArtifact(lease.requireIsolatedArtifactIdentity());
                return result;
            } catch (UncheckedIOException failed) {
                throw failed.getCause();
            }
        };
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
        var properties = catalog.properties();
        StorageObjectScope.object("oss", externalRoot, metadataUri);
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(properties);
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", externalOssSecret(properties.get(
                ConnectorCatalogProperties.EXTERNAL_OSS_ACCESS_KEY), key.tenant()));
        credentials.put("secret-access-key", externalOssSecret(properties.get(
                ConnectorCatalogProperties.EXTERNAL_OSS_SECRET_KEY), key.tenant()));
        String token = properties.getOrDefault(ConnectorCatalogProperties.EXTERNAL_OSS_SECURITY_TOKEN, "");
        if (!token.isEmpty()) credentials.put("session-token", externalOssSecret(token, key.tenant()));
        return ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.OSS, externalRoot,
                route.endpoint(), route.region(), credentials, route.options());
    }

    private String externalOssSecret(String template, String tenant) {
        if (template == null || !EXTERNAL_OSS_SECRET.matcher(template).matches()) {
            throw new IllegalArgumentException("External OSS metadata requires an original tenant secret reference");
        }
        return secret(template, tenant);
    }

    private String secret(String template, String tenant) {
        String value = SecretTemplates.resolve(dependencies.secrets(), template, tenant);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("External metadata requires its original configured credentials");
        }
        return value;
    }
}
