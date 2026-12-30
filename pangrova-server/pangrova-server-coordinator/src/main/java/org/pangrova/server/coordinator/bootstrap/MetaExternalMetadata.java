package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalIcebergReadClosure;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.ExternalRegistrationClient.Purpose;
import org.pangrova.metastore.client.ExternalRegistrationClient.Registration;
import org.pangrova.metastore.client.ExternalRegistrationClient.Scope;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Missing;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.ExternalSnapshot;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.io.IOException;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

/** Resolves protected observations using the statement's current catalog and ACL revision. */
final class MetaExternalMetadata {
    private MetaExternalMetadata() {}

    private record Evidence(SourceCatalogDeployment deployment, SourceTableKey key, String provider,
            String registrationId, byte[] payload) {}

    static Registration encode(CatalogDescriptor catalog, ExternalSourceRegistration row) {
        var deployment = deployment(catalog);
        try {
            String provider = catalog.provider();
            if (MetaCatalogDeploymentProjection.managedIceberg(catalog)
                    || MetaCatalogDeploymentProjection.managedPaimon(catalog)
                    || !catalog.allowedTenants().isEmpty() && !catalog.allowedTenants().contains(row.key().tenant())) {
                throw denied();
            }
            var json = JsonMapperFactory.shared();
            var body = row.payload();
            String primary;
            if (json.readTree(body).has("body")) {
                if (!"iceberg".equals(provider)) throw denied();
                primary = ExternalIcebergReadClosure.decode(row, deployment).identity().metadataUri();
            } else {
                var stored = json.readValue(body, ExternalMetadataObservation.MetadataPayload.class);
                primary = stored.observation().receipts().get(0).uri();
            }
            ExternalMetadataObservation.requireRetirement(row, provider, deployment);
            String root = catalog.properties().get("external_read_root");
            MetaExternalRegistrationTask.requireSeparateRoots(catalog.properties().get("warehouse"), root);
            String scheme = StorageObjectScope.requireRemoteProvider(root).name().toLowerCase(Locale.ROOT);
            var table = StorageObjectScope.directory(scheme, root, row.datasetUri());
            StorageObjectScope.object(scheme, table, primary);
            if (!table.equals(row.datasetUri() + "/") || !primary.startsWith(table)
                    || row.originRevision() != deployment.revision()) throw denied();
            var snapshot = new ExternalSnapshot(row.key().tenant(), row.datasetUri(), row.version(),
                    primary.substring(table.length()), ByteString.copyFrom(row.manifestSha256()),
                    ByteString.copyFrom(row.schemaSha256()));
            if (!provider.equals(snapshot.registrationProvider()) || "lance".equals(provider)) throw denied();
            var evidence = new Evidence(deployment, row.key(), provider, row.registrationId(), body);
            return new Registration(UUID.fromString(row.registrationId()), snapshot,
                    ByteString.copyFrom(json.writeValueAsBytes(evidence)));
        } catch (IOException malformed) {
            throw new CatalogBackendException("Invalid external metadata evidence", malformed);
        }
    }

    static ExternalSourceRegistration decode(CatalogDescriptor catalog, SourceTableKey key, Registration stored) {
        Evidence evidence;
        try {
            evidence = JsonMapperFactory.shared().readValue(stored.evidence().toByteArray(), Evidence.class);
        } catch (IOException malformed) {
            throw new CatalogBackendException("Invalid external registration", malformed);
        }
        if (!key.equals(evidence.key()) || !deployment(catalog).equals(evidence.deployment())
                || !catalog.provider().equals(evidence.provider())
                || !stored.id().toString().equals(evidence.registrationId())) throw denied();
        var snapshot = stored.snapshot();
        var row = new ExternalSourceRegistration(key, stored.id().toString(), snapshot.datasetUri(),
                snapshot.version(), snapshot.schemaSha256().toByteArray(), snapshot.manifestSha256().toByteArray(),
                evidence.payload(), catalog.revision());
        if (!stored.equals(encode(catalog, row))) throw denied();
        return row;
    }

    static SourceCatalogDeployment deployment(CatalogDescriptor catalog) {
        return new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision());
    }

    static SecurityException denied() {
        return new SecurityException("External metadata differs from the authorized registration");
    }

    static ExternalMetadataObservation issued(CoordinatorMetaCatalogAuthority catalogs,
            MetaCatalogDeploymentProjection projection, SourceCatalogDeployment deployment,
            String tenant, String principal) {
        return new ExternalMetadataObservation(deployment, key -> {
            if (!tenant.equals(key.tenant())) throw denied();
            var access = catalogs.read(tenant, principal);
            var current = access.catalog(deployment.catalog()).orElseThrow(MetaExternalMetadata::denied);
            projection.requireCurrent(tenant, java.util.List.of(current));
            var descriptor = projection.getCatalogDescriptor(deployment.catalog())
                    .filter(current::matches).orElseThrow(MetaExternalMetadata::denied);
            if (!deployment.equals(deployment(descriptor))) throw denied();
            var table = key.table();
            if (!access.canAccessSchema(deployment.catalog(), table.schema())
                    || !access.canSelectTable(deployment.catalog(), table.schema(), table.table())) throw denied();
            var scope = new Scope(principal, access.revision(), tenant, deployment.catalog(),
                    deployment.incarnation(), deployment.revision(), table.schema(), table.table());
            var result = access.runtime().fileRegistryAuthority().externalRegistrations()
                    .read(scope, Purpose.SELECT, access.deadline(), access.workflow(), access::requireLive);
            access.requireLive();
            if (result instanceof Missing<Registration>) return Optional.empty();
            if (!(result instanceof Found<Registration> found)) throw denied();
            return Optional.of(decode(descriptor, key, found.value()));
        }, Optional.empty());
    }
}
