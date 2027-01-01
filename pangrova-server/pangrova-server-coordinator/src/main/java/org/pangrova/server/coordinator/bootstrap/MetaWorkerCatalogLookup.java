package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ManagedPaimonCatalogProperties;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDeploymentLookup;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.CoordinatorMembershipSession;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.secret.resolution.SecretTemplates;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.Optional;
import java.util.Set;

/** The dedicated QUERY host publishes only an exact admitted deployment, never resolved credentials. */
record MetaWorkerCatalogLookup(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection projection,
        Optional<PaimonOriginalSdkWriteDeployment> paimon, Set<StorageType> externalRegistrationProviders)
        implements CatalogDeploymentLookup {
    MetaWorkerCatalogLookup {
        externalRegistrationProviders = Set.copyOf(externalRegistrationProviders);
    }

    @Override
    public Optional<CatalogDescriptor> findCatalogDescriptorRevision(String name, String incarnation, long revision) {
        var budget = CoordinatorMembershipSession.hardOperationBudget();
        var workflow = MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(budget), budget);
        runtime.requireConfirmedReady(workflow);
        var result = projection.findCatalogDescriptorRevision(name, incarnation, revision)
                .filter(this::eligible);
        runtime.requireConfirmedReady(workflow);
        return result;
    }

    private boolean eligible(CatalogDescriptor descriptor) {
        if (MetaCatalogDeploymentProjection.managedIceberg(descriptor)) return referencesOnly(descriptor);
        if (!MetaCatalogDeploymentProjection.managedPaimon(descriptor)) {
            if (descriptor.properties().containsKey("external_read_root")) {
                return externalReferences(descriptor, externalRegistrationProviders);
            }
            return ordinaryReferences(descriptor, runtime.ordinaryLanceEnrolled())
                    && projection.getCatalogDescriptor(descriptor.name()).filter(descriptor::equals).isPresent();
        }
        if (!paimonReferences(descriptor, paimon)) return false;
        projection.requirePaimonNamespace(descriptor);
        return true;
    }

    /** The transport may load one declared revision. Its actual tenant and task still require separate admission. */
    static boolean paimonReferences(CatalogDescriptor descriptor, Optional<PaimonOriginalSdkWriteDeployment> role) {
        if (role.isEmpty() || descriptor.storageContract() == null
                || !MetaCatalogDeploymentProjection.managedPaimon(descriptor)
                || !ManagedPaimonCatalogProperties.usesMeta(descriptor.properties())
                || !unresolvedCredentials(descriptor.properties()) || !referencesOnly(descriptor)) return false;
        CatalogStorageRoutingContract.validateRaw(descriptor.storageContract(), descriptor.properties());
        var binding = CatalogExecutionBindingFactory.from(descriptor);
        var qualification = role.orElseThrow().qualification();
        return descriptor.allowedTenants().stream().anyMatch(tenant -> qualification.test(binding, tenant));
    }

    /** Only the current ordinary deployment may furnish unresolved routing to a signed write task. */
    static boolean ordinaryReferences(CatalogDescriptor descriptor, boolean enrolled) {
        if (!enrolled || !"lance".equals(descriptor.provider())
                || !MetaCatalogDeploymentProjection.supportsNameListing(descriptor)) return false;
        var properties = descriptor.properties();
        if (properties.containsKey("external_read_root") || !unresolvedCredentials(properties)
                || properties.keySet().stream().anyMatch(key -> key.startsWith("external.storage."))) return false;
        var warehouse = properties.getOrDefault("warehouse", "");
        CatalogStorageRoutingContract.validateRaw(descriptor.storageContract(), properties);
        if (warehouse.startsWith("s3://")) return referencesOnly(descriptor);
        if (!warehouse.startsWith("oss://")) return false;
        CatalogStorageRoutingContract.ordinaryOssWriteOptions(properties);
        return SecretTemplates.isReference(properties.get("native.storage.oss.access-key"))
                && SecretTemplates.isReference(properties.get("native.storage.oss.secret-key"));
    }

    static boolean externalReferences(CatalogDescriptor descriptor, Set<StorageType> providers) {
        if (!"lance".equals(descriptor.provider()) || providers.isEmpty()
                || descriptor.storageContract() == null
                || !MetaCatalogDeploymentProjection.supportsNameListing(descriptor)) return false;
        var properties = descriptor.properties();
        String root = properties.get("external_read_root");
        var storage = StorageObjectScope.remoteProvider(root).filter(providers::contains);
        if (storage.isEmpty()) return false;
        String warehouse = properties.get("warehouse");
        MetaExternalRegistrationTask.requireSeparateRoots(warehouse, root);
        CatalogStorageRoutingContract.validateRaw(descriptor.storageContract(), properties);
        if (storage.get() == StorageType.OSS) {
            CatalogStorageRoutingContract.externalOssMetadataRoute(properties);
            CatalogStorageRoutingContract.externalOssCredentialReferences(properties);
        } else {
            CatalogStorageRoutingContract.requireS3Routing(properties);
        }
        if (!unresolvedCredentials(properties)) return false;
        var managed = StorageObjectScope.remoteProvider(warehouse);
        if (managed.isPresent()) {
            String prefix = managed.get() == StorageType.S3 ? "native.storage.s3." : "native.storage.oss.";
            if (!SecretTemplates.isReference(properties.get(prefix + "access-key"))
                    || !SecretTemplates.isReference(properties.get(prefix + "secret-key"))) return false;
        }
        return storage.get() != StorageType.S3
                || SecretTemplates.isReference(properties.get("native.storage.s3.access-key"))
                && SecretTemplates.isReference(properties.get("native.storage.s3.secret-key"));
    }

    private static boolean unresolvedCredentials(java.util.Map<String, String> properties) {
        for (String prefix : Set.of("native.storage.s3.", "native.storage.oss.", "external.storage.oss.")) {
            for (String credential : Set.of("access-key", "secret-key", "security-token")) {
                var value = properties.getOrDefault(prefix + credential, "");
                if (!value.isEmpty() && !SecretTemplates.isReference(value)) return false;
            }
        }
        return true;
    }

    static boolean referencesOnly(CatalogDescriptor descriptor) {
        var properties = descriptor.properties();
        if (!properties.getOrDefault("warehouse", "").startsWith("s3://")) return false;
        CatalogStorageRoutingContract.requireS3Routing(properties);
        String prefix = "native.storage.s3.";
        var token = properties.getOrDefault(prefix + "security-token", "");
        return SecretTemplates.isReference(properties.get(prefix + "access-key"))
                && SecretTemplates.isReference(properties.get(prefix + "secret-key"))
                && (token.isEmpty() || SecretTemplates.isReference(token));
    }
}
