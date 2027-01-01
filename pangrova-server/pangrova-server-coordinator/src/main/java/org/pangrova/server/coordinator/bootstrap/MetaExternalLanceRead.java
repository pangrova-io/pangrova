package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.ExternalRegistrationClient.Publication;
import org.pangrova.metastore.client.ExternalRegistrationClient.Registration;
import org.pangrova.metastore.client.ExternalRegistrationClient.Scope;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Missing;
import org.pangrova.protocol.catalog.ExternalLanceReadQualification;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/** One signed read deployment. Each use reopens its exact registration through the current Meta ACL cut. */
record MetaExternalLanceRead(ExternalLanceReadQualification role,
        MetaCatalogDeploymentProjection projection) {
    record Selection(CatalogDescriptor descriptor, Scope scope, Registration registration, long revision) {}

    boolean supports(CatalogDescriptor descriptor) {
        var deployment = role.inventory().deployment();
        return deployment.catalog().equals(descriptor.name())
                && deployment.incarnation().equals(descriptor.incarnationId())
                && deployment.revision() == descriptor.revision()
                && MetaWorkerCatalogLookup.externalReferences(descriptor, Set.of(StorageType.OSS))
                && role.inventory().externalRoot().equals(descriptor.properties().get("external_read_root"));
    }

    ExternalLancePlanning require(CoordinatorMetaCatalogAuthority.Access access, SelectedTableRead read) {
        if (read.authorizationRevision() != access.revision()
                || !role.inventory().table().equals(read.name())) throw denied();
        var current = select(access, read.principal()).orElseThrow(MetaExternalLanceRead::denied);
        var plan = new ExternalLancePlanning(role, current);
        if (!plan.declaration().evidence().equals(read)) throw denied();
        return plan;
    }

    Optional<Selection> select(CoordinatorMetaCatalogAuthority.Access access, String principal) {
        var inventory = role.inventory();
        var table = inventory.table();
        if (!access.tenant().equals(inventory.registration().key().tenant())
                || !access.canAccessSchema(table.catalog(), table.schema())
                || !access.canSelectTable(table.catalog(), table.schema(), table.table())) throw denied();
        var catalog = access.catalog(table.catalog()).orElseThrow(MetaExternalLanceRead::denied);
        var scope = new Scope(principal, access.revision(), access.tenant(), table.catalog(),
                catalog.incarnationId(), catalog.revision(), table.schema(), table.table());
        var deployment = inventory.deployment();
        if (!deployment.incarnation().equals(scope.incarnation()) || deployment.revision() != scope.revision()) {
            throw denied();
        }
        projection.requireCurrent(access.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(table.catalog())
                .filter(catalog::matches)
                .filter(this::supports)
                .orElseThrow(MetaExternalLanceRead::denied);
        var result = access.runtime().fileRegistryAuthority().externalRegistrations().select(
                scope, access.deadline(), access.workflow(), access::requireLive);
        if (result instanceof Missing<Publication>) return Optional.empty();
        if (!(result instanceof Found<Publication> found)) {
            throw new CatalogBackendException("Cannot confirm external Lance registration");
        }
        var current = requireEvidence(scope, found.value().registration(), inventory.evidenceSha256());
        if (!current.registration().sameRegistration(inventory.registration())
                || !current.objects().equals(inventory.objects())) throw denied();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        access.requireLive();
        return Optional.of(new Selection(descriptor, scope, found.value().registration(), found.value().revision()));
    }

    static ExternalLanceObservation requireEvidence(Scope scope, Registration registration, String expected) {
        if (!Sha256Digests.matchesSha256(registration.evidence().toByteArray(), expected)) throw denied();
        return MetaExternalRegistrationTask.decode(scope, registration);
    }

    private static SecurityException denied() {
        return new SecurityException("External Lance read differs from the current signed observation");
    }
}
