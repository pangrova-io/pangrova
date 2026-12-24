package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.task.ConnectorMetadataCompilation;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.generation.source.GeneratedValueSourceEvidence;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.generation.api.job.SnapshotPinIntent;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;

import java.util.Objects;
import java.util.function.Function;

/** Validates durable Native index source pins before dispatch or publication. */
public final class ArtifactSnapshotPinValidator {
    private final GenerationJobStore store;
    private final CatalogRegistry catalogs;
    private final Function<ConnectorSession, SnapshotPinProvider> pinProviders;
    private final ConnectorMetadataCompilation sourceCompilation;

    /**
     * Creates a validator using the caller-owned metadata compilation lifetime.
     *
     * @param store durable artifact and pin authority
     * @param catalogs currently visible catalog deployments
     * @param pinProviders authorized physical pin resolution
     * @param sourceCompilation metadata compilation owner retained by the bootstrap
     */
    public ArtifactSnapshotPinValidator(
            GenerationJobStore store, CatalogRegistry catalogs,
            Function<ConnectorSession, SnapshotPinProvider> pinProviders,
            ConnectorMetadataCompilation sourceCompilation) {
        this.store = Objects.requireNonNull(store, "store");
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.pinProviders = Objects.requireNonNull(pinProviders, "pinProviders");
        this.sourceCompilation = Objects.requireNonNull(sourceCompilation, "sourceCompilation");
    }

    /** Revalidates the durable and connector pin before Native work can proceed. */
    public void validate(GenerationJob job) {
        if (isNativeIndex(job)) validateNative(job);
        else if (GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(job.artifactType())) {
            validateGeneratedValue(job);
        }
    }

    private void validateGeneratedValue(GenerationJob job) {
        var expected = job.dependencySet().nativeSourceIdentity(job.sourceId(), job.sourceSnapshot())
                .orElseThrow(() -> unqualified("Generated value source has no original selected physical proof"));
        if (GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT.equals(job.sourceSnapshot())) {
            if (job.expectedPages() != 0 || job.emptyPartitionPolicy()
                    != org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS) {
                throw unqualified("Empty generated source has physical work");
            }
            // There is no physical source to hold. The immutable zero-page graph was admitted
            // with its exact selected EMPTY declaration by the original write transaction.
            return;
        }
        var held = store.loadAuthorizedGeneratedValueSnapshotPin(job.tenantId(), job.jobId())
                .orElseThrow(() -> new SnapshotExpiredException(
                        job.sourceSnapshot(), "Generated value job has no durable source hold"));
        requireGeneratedPin(job, held, expected);
        var reservation = held.reservation();
        var tables = reservation.authority().authorizationScope().permissions().stream()
                .filter(permission -> permission.privilege() == Privilege.SELECT
                        && permission.table().toString().equals(job.sourceId()))
                .map(org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission::table)
                .distinct().toList();
        if (tables.size() != 1) throw unqualified("Generated retained source differs from its original read scope");
        var table = tables.get(0);
        var session = new GeneratedRetentionSession(table, reservation.authority().principal(), job.tenantId());
        sourceCompilation.execute(session, scoped -> {
            var deployment = RetainedCatalogDeployment.open(catalogs, table.catalog(), job.tenantId())
                    .requireExpected(reservation.source().catalogDeploymentSha256());
            var metadata = deployment.queryCatalog(scoped).metadata();
            GeneratedValueSourceEvidence.validate(table, scoped, metadata, reservation, deployment);
            return Boolean.TRUE;
        });
        var confirmed = store.loadAuthorizedGeneratedValueSnapshotPin(job.tenantId(), job.jobId())
                .orElseThrow(() -> new SnapshotExpiredException(job.sourceSnapshot(),
                        "Generated value source hold changed during validation"));
        requireGeneratedPin(job, confirmed, expected);
        if (!held.equals(confirmed)) throw unqualified("Generated durable source hold changed during validation");
    }

    private static void requireGeneratedPin(GenerationJob job, GeneratedValueSnapshotPin held,
            NativeSourceIdentity expected) {
        var source = held.reservation();
        if (held.state() != SnapshotPinState.PINNED || !job.jobId().equals(held.jobId())
                || !job.tenantId().equals(source.tenantId()) || !job.artifactId().equals(source.artifactId())
                || !job.stagingGeneration().equals(source.generation()) || !job.sourceId().equals(source.sourceId())
                || !job.sourceSnapshot().equals(source.sourceSnapshot()) || !expected.equals(source.source().proof())) {
            throw unqualified("Generated durable source hold differs from its original generation");
        }
    }

    private record GeneratedRetentionSession(QualifiedTableName table, String principal, String tenant)
            implements ConnectorSession {
        @Override public String getUser() { return principal; }
        @Override public java.util.Optional<String> getCatalog() { return java.util.Optional.of(table.catalog()); }
        @Override public java.util.Optional<String> getSchema() { return java.util.Optional.of(table.schema()); }
        @Override public java.util.Map<String, String> getProperties() {
            return java.util.Map.of("tenant_id", tenant);
        }
        @Override
        public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return java.util.Optional.empty();
        }
    }

    private static boolean isNativeIndex(GenerationJob job) {
        return GenerationOutputTypeIds.VECTOR_INDEX.equals(job.artifactType())
                || GenerationOutputTypeIds.TEXT_INDEX.equals(job.artifactType());
    }

    private void validateNative(GenerationJob job) {
        SnapshotPinIntent observed = store.findSnapshotPinForJob(job.tenantId(), job.jobId())
                .orElseThrow(() -> new SnapshotExpiredException(
                        job.sourceSnapshot(), "Artifact job has no durable snapshot pin"));
        requirePinned(job, observed);
        // Metadata revalidation reads the original retained subject's source.
        // Reauthorize the exact persisted scope before any connector read.
        var authorized = store.loadAuthorizedSnapshotPin(job.tenantId(), observed.pinOwner())
                .orElseThrow(() -> new SnapshotExpiredException(
                        job.sourceSnapshot(), "Artifact job snapshot pin no longer exists"));
        requirePinned(job, authorized);
        if (!observed.equals(authorized) || !authorized.sourceId().equals(job.sourceId())
                || !job.jobId().equals(authorized.jobId())) {
            throw unqualified("Native index snapshot pin does not prove this exact source reservation");
        }
        var expected = job.dependencySet().nativeSourceIdentity(job.sourceId(), job.sourceSnapshot())
                .or(() -> job.dependencySet().nativeGeneratedVectorIdentity(job.sourceId(), job.sourceSnapshot())
                        .map(GenerationDependencySet.NativeGeneratedVectorIdentity::source))
                .orElseThrow(() -> unqualified("Native index selected-source owner is absent; rebuild required"));
        var resolved = DeferredIndexAuthorityResolver.resolveSubmission(authorized.authority());
        String fqn = String.join(".", resolved.table().catalog(), resolved.table().schema(), resolved.table().table());
        if (!job.tenantId().equals(resolved.tenantId()) || !job.sourceId().equals(fqn)) {
            throw unqualified("Native index source differs from the retained authorization scope");
        }
        sourceCompilation.execute(resolved.session(), session -> {
            var scoped = new DeferredIndexAuthorityResolver.Resolved(resolved.tenantId(), resolved.table(), session);
            var deployment = RetainedCatalogDeployment.open(catalogs, scoped.table().catalog(), job.tenantId());
            if (!GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT.equals(authorized.sourceSnapshot())) {
                validatePhysicalPin(authorized, scoped);
            }
            deployment.verifyCurrent();
            verifySelectedSource(job, scoped, deployment, expected);
            deployment.verifyCurrent();
            return Boolean.TRUE;
        });
        if (store.findSnapshotPinForJob(job.tenantId(), job.jobId()).filter(authorized::equals).isEmpty()) {
            throw new SnapshotExpiredException(job.sourceSnapshot(), "Native source pin changed during validation");
        }
    }

    private static void requirePinned(GenerationJob job, SnapshotPinIntent intent) {
        if (intent.state() != SnapshotPinState.PINNED
                || !intent.indexId().equals(job.artifactId())
                || !Integer.toString(intent.generation()).equals(job.stagingGeneration())
                || !intent.sourceSnapshot().equals(job.sourceSnapshot())) {
            throw new SnapshotExpiredException(
                    job.sourceSnapshot(), "Artifact job snapshot pin identity differs from its generation");
        }
    }

    private void validatePhysicalPin(SnapshotPinIntent intent, DeferredIndexAuthorityResolver.Resolved resolved) {
        SnapshotPinProvider provider = pinProviders.apply(resolved.session());
        if (provider == null) {
            throw new IllegalStateException("Authorized catalog does not support durable snapshot pinning");
        }
        provider.validateSnapshotPin(
                resolved.table().catalog(), resolved.table().schema(), resolved.table().table(),
                intent.sourceSnapshot(), new SnapshotPinOwner(
                        intent.indexId(), intent.generation(), intent.attemptId()));
    }

    private static void verifySelectedSource(
            GenerationJob job, DeferredIndexAuthorityResolver.Resolved resolved,
            RetainedCatalogDeployment deployment, NativeSourceIdentity expected) {
        var metadata = deployment.queryCatalog(resolved.session()).metadata();
        try {
            var selected = NativeIndexBuildSource.select(
                    resolved.table(), job.sourceSnapshot(), resolved.session(), metadata);
            metadata.validateReadBinding(resolved.session(), selected);
            if (!expected.equals(NativeIndexBuildSource.requireSourceProof(
                    metadata, resolved.session(), selected))) {
                throw unqualified(
                        "Native index selected source differs from its original incarnation; rebuild required");
            }
        } catch (PangrovaException unavailable) {
            if (unavailable.getErrorCode() != PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR) {
                throw unavailable;
            }
            // EMPTY no longer empty, or the exact selection/schema cannot be
            // established, is not evidence that the old pin can be released.
            throw new GenerationSourceUnqualifiedException(
                    "Native index selected source cannot be revalidated; rebuild required", unavailable);
        }
    }

    private static GenerationSourceUnqualifiedException unqualified(String message) {
        return new GenerationSourceUnqualifiedException(message);
    }

}
