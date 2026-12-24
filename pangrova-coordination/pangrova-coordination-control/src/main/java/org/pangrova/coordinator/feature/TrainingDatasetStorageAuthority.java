package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.IndependentTarget;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogArtifactProfileReference;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.file.api.profile.CurrentStorageProfile;
import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import com.google.protobuf.ByteString;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.net.URI;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;

/** Explicit first-cohort storage scope: exact catalog deployment and immutable generation prefix. */
final class TrainingDatasetStorageAuthority {
    private TrainingDatasetStorageAuthority() {}

    static ArtifactStorageAuthority bind(CatalogRegistry catalogs, QualifiedTableName source,
            ConnectorSession actor, String generationRoot) {
        return bind(catalogs, source, actor, generationRoot, false);
    }

    /** OSS is a distinct explicit qualification of the private retained materialization vector. */
    static ArtifactStorageAuthority bind(CatalogRegistry catalogs, QualifiedTableName source,
            ConnectorSession actor, String generationRoot, boolean privateMaterialized) {
        var handle = catalogs.getCatalog(source.catalog());
        var descriptor = handle.getDescriptor();
        String tenant = actor.getProperties().get("tenant_id");
        if (handle.getState() != CatalogState.ACTIVE || !actor.getCatalog().orElse("").equals(descriptor.name())
                || tenant == null || tenant.isBlank()
                || (!descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant))) {
            throw new AccessDeniedException("Training Dataset storage requires an active tenant-authorized catalog");
        }
        return bindDescriptor(descriptor, generationRoot, privateMaterialized);
    }

    /** Artifact destination has its own current tenant-authorized serving deployment, not a source scan lease. */
    static ArtifactStorageAuthority bindDeployment(RetainedCatalogDeployment deployment, String generationRoot,
            boolean privateMaterialized) {
        var authority = bindDescriptor(deployment.descriptor(), generationRoot, privateMaterialized);
        deployment.verifyCurrent();
        return authority;
    }

    private static ArtifactStorageAuthority bindDescriptor(CatalogDescriptor descriptor, String generationRoot,
            boolean privateMaterialized) {
        String warehouse = descriptor.properties().getOrDefault("warehouse", "");
        var root = canonicalRoot(generationRoot, privateMaterialized);
        var allowed = canonicalRoot(warehouse, privateMaterialized);
        if (!isStrictChild(allowed, root)) {
            throw new IllegalArgumentException(
                    "Training Dataset artifact root must be under its exact catalog warehouse; "
                    + "configure the artifact storage root within that warehouse");
        }
        var authority = ArtifactStorageAuthority.newBuilder()
                .setCatalog(CatalogExecutionBindingFactory.from(descriptor))
                .setRootUri(generationRoot)
                .setRequireS3Version("s3".equals(root.getScheme()));
        if ("oss".equals(root.getScheme())) {
            authority.setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        }
        if (authority.getRequireS3Version() || ArtifactStorageAuthorityContract.isOssCandidate(authority.build())) {
            var location = deriveVersionedLocation(authority.build(), descriptor, Map.of());
            authority.setExactRevisionScopeSha256(ByteString.copyFrom(
                    HexFormat.of().parseHex(location.revisionScopeSha256())));
        }
        var bound = authority.build();
        if (privateMaterialized) ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(bound);
        else ArtifactStorageAuthorityContract.validate(bound);
        return bound;
    }

    static ArtifactStorageAuthority requireCurrent(CatalogRegistry catalogs, Version version) {
        return requireCurrent(catalogs, version, 1);
    }

    static ArtifactStorageAuthority requireCurrent(CatalogRegistry catalogs, Version version, int memberCount) {
        return requireCurrent(catalogs, version, memberCount, Optional.empty());
    }

    static ArtifactStorageAuthority requireCurrent(CatalogRegistry catalogs, Version version, int memberCount,
            Optional<String> independentS3Target) {
        return requireCurrentTarget(catalogs, version, memberCount, independentS3Target.map(binding ->
                new IndependentTarget(
                        binding, false)));
    }

    static ArtifactStorageAuthority requireCurrentTarget(CatalogRegistry catalogs, Version version, int memberCount,
            Optional<IndependentTarget> targetBinding) {
        var export = version.export().orElseThrow();
        try {
            var stored = ArtifactStorageAuthority.parseFrom(
                    Base64.getDecoder().decode(export.storageAuthorityBase64()));
            if (ArtifactStorageAuthorityContract.isOssCandidate(stored)) {
                ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(stored);
            }
            var definition = version.definition();
            boolean typedOss = targetBinding.filter(
                    IndependentTarget::oss)
                    .isPresent();
            boolean privateMaterialized = definition.privateMaterializedVector(memberCount);
            var primary = TrainingDatasetSourceRetention.name(definition.source());
            var target = definition.key().id();
            String storageCatalog = stored.getCatalog().getCatalogName();
            // New private publications are bound to the Dataset destination. Preserve an already
            // issued source-bound authority only for its original reclamation/replay obligation.
            boolean publicMaterialized = definition.publicMaterializedVector(memberCount);
            if (targetBinding.isPresent() && (memberCount != 1
                    || definition.strategy() != org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.MATERIALIZED
                    || definition.publicSourceVector() || definition.privateSingletonQualification()
                    || primary.catalog().equals(target.catalogName())
                    || (typedOss ? !ArtifactStorageAuthorityContract.isOssCandidate(stored)
                            : !stored.getRequireS3Version()) || stored.getExactRevisionScopeSha256().size() != 32
                    || !org.pangrova.common.crypto.Sha256Digests.matchesSha256(stored.getCatalog().toByteArray(),
                            targetBinding.orElseThrow().binding()))) {
                throw new IllegalStateException("Independent typed target differs from its frozen storage authority");
            }
            String expectedStorageCatalog = publicMaterialized || targetBinding.isPresent()
                    ? target.catalogName()
                    : definition.retainedMaterializedVector(memberCount) && target.catalogName().equals(storageCatalog)
                            ? target.catalogName() : primary.catalog();
            if (publicMaterialized && (!stored.getRequireS3Version()
                    || stored.getExactRevisionScopeSha256().size() != 32)) {
                throw new IllegalStateException("Public materialized Dataset lacks its exact S3 destination");
            }
            if (!expectedStorageCatalog.equals(storageCatalog)) {
                throw new IllegalStateException("Dataset artifact destination differs from its frozen owner");
            }
            var deployment = RetainedCatalogDeployment.open(catalogs, expectedStorageCatalog, target.tenantId());
            var actual = bindDeployment(deployment, stored.getRootUri(), privateMaterialized || typedOss);
            // Historical deployments deliberately did not persist a filesystem scope proof.
            // Never upgrade an old receipt by interpreting the current configuration as newly observed evidence.
            if (stored.getExactRevisionScopeSha256().isEmpty()) {
                actual = actual.toBuilder().clearExactRevisionScopeSha256().build();
            }
            if (!actual.equals(stored)) {
                throw new AccessDeniedException(
                        "Training Dataset storage deployment differs from publication authority");
            }
            return stored;
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalStateException("Invalid persisted Training Dataset storage authority", invalid);
        }
    }

    /** Checks an explicit current profile reference for a new export, without changing the receipt or write route. */
    static Optional<DeclaredProfile> requireDeclaredProfile(ArtifactStorageAuthority authority,
            CatalogDescriptor descriptor, CurrentStorageProfile profiles) {
        var declaration = descriptor.artifactProfileReference();
        if (declaration.isEmpty()) return Optional.empty();
        var reference = declaration.orElseThrow();
        if (authority.getExactRevisionScopeSha256().size() != 32) {
            throw new IllegalStateException("Declared artifact storage profile requires an exact versioned output");
        }
        var location = exactLocation(authority, descriptor, Map.of());
        var revision = profiles.getCurrentRevision(reference.name())
                .filter(candidate -> reference.name().equals(candidate.profile().name())
                        && reference.incarnation().toString().equals(candidate.incarnationId())
                        && reference.revision() == candidate.revision())
                .orElseThrow(() -> new IllegalStateException(
                        "Declared artifact storage profile revision is unavailable or changed"));
        var profile = revision.profile();
        var expected = location.profile();
        String root = location.baseKey();
        // The declaration may own exactly this directory or a wider ancestor. A trailing slash
        // denotes a directory; the strict descendant objects still belong to its admitted prefix.
        if (profile.type() != expected.type() || !profile.bucket().equals(expected.bucket())
                || !profile.endpoint().equals(expected.endpoint()) || !profile.region().equals(expected.region())
                || profile.addressingMode() != expected.addressingMode()
                || !(profile.isKeyWithinPrefix(root) || profile.prefix().equals(root + "/"))) {
            throw new IllegalStateException(
                    "Declared artifact storage profile differs from the original catalog route");
        }
        // This is a non-secret immutable definition only, never a storage permission or task admission.
        return Optional.of(new DeclaredProfile(reference, revision.multipartWrite()));
    }

    record DeclaredProfile(CatalogArtifactProfileReference reference,
                           Optional<StorageProfileRevision.MultipartWrite> multipartWrite) {}

    /** One literal filesystem route for submission and eventual historical reclamation. */
    static ObjectLocation exactLocation(ArtifactStorageAuthority authority, CatalogDescriptor descriptor,
            Map<String, String> credentials) {
        ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(authority);
        var location = deriveVersionedLocation(authority, descriptor, credentials);
        if (!authority.getExactRevisionScopeSha256().isEmpty()
                && !location.revisionScopeSha256().equals(
                        HexFormat.of().formatHex(authority.getExactRevisionScopeSha256().toByteArray()))) {
            throw new IllegalStateException("Artifact revision route differs from its persisted scope");
        }
        return location;
    }

    private static ObjectLocation deriveVersionedLocation(ArtifactStorageAuthority authority,
            CatalogDescriptor descriptor, Map<String, String> credentials) {
        boolean oss = ArtifactStorageAuthorityContract.isOssCandidate(authority);
        if ((!authority.getRequireS3Version() && !oss)
                || !CatalogExecutionBindingFactory.from(descriptor).equals(authority.getCatalog())) {
            throw new IllegalStateException("Artifact revision requires its original catalog deployment");
        }
        canonicalRoot(authority.getRootUri(), oss);
        var properties = descriptor.properties();
        String prefix = oss ? "native.storage.oss." : "native.storage.s3.";
        if (oss) CatalogStorageRoutingContract.requireOssRouting(properties);
        else CatalogStorageRoutingContract.requireS3Routing(properties);
        var addressing = oss ? CatalogStorageRoutingContract.ossAddressing(properties)
                : StorageAddressingMode.legacy(Boolean.parseBoolean(properties.get(prefix + "path-style-access")));
        Map<String, String> options = addressing == StorageAddressingMode.CNAME
                ? Map.of("path-style-access", "false", StorageAddressingMode.OPTION, addressing.literal())
                : Map.of("path-style-access", Boolean.toString(addressing.pathStyle()));
        return ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                oss ? StorageType.OSS : StorageType.S3, authority.getRootUri(),
                properties.get(prefix + "endpoint"), properties.get(prefix + "region"), credentials, options);
    }

    /** Pure receipt validation shared by publication and every admitted immutable read page. */
    static void requireOutput(ArtifactStorageAuthority authority, GenerationOutput output) {
        boolean oss = ArtifactStorageAuthorityContract.isOssCandidate(authority);
        if (!ownsObject(authority, output.opaqueUri())
                || (authority.getRequireS3Version() && output.s3VersionId().isEmpty())
                || (oss && (output.exactRevision().isEmpty() || !output.s3VersionId().isEmpty()))) {
            throw new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Training Dataset export lacks exact scoped immutable object receipts");
        }
        if (oss) {
            org.pangrova.generation.codec.format.TabularOutputCohortContract.requirePersistedRevision(
                    authority, output);
        }
    }

    static boolean ownsObject(ArtifactStorageAuthority authority, String uri) {
        boolean oss = ArtifactStorageAuthorityContract.isOssCandidate(authority);
        return isStrictChild(canonicalRoot(authority.getRootUri(), oss), canonicalRoot(uri, oss));
    }

    static URI canonicalRoot(String value) {
        return canonicalRoot(value, false);
    }

    static URI canonicalRoot(String value, boolean ossCandidate) {
        if (value == null || value.isBlank() || value.indexOf('%') >= 0 || value.indexOf('\\') >= 0) {
            throw new IllegalArgumentException("Training Dataset storage URI must be an unambiguous absolute path");
        }
        URI uri = URI.create(value);
        if (uri.getScheme() == null) {
            if (!uri.getPath().startsWith("/")) {
                throw new IllegalArgumentException("Training Dataset local storage path must be absolute");
            }
            uri = URI.create("file:" + value);
        }
        requireAbsoluteObjectPath(uri, ossCandidate);
        return uri;
    }

    private static void requireAbsoluteObjectPath(URI uri, boolean ossCandidate) {
        boolean objectStore = "s3".equals(uri.getScheme()) || (ossCandidate && "oss".equals(uri.getScheme()));
        if ((!objectStore && !"file".equals(uri.getScheme()))
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                || uri.getPath() == null || !uri.getPath().startsWith("/")
                || !uri.normalize().equals(uri) || uri.getRawPath().contains("//")
                || (objectStore && (uri.getHost() == null || uri.getPort() != -1))
                || ("file".equals(uri.getScheme()) && uri.getAuthority() != null)) {
            throw new IllegalArgumentException("Unsupported or ambiguous Training Dataset storage URI");
        }
    }

    private static boolean isStrictChild(URI root, URI child) {
        String prefix = root.getPath().replaceAll("/+$", "") + "/";
        return root.getScheme().equals(child.getScheme())
                && java.util.Objects.equals(root.getAuthority(), child.getAuthority())
                && child.getPath().startsWith(prefix) && child.getPath().length() > prefix.length();
    }
}
