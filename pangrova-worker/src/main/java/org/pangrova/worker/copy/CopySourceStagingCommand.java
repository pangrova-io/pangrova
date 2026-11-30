package org.pangrova.worker.copy;

import org.pangrova.protocol.rest.copy.CopySourceReadHttp;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.file.api.copy.CopySourceEndpointPolicy;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.common.enums.StorageType;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** Worker-owned exact provider read and managed staging for one admitted COPY attempt. */
public final class CopySourceStagingCommand {
    private final CopySourceReadClient admissions;
    private final Function<StorageType, ObjectStoreAccessorProvider> sourceProviders;
    private final ManagedBlobStorage managedStorage;
    private final Path stagingRoot;
    private final long maxSourceBytes;
    private final boolean allowLoopbackSourceTest;

    /** Uses the Worker default credential chain and the admitted exact profile configuration. */
    public CopySourceStagingCommand(CopySourceReadClient admissions,
                                    ManagedBlobStorage managedStorage, Path stagingRoot, long maxSourceBytes) {
        this(admissions, type -> ObjectStoreProviders.open(type,
                CopySourceStagingCommand.class.getClassLoader()), managedStorage,
                stagingRoot, maxSourceBytes, false);
    }

    /** Uses a fresh Worker-local provider owner per cancellable transfer. */
    public CopySourceStagingCommand(CopySourceReadClient admissions,
                                    Function<StorageType, ObjectStoreAccessorProvider> sourceProviders,
                                    ManagedBlobStorage managedStorage, Path stagingRoot, long maxSourceBytes) {
        this(admissions, sourceProviders, managedStorage, stagingRoot, maxSourceBytes, false);
    }

    /** Explicit local MinIO integration transport; cannot accept a remote HTTP source. */
    public static CopySourceStagingCommand forLoopbackTest(
            CopySourceReadClient admissions, Function<StorageType, ObjectStoreAccessorProvider> sourceProviders,
            ManagedBlobStorage managedStorage, Path stagingRoot, long maxSourceBytes) {
        return new CopySourceStagingCommand(admissions, sourceProviders,
                managedStorage, stagingRoot, maxSourceBytes, true);
    }

    private CopySourceStagingCommand(CopySourceReadClient admissions,
                                     Function<StorageType, ObjectStoreAccessorProvider> sourceProviders,
                                     ManagedBlobStorage managedStorage, Path stagingRoot,
                                     long maxSourceBytes, boolean allowLoopbackSourceTest) {
        this.admissions = Objects.requireNonNull(admissions, "admissions");
        this.sourceProviders = Objects.requireNonNull(sourceProviders, "sourceProviders");
        this.managedStorage = Objects.requireNonNull(managedStorage, "managedStorage");
        this.stagingRoot = Objects.requireNonNull(stagingRoot, "stagingRoot");
        if (maxSourceBytes <= 0) {
            throw new IllegalArgumentException("COPY source size limit must be positive");
        }
        this.maxSourceBytes = maxSourceBytes;
        this.allowLoopbackSourceTest = allowLoopbackSourceTest;
    }

    /** Rechecks authority before and after I/O; a retry reads only immutable managed content. */
    public CopySourceReadHttp.StagedSource execute(String nonce, CopySourceReadHttp.Scope scope,
                                                   CopyPreparation budget) throws IOException {
        Objects.requireNonNull(budget, "budget").checkpoint();
        requireManagedStorage(scope);
        var redeemed = admissions.redeem(nonce, scope);
        StorageProfile sourceProfile = authorizedProfile(sourceProfile(redeemed.profile()));
        VersionedCopyStager.StagedSource staged;
        try {
            var stager = new VersionedCopyStager(managedStorage,
                    stagingRoot, maxSourceBytes);
            staged = redeemed.stagedSource() == null
                    ? stager.stage(sourceAccessor(sourceProfile, budget), sourceProfile,
                            scope.canonicalSourceUrl(), scope.tenantId(), budget)
                    : stager.resume(sourceProfile, scope.canonicalSourceUrl(), scope.tenantId(),
                            existing(sourceProfile.name(), scope, redeemed.stagedSource()), budget);
        } finally {
            budget.cleanupSourceClient();
        }
        var proof = new CopySourceReadHttp.StagedSource(staged.sourceVersionId(),
                staged.managedObjectUri(), staged.contentSha256(), staged.contentSize(),
                staged.tenantScope());
        budget.checkpoint();
        return admissions.record(nonce, scope, proof);
    }

    private void requireManagedStorage(CopySourceReadHttp.Scope scope) {
        Objects.requireNonNull(scope, "scope");
        if (!managedStorage.rootUri().equals(scope.managedStorageRootUri())
                || !managedStorage.backendIdentitySha256()
                        .equals(scope.managedBackendIdentitySha256())) {
            throw new AccessDeniedException("COPY managed storage does not match admitted backend");
        }
    }

    /** Rechecks current authority before returning a locally cached attempt proof. */
    public CopySourceReadHttp.StagedSource verifyRecordedProof(String nonce, CopySourceReadHttp.Scope scope,
                                    CopySourceReadHttp.StagedSource proof) {
        var redeemed = admissions.redeem(nonce, scope);
        if (proof != null && !proof.equals(redeemed.stagedSource())) {
            throw new AccessDeniedException("COPY cached staged proof is no longer admitted");
        }
        return redeemed.stagedSource();
    }

    /** Produces a verified task-private Parquet file without trusting a network file path. */
    public VerifiedLocalCopySource executeForNative(String nonce, CopySourceReadHttp.Scope scope)
            throws IOException {
        return executeForNative(nonce, scope, CopyMaterialization.standalone());
    }

    /** Executing tasks must use their actual shared grant rather than standalone preparation. */
    public VerifiedLocalCopySource executeForNative(String nonce, CopySourceReadHttp.Scope scope,
                                                   CopyMaterialization ownership) throws IOException {
        Objects.requireNonNull(ownership, "ownership");
        requireManagedStorage(scope);
        var redeemed = admissions.redeem(nonce, scope);
        var proof = redeemed.stagedSource();
        if (proof == null) {
            throw new IllegalStateException("COPY Native scan requires a previously staged source proof");
        }
        StorageProfile profile = authorizedProfile(sourceProfile(redeemed.profile()));
        VerifiedLocalCopySource local = null;
        try {
            var stager = new VersionedCopyStager(managedStorage,
                    stagingRoot, maxSourceBytes);
            local = stager.materialize(profile, scope.canonicalSourceUrl(), scope.tenantId(),
                    existing(profile.name(), scope, proof), ownership);
        } catch (IOException | RuntimeException | Error failure) {
            closeOnFailure(local, failure);
            throw failure;
        }
        try {
            if (!proof.equals(admissions.redeem(nonce, scope).stagedSource())) {
                throw new AccessDeniedException("COPY staged proof changed after local scan materialization");
            }
            return local;
        } catch (RuntimeException | Error failure) {
            closeOnFailure(local, failure);
            throw failure;
        }
    }

    private static void closeOnFailure(VerifiedLocalCopySource local, Throwable failure) {
        if (local == null) {
            return;
        }
        try {
            local.close();
        } catch (IOException cleanup) {
            failure.addSuppressed(cleanup);
        }
    }

    private static StorageProfile sourceProfile(CopySourceReadHttp.Profile publicProfile) {
        return new StorageProfile(publicProfile.name(), publicProfile.type(),
                publicProfile.bucket(), publicProfile.prefix(), publicProfile.endpoint(),
                publicProfile.region(), Map.of(), Map.of(
                        "path-style-access", Boolean.toString(publicProfile.pathStyleAccess())));
    }

    StorageProfile authorizedProfile(StorageProfile profile) {
        if (profile.region().isBlank()) throw new IllegalArgumentException("COPY source region is required");
        var endpoint = CopySourceEndpointPolicy.require(profile.endpoint(), allowLoopbackSourceTest);
        return new StorageProfile(profile.name(), profile.type(), profile.bucket(), profile.prefix(),
                endpoint.toASCIIString(), profile.region(), profile.credentials(), profile.options());
    }

    /** Each cancellable preparation owns its provider resources, never another attempt's client. */
    ObjectStoreAccessor sourceAccessor(StorageProfile profile, CopyPreparation budget) {
        var owner = sourceProviders.apply(profile.type());
        try {
            budget.ownSourceClient(owner);
        } catch (RuntimeException | Error failure) {
            owner.close();
            throw failure;
        }
        var accessor = owner.accessor(profile);
        if (accessor.storageType() != profile.type() || !accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("COPY source provider cannot prove exact historical reads");
        }
        return accessor;
    }

    private static VersionedCopyStager.StagedSource existing(
            String profileName, CopySourceReadHttp.Scope scope,
            CopySourceReadHttp.StagedSource proof) {
        return new VersionedCopyStager.StagedSource(profileName,
                scope.canonicalSourceUrl(), proof.sourceVersionId(), proof.managedObjectUri(),
                proof.tenantScope(), proof.contentSha256(), proof.contentSize());
    }
}
