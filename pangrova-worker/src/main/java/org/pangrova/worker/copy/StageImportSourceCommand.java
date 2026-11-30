package org.pangrova.worker.copy;

import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.v2.PreparedFileSource;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Worker-only exact Stage source transfer using the shared source admission and managed backend. */
public final class StageImportSourceCommand implements CopyStageLeases.ManagedStageStager, AutoCloseable {
    private static final long MAX_S3_OBJECT_BYTES = 5L * 1024 * 1024 * 1024 * 1024;
    private final CopySourceReadClient coordinator;
    private final CopySourceStagingCommand sourceClients;
    private final ManagedBlobStorage storage;
    private final ManagedFileCapabilitySigner signer;
    private final Path stagingRoot;
    private final long maxBytes;
    private final Set<String> allowedMimeTypes;

    /** Creates a Worker-only source owner using independent managed storage and MIME policy. */
    public StageImportSourceCommand(CopySourceReadClient coordinator, CopySourceStagingCommand sourceClients,
            ManagedBlobStorage storage, ManagedFileCapabilitySigner signer, Path stagingRoot,
            long maxBytes, Set<String> allowedMimeTypes) {
        this.coordinator = Objects.requireNonNull(coordinator);
        this.sourceClients = Objects.requireNonNull(sourceClients);
        this.storage = Objects.requireNonNull(storage);
        this.signer = Objects.requireNonNull(signer);
        this.stagingRoot = Objects.requireNonNull(stagingRoot);
        this.allowedMimeTypes = Set.copyOf(allowedMimeTypes);
        if (maxBytes <= 0 || maxBytes > MAX_S3_OBJECT_BYTES || this.allowedMimeTypes.isEmpty()) {
            throw new IllegalArgumentException("FILE policy missing");
        }
        this.maxBytes = maxBytes;
    }

    @Override
    public PreparedFileSource stage(PrepareStageImportRequest request, CopyPreparation budget) throws IOException {
        budget.checkpoint();
        var source = coordinator.stage("redeem", request.source(), StageImportSourceHttp.Redemption.class);
        var scope = copyScope(request, source);
        for (var pending : source.pendingMultipart()) {
            budget.checkpoint();
            var handle = multipart(pending);
            if (source.prepared() == null || !receipt(source.prepared()).object().equals(handle.object())
                    || !scope.backendSha256().equals(handle.backendSha256())) {
                throw new AccessDeniedException("Pending managed multipart differs from its exact source");
            }
            storage.abortMultipart(handle);
            multipartResolved(request, new ManagedBlobStorage.MultipartResolution(handle,
                    ManagedBlobStorage.MultipartDisposition.ABORTED, null));
        }
        if (request.source().scope().cleanupOnly()) {
            throw new org.pangrova.worker.exception.CopyPreparationHaltedException(
                    org.pangrova.protocol.v2.ErrorClass.ERROR_CLASS_CANCELLED,
                    "Managed Stage cleanup-only preparation completed");
        }
        var profile = profile(source.profile());
        var client = sourceClients.sourceClient(profile);
        try {
            budget.ownSourceClient(client);
        } catch (RuntimeException | Error failure) {
            client.close();
            throw failure;
        }
        try {
            var stager = new S3VersionedCopyStager(client, storage, stagingRoot, maxBytes);
            var verified = stager.stageManagedFile(profile, source.source().canonicalSourceUrl(), scope,
                    source.prepared() == null ? null : receipt(source.prepared()), source.source().mimeType(),
                    signer, new S3VersionedCopyStager.StageReceiptSink() {
                        @Override public void prepared(StageImportManifest.CopyReceipt receipt) {
                            record(request, "prepare", wire(receipt, null));
                        }
                        @Override public void verified(StageImportManifest.VerifiedCopy proof) {
                            record(request, "verify", wire(proof.receipt(), proof.governedFileUri()));
                        }
                        @Override public void multipartOpened(ManagedBlobStorage.MultipartHandle handle) {
                            StageImportSourceCommand.this.multipartOpened(request, handle);
                        }
                        @Override public void multipartResolved(ManagedBlobStorage.MultipartResolution resolution) {
                            StageImportSourceCommand.this.multipartResolved(request, resolution);
                        }
                    }, budget);
            return result(scope.source(), verified);
        } finally {
            budget.cleanupSourceClient();
        }
    }

    @Override
    public PreparedFileSource verify(PrepareStageImportRequest request) {
        var response = coordinator.stage("current", request.source(), StageImportSourceHttp.Redemption.class);
        var scope = copyScope(request, response);
        var current = response.prepared();
        if (request.source().scope().cleanupOnly() || !response.pendingMultipart().isEmpty()
                || current == null || current.governedFileUri() == null) return null;
        var proof = new StageImportManifest.VerifiedCopy(receipt(current), current.governedFileUri());
        scope.requireReceipt(proof.receipt());
        String expected = signer.governedUri(proof.receipt().object(), proof.receipt().mimeType());
        if (!expected.equals(proof.governedFileUri())) throw new AccessDeniedException("Stage FILE capability changed");
        return result(scope.source(), proof);
    }

    private StageImportManifest.CopyScope copyScope(PrepareStageImportRequest request,
            StageImportSourceHttp.Redemption response) {
        var source = response.source();
        var entry = new StageImportManifest.Source(source.relativePath(), source.immutableVersion(),
                source.etag(), source.sizeBytes());
        if (!request.source().scope().sourceSha256().equals(entry.sha256())
                || !storage.backendIdentitySha256().equals(response.backendSha256())
                || !request.source().scope().cleanupOnly()
                        && (!allowedMimeTypes.contains(source.mimeType()) || entry.sizeBytes() > maxBytes)) {
            throw new AccessDeniedException("Stage source differs from current immutable Worker policy");
        }
        return new StageImportManifest.CopyScope(request.source().scope().tenantId(), response.profile().name(),
                response.backendSha256(), entry);
    }

    private void multipartOpened(PrepareStageImportRequest request, ManagedBlobStorage.MultipartHandle handle) {
        var value = wire(handle);
        var acknowledged = coordinator.stage("multipart-opened",
                new StageImportSourceHttp.MultipartOpen(request.source(), value),
                StageImportSourceHttp.Multipart.class);
        if (!value.equals(acknowledged)) {
            throw new AccessDeniedException("Managed multipart handle changed");
        }
    }

    private void multipartResolved(PrepareStageImportRequest request,
            ManagedBlobStorage.MultipartResolution resolution) {
        var value = wire(resolution.handle());
        var acknowledged = coordinator.stage("multipart-resolved", new StageImportSourceHttp.MultipartResult(
                request.source(), value, resolution.disposition().name(), resolution.authoredVersion()),
                StageImportSourceHttp.Multipart.class);
        if (!value.equals(acknowledged)) {
            throw new AccessDeniedException("Managed multipart resolution changed");
        }
    }

    private static StageImportSourceHttp.Multipart wire(ManagedBlobStorage.MultipartHandle handle) {
        var object = handle.object();
        return new StageImportSourceHttp.Multipart(object.tenantScope(), object.checksum(),
                object.size(), handle.backendSha256(), handle.uploadId());
    }

    private static ManagedBlobStorage.MultipartHandle multipart(StageImportSourceHttp.Multipart value) {
        return new ManagedBlobStorage.MultipartHandle(new BlobObjectId(value.tenantScope(),
                value.contentSha256(), value.sizeBytes()), value.backendSha256(), value.uploadId());
    }

    private void record(PrepareStageImportRequest request, String action, StageImportSourceHttp.Receipt receipt) {
        var current = coordinator.stage(action, new StageImportSourceHttp.Record(request.source(), receipt),
                StageImportSourceHttp.Receipt.class);
        if (!receipt.equals(current)) throw new AccessDeniedException("Stage copy evidence changed");
    }

    private PreparedFileSource result(StageImportManifest.Source source, StageImportManifest.VerifiedCopy proof) {
        var object = proof.receipt().object();
        return PreparedFileSource.newBuilder().setSourceVersionId(source.immutableVersion())
                .setManagedObjectUri(storage.objectUri(object)).setContentSha256(object.checksum())
                .setContentSize(object.size()).setTenantScope(object.tenantScope())
                .setGovernedFileUri(proof.governedFileUri()).setMimeType(proof.receipt().mimeType()).build();
    }

    private static StageImportManifest.CopyReceipt receipt(StageImportSourceHttp.Receipt value) {
        return new StageImportManifest.CopyReceipt(value.sourceSha256(),
                new BlobObjectId(value.tenantScope(), value.contentSha256(), value.sizeBytes()),
                value.backendSha256(), value.mimeType());
    }

    private static StageImportSourceHttp.Receipt wire(StageImportManifest.CopyReceipt value, String uri) {
        return new StageImportSourceHttp.Receipt(value.sourceSha256(), value.object().tenantScope(),
                value.object().checksum(), value.object().size(), value.backendSha256(), value.mimeType(), uri);
    }

    private static StorageProfile profile(StageImportSourceHttp.Profile value) {
        return new StorageProfile(value.name(), value.type(), value.bucket(), value.prefix(), value.endpoint(),
                value.region(), Map.of(), Map.of("path-style-access", Boolean.toString(value.pathStyleAccess())));
    }

    @Override public void close() { signer.close(); }
}
