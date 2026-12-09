package org.pangrova.worker.copy;

import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner;
import org.pangrova.filesystem.api.blob.enums.ManagedMultipartDisposition;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.v2.PreparedFileSource;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Set;

/** Worker-only exact Stage source transfer using the shared source admission and managed backend. */
public final class StageImportSourceCommand implements CopyStageLeases.ManagedStageStager, AutoCloseable {
    private static final long MAX_S3_OBJECT_BYTES = 5L * 1024 * 1024 * 1024 * 1024;
    private final CopySourceReadClient coordinator;
    private final SourceObjectAccess sourceAccess;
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
        this.sourceAccess = Objects.requireNonNull(sourceClients).sourceAccess();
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
    public StagePreparationCapability capability() {
        return new StagePreparationCapability(StagePublicationMode.GOVERNED_CONTENT,
                storage.backendIdentitySha256(), maxBytes, allowedMimeTypes);
    }

    @Override
    public PreparedFileSource stage(PrepareStageImportRequest request, CopyPreparation budget) throws IOException {
        requireGovernedContent(request);
        budget.checkpoint();
        var source = coordinator.stage("redeem", request.source(), StageImportSourceHttp.Redemption.class);
        var admitted = StageSourceAdmission.resolve(request, source, sourceAccess,
                storage.backendIdentitySha256(), maxBytes, allowedMimeTypes);
        var scope = admitted.scope();
        for (var pending : source.pendingMultipart()) {
            budget.checkpoint();
            var handle = multipart(pending);
            if (source.prepared() == null
                    || !StageSourceAdmission.receipt(source.prepared()).object().equals(handle.object())
                    || !scope.backendSha256().equals(handle.backendSha256())) {
                throw new AccessDeniedException("Pending managed multipart differs from its exact source");
            }
            storage.abortMultipart(handle);
            multipartResolved(request, new ManagedBlobStorage.MultipartResolution(handle,
                    ManagedMultipartDisposition.ABORTED, null));
        }
        if (request.source().scope().cleanupOnly()) {
            throw new org.pangrova.worker.exception.CopyPreparationHaltedException(
                    org.pangrova.protocol.v2.ErrorClass.ERROR_CLASS_CANCELLED,
                    "Managed Stage cleanup-only preparation completed");
        }
        var location = admitted.location();
        try {
            var stager = new VersionedCopyStager(storage, stagingRoot, maxBytes);
            var verified = stager.stageManagedFile(
                    () -> sourceAccess.acquire(location.profile(), budget), location, scope,
                    source.prepared() == null ? null : StageSourceAdmission.receipt(source.prepared()),
                    source.source().mimeType(),
                    signer, new VersionedCopyStager.StageReceiptSink() {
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
        requireGovernedContent(request);
        var response = coordinator.stage("current", request.source(), StageImportSourceHttp.Redemption.class);
        var scope = StageSourceAdmission.resolve(request, response, sourceAccess,
                storage.backendIdentitySha256(), maxBytes, allowedMimeTypes).scope();
        var current = response.prepared();
        if (request.source().scope().cleanupOnly() || !response.pendingMultipart().isEmpty()
                || current == null || current.governedFileUri() == null) return null;
        var proof = new StageImportManifest.VerifiedCopy(
                StageSourceAdmission.receipt(current), current.governedFileUri());
        scope.requireReceipt(proof.receipt());
        String expected = signer.governedUri(proof.receipt().object(), proof.receipt().mimeType());
        if (!expected.equals(proof.governedFileUri())) throw new AccessDeniedException("Stage FILE capability changed");
        return result(scope.source(), proof);
    }

    private static void requireGovernedContent(PrepareStageImportRequest request) {
        if (request.source().scope().publicationMode() != StagePublicationMode.GOVERNED_CONTENT) {
            throw new AccessDeniedException("Stage governed-content publisher differs from issued mode");
        }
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

    private static StageImportSourceHttp.Receipt wire(StageImportManifest.CopyReceipt value, String uri) {
        return new StageImportSourceHttp.Receipt(value.sourceSha256(), value.object().tenantScope(),
                value.object().checksum(), value.object().size(), value.backendSha256(), value.mimeType(), uri);
    }

    @Override public void close() { signer.close(); }
}
