package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.rest.file.StageExactPublicationHttp;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.storage.ExactManagedPublicationCodec;
import org.pangrova.protocol.v2.PreparedFileSource;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/** Private exact Stage task producer using the same owner, budget and current typed source authority. */
@Internal
public final class StageExactImportSourceCommand implements CopyStageLeases.ManagedStageStager {
    private final CopySourceReadClient coordinator;
    private final SourceObjectAccess sourceAccess;
    private final ObjectLocation destination;
    private final Supplier<ObjectStoreAccessorProvider> destinationProviders;
    private final StageExactSourcePublisher publisher;
    private final long maxBytes;
    private final Set<String> allowedMimeTypes;

    /** Installs the qualified provider-neutral private Stage producer; both I/O owners join its existing budget. */
    public StageExactImportSourceCommand(CopySourceReadClient coordinator, SourceObjectAccess sourceAccess,
            ObjectLocation destination, Supplier<ObjectStoreAccessorProvider> destinationProviders,
            Path stagingRoot, long maxBytes, Duration maxStageWallTime, Set<String> allowedMimeTypes) {
        this.coordinator = Objects.requireNonNull(coordinator);
        this.sourceAccess = Objects.requireNonNull(sourceAccess);
        this.destination = Objects.requireNonNull(destination);
        this.destinationProviders = Objects.requireNonNull(destinationProviders);
        this.publisher = new StageExactSourcePublisher(stagingRoot, maxBytes, maxStageWallTime, allowedMimeTypes);
        this.maxBytes = maxBytes;
        this.allowedMimeTypes = Set.copyOf(allowedMimeTypes);
    }

    @Override
    public StagePreparationCapability capability() {
        return new StagePreparationCapability(StagePublicationMode.EXACT_VERSIONED,
                destination.revisionScopeSha256(), maxBytes, allowedMimeTypes);
    }

    @Override
    public PreparedFileSource stage(PrepareStageImportRequest request, CopyPreparation budget) throws IOException {
        requireMode(request);
        budget.checkpoint();
        var response = coordinator.stage("redeem", request.source(), StageImportSourceHttp.Redemption.class);
        var admitted = admit(request, response);
        var prepared = prepared(response, admitted.scope());
        var owner = Objects.requireNonNull(destinationProviders.get(), "Stage destination provider");
        try {
            budget.ownDestinationClient(owner);
        } catch (RuntimeException | Error failure) {
            try {
                owner.close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        try {
            var source = new StageExactSourcePublisher.Source(
                    () -> sourceAccess.acquire(admitted.location().profile(), budget), admitted.location(),
                    admitted.scope(), prepared, response.source().mimeType());
            var target = new StageExactSourcePublisher.Destination(() -> owner.accessor(destination.profile()),
                    destination, new RemoteStageExactSinglePublication(coordinator, request.source(), destination),
                    new RemoteStageExactMultipartPublication(coordinator, request.source()));
            var selected = publisher.publish(source, target, budget);
            return result(admitted.scope().source(), response.source().mimeType(), selected);
        } catch (IOException | RuntimeException | Error failure) {
            // The actual owner keeps any failed close; do not lose it or assert ioJoined.
            try {
                budget.cleanupResources();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    @Override
    public PreparedFileSource verify(PrepareStageImportRequest request) {
        requireMode(request);
        var response = coordinator.stage("current", request.source(), StageImportSourceHttp.Redemption.class);
        var admitted = admit(request, response);
        var content = prepared(response, admitted.scope());
        var state = coordinator.stage("exact/current-selection", request.source(),
                StageExactPublicationHttp.SelectionState.class);
        if (state.selected() == null) return null;
        var selected = StageExactPublicationWire.read(state.selected());
        if (content == null || !content.object().equals(selected.object())
                || !content.backendSha256().equals(selected.backendSha256())
                || !content.mimeType().equals(response.source().mimeType())) {
            throw new AccessDeniedException("Stage exact replay differs from current prepared content");
        }
        return result(admitted.scope().source(), response.source().mimeType(), selected);
    }

    private StageSourceAdmission.Admitted admit(PrepareStageImportRequest request,
            StageImportSourceHttp.Redemption response) {
        if (!response.pendingMultipart().isEmpty()
                || response.prepared() != null && response.prepared().governedFileUri() != null) {
            throw new AccessDeniedException("Stage exact task cannot consume a governed-content transfer receipt");
        }
        return StageSourceAdmission.resolve(request, response, sourceAccess, destination.revisionScopeSha256(),
                maxBytes, allowedMimeTypes);
    }

    private static StageImportManifest.CopyReceipt prepared(StageImportSourceHttp.Redemption response,
            StageImportManifest.CopyScope scope) {
        if (response.prepared() == null) return null;
        var content = StageSourceAdmission.receipt(response.prepared());
        scope.requireReceipt(content);
        return content;
    }

    private static void requireMode(PrepareStageImportRequest request) {
        if (request.source().scope().publicationMode() != StagePublicationMode.EXACT_VERSIONED
                || request.source().scope().cleanupOnly()) {
            throw new AccessDeniedException("Stage exact publisher differs from issued mode");
        }
    }

    private static PreparedFileSource result(StageImportManifest.Source source, String mime,
            StageExactPublication.Selection selected) {
        return PreparedFileSource.newBuilder().setSourceVersionId(source.immutableVersion())
                .setTenantScope(selected.object().tenantScope()).setContentSha256(selected.object().checksum())
                .setContentSize(selected.object().size()).setMimeType(mime)
                .setExactManagedPublication(ExactManagedPublicationCodec.encode(
                        selected.publicationId(), selected.revision())).build();
    }
}
