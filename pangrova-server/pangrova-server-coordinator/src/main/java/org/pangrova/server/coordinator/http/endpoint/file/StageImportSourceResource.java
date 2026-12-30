package org.pangrova.server.coordinator.http.endpoint.file;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.file.importing.StageImportCurrentAuthority;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.enums.ManagedMultipartDisposition;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.copy.CopySourceWireLoggingPolicy;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static org.pangrova.persistence.file.api.importing.ExactStagePreparation.preparationOwner;

/** Worker-only nonce-bound Stage preparation; media never transits this resource. */
@Path("/v1/internal/stage-import-source")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class StageImportSourceResource {
    private final StageImportPublication store;
    private final StageImportCurrentAuthority authority;
    private final Function<String, ExecutionAnchor> currentAnchor;
    private final FileSpaceAuthority metaAuthority;
    private final Tickets tickets;

    /** Handles the single-use grant separately from publication evidence. */
    public interface Tickets {
        void redeem(StageImportAccess.Request request, UserIdentity actor, ExecutionAnchor anchor);

        StageImportStore.State current(StageImportAccess.Request request, UserIdentity actor, ExecutionAnchor anchor);

        StageImportManifest.CopyReceipt prepare(StageImportAccess.Request request,
                StageImportManifest.CopyReceipt receipt, UserIdentity actor, ExecutionAnchor anchor);

        StageImportManifest.VerifiedCopy verify(StageImportAccess.Request request,
                StageImportManifest.VerifiedCopy proof, UserIdentity actor, ExecutionAnchor anchor);
    }

    /** Binds the private control surface to the shared durable Stage authority. */
    public StageImportSourceResource(StageImportStore store, StageImportCurrentAuthority authority,
            Function<String, ExecutionAnchor> currentAnchor) {
        this(store, authority, currentAnchor, new Tickets() {
            @Override
            public void redeem(StageImportAccess.Request request, UserIdentity actor, ExecutionAnchor anchor) {
                store.redeem(request, actor, anchor);
            }

            @Override
            public StageImportStore.State current(StageImportAccess.Request request, UserIdentity actor,
                    ExecutionAnchor anchor) {
                return store.current(request, actor, anchor);
            }

            @Override
            public StageImportManifest.CopyReceipt prepare(StageImportAccess.Request request,
                    StageImportManifest.CopyReceipt receipt, UserIdentity actor, ExecutionAnchor anchor) {
                return store.prepare(request, receipt, actor, anchor);
            }

            @Override
            public StageImportManifest.VerifiedCopy verify(StageImportAccess.Request request,
                    StageImportManifest.VerifiedCopy proof, UserIdentity actor, ExecutionAnchor anchor) {
                return store.verify(request, proof, actor, anchor);
            }
        });
    }

    /** Uses the same durable ticket authority as the selected preparation dispatcher. */
    public StageImportSourceResource(StageImportPublication store, StageImportCurrentAuthority authority,
            Function<String, ExecutionAnchor> currentAnchor, Tickets tickets) {
        this.tickets = Objects.requireNonNull(tickets);
        CopySourceWireLoggingPolicy.requireSafeJettyLogging();
        this.store = Objects.requireNonNull(store);
        this.authority = Objects.requireNonNull(authority);
        this.currentAnchor = Objects.requireNonNull(currentAnchor);
        this.metaAuthority = authority.subjects();
    }

    /** Validate both routes together before registration. A private exact host can omit client access. */
    public void requireClientBinding(StageImportsResource client) {
        if (client == null) {
            if (authority.publicationMode() != org.pangrova.common.enums.StagePublicationMode.EXACT_VERSIONED) {
                throw new IllegalArgumentException("Governed Stage imports require the client lifecycle");
            }
        } else if (!client.service().usesSource(store, authority)
                || client.metaAuthority().orElse(null) != metaAuthority) {
            throw new IllegalArgumentException("Stage client and Worker routes require the same publication authority");
        }
    }

    /** The companion endpoint shares this exact store and live execution anchor, never a public route. */
    public Optional<StageExactPublicationResource> exactPublication() {
        return authority.publicationMode() == org.pangrova.common.enums.StagePublicationMode.EXACT_VERSIONED
                ? Optional.of(new StageExactPublicationResource(preparationOwner(store), currentAnchor))
                : Optional.empty();
    }

    /** Redeems one exact private ticket for its admitted Worker. */
    @POST
    @Path("/redeem")
    public StageImportSourceHttp.Redemption redeem(StageImportSourceHttp.Request source,
            @Context ContainerRequestContext context) {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        var request = request(source);
        var identity = identity(source);
        var anchor = currentAnchor.apply(request.attempt().executionId());
        return metaAuthority.read(() -> {
            tickets.redeem(request, identity, anchor);
            return redemption(tickets.current(request, identity, anchor),
                    source.scope().sourceSha256(), identity, anchor);
        });
    }

    /** Rechecks the same redeemed Worker authority. */
    @POST
    @Path("/current")
    public StageImportSourceHttp.Redemption current(StageImportSourceHttp.Request source,
            @Context ContainerRequestContext context) {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        var request = request(source);
        var identity = identity(source);
        var anchor = currentAnchor.apply(request.attempt().executionId());
        return metaAuthority.read(() -> redemption(tickets.current(request, identity, anchor),
                source.scope().sourceSha256(), identity, anchor));
    }

    /** Retains the exact content identity before publication. */
    @POST
    @Path("/prepare")
    public StageImportSourceHttp.Receipt prepare(StageImportSourceHttp.Record command,
            @Context ContainerRequestContext context) {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        var request = request(command.request());
        var receipt = tickets.prepare(request, receipt(command.receipt()), identity(command.request()),
                currentAnchor.apply(request.attempt().executionId()));
        return wire(receipt, null);
    }

    /** Acknowledges actual managed readback evidence. */
    @POST
    @Path("/verify")
    public StageImportSourceHttp.Receipt verify(StageImportSourceHttp.Record command,
            @Context ContainerRequestContext context) {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        var request = request(command.request());
        var verified = tickets.verify(request, new StageImportManifest.VerifiedCopy(
                receipt(command.receipt()), command.receipt().governedFileUri()), identity(command.request()),
                currentAnchor.apply(request.attempt().executionId()));
        return wire(verified.receipt(), verified.governedFileUri());
    }

    /** Retains the exact provider upload handle before parts are sent. */
    @POST
    @Path("/multipart-opened")
    public StageImportSourceHttp.Multipart multipartOpened(StageImportSourceHttp.MultipartOpen command,
            @Context ContainerRequestContext context) {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        var request = request(command.request());
        var handle = multipart(command.transfer());
        store.openMultipart(request, handle, identity(command.request()),
                currentAnchor.apply(request.attempt().executionId()));
        return command.transfer();
    }

    /** Records only the exact provider transfer resolution. */
    @POST
    @Path("/multipart-resolved")
    public StageImportSourceHttp.Multipart multipartResolved(StageImportSourceHttp.MultipartResult command,
            @Context ContainerRequestContext context) {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        var request = request(command.request());
        var resolution = new ManagedBlobStorage.MultipartResolution(multipart(command.transfer()),
                ManagedMultipartDisposition.valueOf(command.disposition()), command.authoredVersion());
        store.resolveMultipart(request, resolution, identity(command.request()),
                currentAnchor.apply(request.attempt().executionId()));
        return command.transfer();
    }

    private static ManagedBlobStorage.MultipartHandle multipart(StageImportSourceHttp.Multipart value) {
        return new ManagedBlobStorage.MultipartHandle(new BlobObjectId(value.tenantScope(),
                value.contentSha256(), value.sizeBytes()), value.backendSha256(), value.uploadId());
    }

    private static StageImportSourceHttp.Multipart wire(ManagedBlobStorage.MultipartHandle handle) {
        return new StageImportSourceHttp.Multipart(handle.object().tenantScope(), handle.object().checksum(),
                handle.object().size(), handle.backendSha256(), handle.uploadId());
    }

    private StageImportSourceHttp.Redemption redemption(StageImportStore.State state, String sourceSha,
            UserIdentity identity, org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {
        var manifest = state.manifest();
        var entry = manifest.requireSource(sourceSha);
        var resolved = authority.resolveStage(manifest, identity);
        var revision = resolved.profile();
        var source = wireSource(authority.sourceLocation(resolved, entry), entry);
        var prepared = state.prepared().stream()
                .filter(value -> Sha256Digests.equalSha256(value.sourceSha256(), sourceSha))
                .findFirst().map(value -> wire(value, state.verified().stream()
                        .filter(verified -> verified.receipt().equals(value)).findFirst()
                        .map(StageImportManifest.VerifiedCopy::governedFileUri).orElse(null))).orElse(null);
        return new StageImportSourceHttp.Redemption(wireProfile(revision), source, manifest.backendSha256(), prepared,
                store.pendingMultipart(manifest.importId(), manifest.sha256(), identity, anchor).stream()
                        .filter(value -> Sha256Digests.equalSha256(value.sourceSha256(), sourceSha))
                        .map(value -> wire(value.handle())).toList());
    }

    static StageImportSourceHttp.Profile wireProfile(StorageProfileRevision revision) {
        var profile = revision.profile();
        return new StageImportSourceHttp.Profile(profile.name(), profile.type(), profile.bucket(), profile.prefix(),
                profile.endpoint(), profile.region(), profile.addressingMode(), revision.incarnationId(),
                revision.revision());
    }

    static StageImportSourceHttp.Source wireSource(ObjectLocation location, StageImportManifest.Source entry) {
        location.key(entry.relativePath());
        return new StageImportSourceHttp.Source(location.baseKey(), entry.relativePath(), entry.immutableVersion(),
                entry.etag(), entry.sizeBytes(), StageImportManifest.mimeType(entry.relativePath()));
    }

    static UserIdentity identity(StageImportSourceHttp.Request request) {
        return new UserIdentity(request.scope().principal(), Set.of(),
                Map.of("tenant_id", request.scope().tenantId()), Instant.EPOCH);
    }

    static StageImportAccess.Request request(StageImportSourceHttp.Request value) {
        Objects.requireNonNull(value);
        var scope = value.scope();
        return new StageImportAccess.Request(scope.importId(), scope.manifestSha256(), scope.sourceSha256(),
                new StageImportAccess.Attempt(scope.executionId(), scope.taskId(), scope.workerId(),
                        scope.workerAdmissionDomain(), scope.workerIncarnation(), scope.ownerId(),
                        scope.ownerIncarnation(), scope.ownerFencingToken(), scope.controlEpoch(),
                        scope.deadlineEpochMs(), value.admissionSha256(), scope.publicationMode(), scope.cleanupOnly()),
                new StageImportAccess.Ticket(value.nonce()));
    }

    private static StageImportManifest.CopyReceipt receipt(StageImportSourceHttp.Receipt value) {
        return new StageImportManifest.CopyReceipt(value.sourceSha256(), new BlobObjectId(
                value.tenantScope(), value.contentSha256(), value.sizeBytes()),
                value.backendSha256(), value.mimeType());
    }

    private static StageImportSourceHttp.Receipt wire(StageImportManifest.CopyReceipt value, String uri) {
        var object = value.object();
        return new StageImportSourceHttp.Receipt(value.sourceSha256(), object.tenantScope(), object.checksum(),
                object.size(), value.backendSha256(), value.mimeType(), uri);
    }
}
