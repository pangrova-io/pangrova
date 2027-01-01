package org.pangrova.server.coordinator.http.endpoint.file;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.persistence.file.api.importing.ExactStagePreparation;
import org.pangrova.protocol.rest.file.StageExactPublicationHttp;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.copy.CopySourceWireLoggingPolicy;

import java.util.Objects;
import java.util.function.Function;

/**
 * Private normal active exact publication control channel. Registration requires separate provider,
 * end-to-end task and FILE reader qualification; it is not a public managed publication route.
 */
@Path("/v1/internal/stage-import-source/exact")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class StageExactPublicationResource {
    private final ExactStagePreparation store;
    private final Function<String, ExecutionAnchor> currentAnchor;

    public StageExactPublicationResource(ExactStagePreparation store,
            Function<String, ExecutionAnchor> currentAnchor) {
        CopySourceWireLoggingPolicy.requireSafeJettyLogging();
        this.store = Objects.requireNonNull(store);
        this.currentAnchor = Objects.requireNonNull(currentAnchor);
    }

    /** Retains the validated proposed target under the exact current issued task. */
    @POST
    @Path("/single/reserve")
    public StageExactPublicationHttp.SingleState reserve(StageExactPublicationHttp.Reserve command,
            @Context ContainerRequestContext context) {
        var receiver = single(command.task(), context);
        var state = receiver.reserveActive(StageExactPublicationWire.readSingle(command.candidate()));
        return new StageExactPublicationHttp.SingleState(StageExactPublicationWire.write(state.reservation()),
                state.completed().orElse(null));
    }

    /** Retains the original joined single PUT acknowledgement while the same task is active. */
    @POST
    @Path("/single/acknowledge")
    public StageExactPublicationHttp.Acknowledgement acknowledge(StageExactPublicationHttp.Acknowledge command,
            @Context ContainerRequestContext context) {
        var receiver = single(command.task(), context);
        var original = command.acknowledgement();
        receiver.acknowledgeActive(StageExactPublicationWire.readSingle(original.candidate()), original.revision());
        return original;
    }

    /** Selects only a verified exact revision of the same retained active original. */
    @POST
    @Path("/single/select")
    public StageExactPublicationHttp.Selected select(StageExactPublicationHttp.Select command,
            @Context ContainerRequestContext context) {
        var receiver = single(command.task(), context);
        var original = command.acknowledgement();
        return StageExactPublicationWire.write(receiver.selectActive(
                StageExactPublicationWire.readSingle(original.candidate()), original.revision(),
                command.verifiedSha256()));
    }

    /** Read-only prospective original multipart state; this does not acquire custody. */
    @POST
    @Path("/multipart/propose")
    public StageExactPublicationHttp.MultipartState propose(StageExactPublicationHttp.ProposeMultipart command,
            @Context ContainerRequestContext context) {
        var receiver = multipart(command.task(), context);
        return StageExactPublicationWire.write(receiver.proposeOpen(
                StageExactPublicationWire.read(command.content()), command.freshId()).state());
    }

    /** Admit only the same re-observed proposal after Worker provider preflight. */
    @POST
    @Path("/multipart/admit")
    public StageExactPublicationHttp.MultipartState admit(StageExactPublicationHttp.AdmitMultipart command,
            @Context ContainerRequestContext context) {
        var receiver = multipart(command.task(), context);
        return StageExactPublicationWire.write(receiver.admitOpen(new StageExactMultipartPublication.OpenProposal(
                StageExactPublicationWire.read(command.proposal()))));
    }

    /** Retain the actual original upload handle before the first part enters storage. */
    @POST
    @Path("/multipart/upload-acknowledge")
    public StageExactPublicationHttp.Upload acknowledgeUpload(StageExactPublicationHttp.AcknowledgeUpload command,
            @Context ContainerRequestContext context) {
        var receiver = multipart(command.task(), context);
        var original = command.upload();
        var reserved = StageExactPublicationWire.readMultipart(original.candidate());
        receiver.acknowledgeUploadActive(reserved, new ReservedMultipartUpload(reserved.target(), original.uploadId()));
        return original;
    }

    /** Issue the next exact untouched part window, once, before provider I/O. */
    @POST
    @Path("/multipart/part-issue")
    public StageExactPublicationHttp.PartWindow issuePart(StageExactPublicationHttp.IssuePart command,
            @Context ContainerRequestContext context) {
        var receiver = multipart(command.task(), context);
        receiver.issuePart(StageExactPublicationWire.readMultipart(command.candidate()),
                StageExactPublicationWire.read(command.part()));
        return command.part();
    }

    /** Retain the original part ACK in its exact issued byte window and original upload. */
    @POST
    @Path("/multipart/part-acknowledge")
    public StageExactPublicationHttp.PartEvidence acknowledgePart(StageExactPublicationHttp.AcknowledgePart command,
            @Context ContainerRequestContext context) {
        var receiver = multipart(command.task(), context);
        var original = command.original();
        var reserved = StageExactPublicationWire.readMultipart(original.upload().candidate());
        receiver.acknowledgePartActive(reserved, new ReservedMultipartUpload(reserved.target(),
                original.upload().uploadId()), StageExactPublicationWire.read(original.part()),
                StageExactPublicationWire.read(original.receipt()));
        return original;
    }

    /** Freeze the complete immutable original part set before any provider completion I/O. */
    @POST
    @Path("/multipart/completion-freeze")
    public StageExactPublicationHttp.Candidate freezeCompletion(StageExactPublicationHttp.FreezeCompletion command,
            @Context ContainerRequestContext context) {
        var receiver = multipart(command.task(), context);
        receiver.freezeCompletion(StageExactPublicationWire.readMultipart(command.candidate()));
        return command.candidate();
    }

    /** Read one bounded ordered page of the frozen original completion receipts. */
    @POST
    @Path("/multipart/completion-parts")
    public StageExactPublicationHttp.PartPage completionParts(StageExactPublicationHttp.CompletionParts command,
            @Context ContainerRequestContext context) {
        var receiver = multipart(command.task(), context);
        return StageExactPublicationWire.write(receiver.completionParts(
                StageExactPublicationWire.readMultipart(command.candidate()), command.afterPart(), command.maxItems()));
    }

    /** Retain only the actual original completion ACK of the exact admitted upload. */
    @POST
    @Path("/multipart/completion-acknowledge")
    public StageExactPublicationHttp.Completion acknowledgeCompletion(
            StageExactPublicationHttp.AcknowledgeCompletion command, @Context ContainerRequestContext context) {
        var receiver = multipart(command.task(), context);
        var original = command.original();
        var reserved = StageExactPublicationWire.readMultipart(original.acknowledgement().candidate());
        receiver.acknowledgeCompletionActive(reserved, new ReservedMultipartUpload(reserved.target(),
                original.uploadId()), original.acknowledgement().revision());
        return original;
    }

    /** Select the positively verified immutable version under current multipart custody. */
    @POST
    @Path("/multipart/select")
    public StageExactPublicationHttp.Selected selectMultipart(StageExactPublicationHttp.Select command,
            @Context ContainerRequestContext context) {
        var receiver = multipart(command.task(), context);
        var original = command.acknowledgement();
        return StageExactPublicationWire.write(receiver.selectActive(
                StageExactPublicationWire.readMultipart(original.candidate()), original.revision(),
                command.verifiedSha256()));
    }

    /** Read only the current attempt's verified retained winner; no provider I/O or authority revival. */
    @POST
    @Path("/current-selection")
    public StageExactPublicationHttp.SelectionState currentSelection(StageImportSourceHttp.Request task,
            @Context ContainerRequestContext context) {
        var active = activeTask(task, context);
        return new StageExactPublicationHttp.SelectionState(store.exactSelection(active.request(),
                active.identity(), active.anchor()).map(StageExactPublicationWire::write).orElse(null));
    }

    private record ActiveTask(StageImportAccess.Request request, UserIdentity identity, ExecutionAnchor anchor) {}

    private ActiveTask activeTask(StageImportSourceHttp.Request task, ContainerRequestContext context) {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        var request = StageImportSourceResource.request(task);
        return new ActiveTask(request, StageImportSourceResource.identity(task),
                currentAnchor.apply(request.attempt().executionId()));
    }

    private StageExactPublication.ActiveReceiver single(StageImportSourceHttp.Request task,
            ContainerRequestContext context) {
        var active = activeTask(task, context);
        return store.activeExactSingle(active.request(), active.identity(), active.anchor());
    }

    private StageExactMultipartPublication.ActiveReceiver multipart(StageImportSourceHttp.Request task,
            ContainerRequestContext context) {
        var active = activeTask(task, context);
        return store.activeExactMultipart(active.request(), active.identity(), active.anchor());
    }
}
