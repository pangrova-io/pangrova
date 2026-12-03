package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.protocol.rest.file.StageExactPublicationHttp;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;

import java.util.Objects;
import java.util.UUID;

/** Active typed multipart authority over the same bounded, authenticated private source-read channel. */
@Internal
public final class RemoteStageExactMultipartPublication implements StageExactMultipartPublication.Authority {
    private static final String ROUTE = "exact/multipart/";
    private final CopySourceReadClient client;
    private final StageImportSourceHttp.Request task;

    public RemoteStageExactMultipartPublication(CopySourceReadClient client, StageImportSourceHttp.Request task) {
        this.client = Objects.requireNonNull(client);
        this.task = Objects.requireNonNull(task);
    }

    @Override
    public StageExactMultipartPublication.OpenProposal proposeOpen(StageImportManifest.CopyReceipt content,
            UUID freshId) {
        var proposed = client.stage(ROUTE + "propose", new StageExactPublicationHttp.ProposeMultipart(task,
                StageExactPublicationWire.write(content), freshId), StageExactPublicationHttp.MultipartState.class);
        return new StageExactMultipartPublication.OpenProposal(StageExactPublicationWire.read(proposed));
    }

    @Override
    public StageExactMultipartPublication.State admitOpen(StageExactMultipartPublication.OpenProposal proposal) {
        var payload = StageExactPublicationWire.write(proposal.state());
        var admitted = client.stage(ROUTE + "admit", new StageExactPublicationHttp.AdmitMultipart(task, payload),
                StageExactPublicationHttp.MultipartState.class);
        requireEcho(payload, admitted);
        return StageExactPublicationWire.read(admitted);
    }

    @Override
    public void acknowledgeUpload(StageExactMultipartPublication.OriginalUpload original) {
        var payload = new StageExactPublicationHttp.Upload(StageExactPublicationWire.write(original.reservation()),
                original.upload().uploadId());
        requireEcho(payload, client.stage(ROUTE + "upload-acknowledge",
                new StageExactPublicationHttp.AcknowledgeUpload(task, payload),
                StageExactPublicationHttp.Upload.class));
    }

    @Override
    public void issuePart(StageExactPublication.Reservation reservation, StageExactMultipartPublication.Part part) {
        var window = StageExactPublicationWire.write(part);
        requireEcho(window, client.stage(ROUTE + "part-issue", new StageExactPublicationHttp.IssuePart(task,
                StageExactPublicationWire.write(reservation), window), StageExactPublicationHttp.PartWindow.class));
    }

    @Override
    public void acknowledgePart(StageExactMultipartPublication.OriginalPart original) {
        var upload = new StageExactPublicationHttp.Upload(StageExactPublicationWire.write(original.reservation()),
                original.upload().uploadId());
        var payload = new StageExactPublicationHttp.PartEvidence(upload,
                StageExactPublicationWire.write(original.part()),
                StageExactPublicationWire.write(original.receipt()));
        requireEcho(payload, client.stage(ROUTE + "part-acknowledge",
                new StageExactPublicationHttp.AcknowledgePart(task, payload),
                StageExactPublicationHttp.PartEvidence.class));
    }

    @Override
    public void freezeCompletion(StageExactPublication.Reservation reservation) {
        var payload = StageExactPublicationWire.write(reservation);
        requireEcho(payload, client.stage(ROUTE + "completion-freeze",
                new StageExactPublicationHttp.FreezeCompletion(task, payload),
                StageExactPublicationHttp.Candidate.class));
    }

    @Override
    public StageExactMultipartPublication.PartPage completionParts(StageExactPublication.Reservation reservation,
            int afterPart, int maxItems) {
        var page = client.stage(ROUTE + "completion-parts", new StageExactPublicationHttp.CompletionParts(task,
                StageExactPublicationWire.write(reservation), afterPart, maxItems),
                StageExactPublicationHttp.PartPage.class);
        return StageExactPublicationWire.read(page);
    }

    @Override
    public void acknowledgeCompletion(StageExactMultipartPublication.OriginalCompletion original) {
        var payload = new StageExactPublicationHttp.Completion(
                StageExactPublicationWire.write(original.acknowledgement()), original.upload().uploadId());
        requireEcho(payload, client.stage(ROUTE + "completion-acknowledge",
                new StageExactPublicationHttp.AcknowledgeCompletion(task, payload),
                StageExactPublicationHttp.Completion.class));
    }

    @Override
    public StageExactPublication.Selection select(StageExactPublication.VerifiedReadback verification) {
        var chosen = client.stage(ROUTE + "select", new StageExactPublicationHttp.Select(task,
                StageExactPublicationWire.write(verification.acknowledged()), verification.sha256()),
                StageExactPublicationHttp.Selected.class);
        return StageExactPublicationWire.read(chosen);
    }

    // A failed or uncertain active ACK never opens a stale or late remote continuation.
    private static void requireEcho(Object expected, Object actual) {
        if (!expected.equals(actual)) {
            throw new IllegalStateException("Stage multipart channel changed original evidence");
        }
    }
}
