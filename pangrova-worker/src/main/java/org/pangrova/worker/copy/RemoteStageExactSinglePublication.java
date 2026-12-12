package org.pangrova.worker.copy;

import org.pangrova.file.api.importing.enums.StageTransferKind;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.rest.file.StageExactPublicationHttp;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;

import java.util.Objects;

/** Normal active publication over the existing bounded, authenticated private source-read channel. */
@Internal
public final class RemoteStageExactSinglePublication implements StageExactPublication.Authority {
    private final CopySourceReadClient client;
    private final StageImportSourceHttp.Request task;
    private final ObjectLocation destination;

    public RemoteStageExactSinglePublication(CopySourceReadClient client, StageImportSourceHttp.Request task,
            ObjectLocation destination) {
        this.client = Objects.requireNonNull(client);
        this.task = Objects.requireNonNull(task);
        this.destination = Objects.requireNonNull(destination);
    }

    @Override
    public StageExactPublication.Reservation reserve(StageExactPublication.ReservationCandidate candidate) {
        var expected = candidate.requireRoute(destination);
        var payload = StageExactPublicationWire.write(candidate);
        var admitted = client.stage("exact/single/reserve", new StageExactPublicationHttp.Reserve(task, payload),
                StageExactPublicationHttp.Candidate.class);
        if (!payload.equals(admitted)) {
            throw new IllegalStateException("Stage exact single channel returned a different reservation");
        }
        return expected;
    }

    @Override
    public void acknowledge(StageExactPublication.OriginalAcknowledgement acknowledgement) {
        if (acknowledgement.reservation().transferKind() != StageTransferKind.SINGLE) {
            throw new IllegalArgumentException("Stage exact single channel cannot carry a multipart receipt");
        }
        var payload = StageExactPublicationWire.write(acknowledgement);
        var retained = client.stage("exact/single/acknowledge",
                new StageExactPublicationHttp.Acknowledge(task, payload),
                StageExactPublicationHttp.Acknowledgement.class);
        if (!payload.equals(retained)) {
            throw new IllegalStateException("Stage exact single channel returned a different original receipt");
        }
    }

    @Override
    public StageExactPublication.Selection select(StageExactPublication.VerifiedReadback verification) {
        var chosen = client.stage("exact/single/select",
                new StageExactPublicationHttp.Select(task, StageExactPublicationWire.write(verification.acknowledged()),
                        verification.sha256()),
                StageExactPublicationHttp.Selected.class);
        return StageExactPublicationWire.read(chosen);
    }

    // No remote retainLate operation. A lost active response remains held until an independently
    // qualified joined-task evidence contract can retain it without reviving the execution owner.
}
