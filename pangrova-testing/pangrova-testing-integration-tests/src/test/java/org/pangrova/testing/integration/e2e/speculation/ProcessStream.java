package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.CdcWriteTranscript;
import org.pangrova.protocol.meta.v1.StreamCommitPage;
import org.pangrova.protocol.meta.v1.StreamCommitProgress;
import org.pangrova.protocol.meta.v1.StreamCommitReceipt;
import org.pangrova.protocol.meta.v1.StreamEnrollment;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** A bounded immutable cut of the live definition and its exact, descending commit history. */
record ProcessStream(UUID checkpoint, long epoch, boolean suspended, String table,
        Optional<StreamEnrollment> enrollment, Optional<StreamCommitProgress> progress,
        Optional<StreamCommitPage> history) {
    static Optional<ProcessStream> read(DataInputStream input) throws IOException {
        if (!input.readBoolean()) return Optional.empty();
        var id = UUID.fromString(input.readUTF());
        long epoch = input.readLong();
        boolean suspended = input.readBoolean();
        String table = input.readUTF() + "." + input.readUTF() + "." + input.readUTF();
        var enrollment = input.readBoolean() ? Optional.of(StreamEnrollment.parseDelimitedFrom(input))
                : Optional.<StreamEnrollment>empty();
        boolean committed = input.readBoolean();
        var progress = committed ? Optional.of(StreamCommitProgress.parseDelimitedFrom(input))
                : Optional.<StreamCommitProgress>empty();
        var page = committed ? Optional.of(StreamCommitPage.parseDelimitedFrom(input))
                : Optional.<StreamCommitPage>empty();
        return Optional.of(new ProcessStream(id, epoch, suspended, table, enrollment, progress, page));
    }

    StreamCommitReceipt latest() {
        var page = history.orElseThrow();
        var tip = page.getRows(0);
        var head = progress.orElseThrow();
        assertThat(tip.getApplied()).isEqualTo(head.getAppliedRevision());
        assertThat(tip.getFingerprint()).isEqualTo(head.getCommitFingerprint());
        assertThat(tip.getOrdinal()).isEqualTo(page.getTotal());
        return tip;
    }

    static String fingerprint(StreamCommitReceipt row) {
        return HexFormat.of().formatHex(row.getFingerprint().toByteArray());
    }

    CdcSourceCommitIdentity original(String stream, StreamCommitReceipt row) throws IOException {
        var publication = CdcWriteTranscript.decode(row.getTranscript().toByteArray(), fingerprint(row));
        assertThat(publication.streamId()).isEqualTo(stream);
        assertThat(publication.sourceEpoch()).isEqualTo("stream:" + checkpoint);
        assertThat(publication.fence().orElseThrow().maintenanceTerm()).isPositive();
        assertThat(publication.physicalSource()).isPresent();
        assertThat(row.getApplied()).isLessThanOrEqualTo(progress.orElseThrow().getAppliedRevision());
        return publication;
    }
}
