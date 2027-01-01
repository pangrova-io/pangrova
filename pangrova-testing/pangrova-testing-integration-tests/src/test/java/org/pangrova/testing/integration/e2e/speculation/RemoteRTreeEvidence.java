package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Narrow observation; never a writer or a substitute for replacing and reading the original versions. */
record RemoteRTreeEvidence(UUID index, int generation, long epoch, List<File> files) {
    record File(
            String data, String artifact, long rows, ExactObjectRevision original, String sha256) {}

    static Optional<RemoteRTreeEvidence> read(DataInputStream input) throws IOException {
        return input.readBoolean() ? Optional.of(readPresent(input)) : Optional.empty();
    }

    static RemoteRTreeEvidence readPresent(DataInputStream input) throws IOException {
        var id = UUID.fromString(input.readUTF());
        var generation = input.readInt();
        var epoch = input.readLong();
        var count = input.readInt();
        if (generation < 0 || epoch <= 0 || count < 0 || count > 4096)
            throw new IOException("Invalid index generation");
        var files = new ArrayList<File>(count);
        for (int i = 0; i < count; i++) {
            var data = input.readUTF();
            var artifact = input.readUTF();
            var rows = input.readLong();
            var ref =
                    new ExactObjectRevision(
                            StorageType.valueOf(input.readUTF()),
                            input.readUTF(),
                            input.readUTF(),
                            input.readUTF(),
                            input.readLong());
            var sha = input.readUTF();
            if (rows < 0
                    || !ref.matchesLocation(artifact, ref.sizeBytes())
                    || !sha.matches("[0-9a-f]{64}"))
                throw new IOException("Changed index original");
            files.add(new File(data, artifact, rows, ref, sha));
        }
        return new RemoteRTreeEvidence(id, generation, epoch, List.copyOf(files));
    }
}
