package org.pangrova.connector.paimon;

import org.apache.paimon.fs.ByteArraySeekableStream;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.List;
import java.util.Objects;

/** The only readable snapshot path of an accepted catalog publication. No mutable pointer is stored or consulted. */
final class PaimonCatalogSnapshotFile {
    private final Path snapshot;
    private final List<String> reserved;
    private final byte[] json;
    private final long committedAt;

    PaimonCatalogSnapshotFile(Path snapshot, Path directory, String root, byte[] json, long committedAt) {
        this.snapshot = Objects.requireNonNull(snapshot);
        if (json.length == 0 || json.length > PaimonCatalogProposal.MAX_WIRE_BYTES) {
            throw new IllegalArgumentException("Invalid bounded Paimon snapshot payload");
        }
        this.json = json.clone();
        this.committedAt = committedAt;
        reserved = List.of(directory.toString(), root + "/branch", root + "/tag", root + "/changelog");
    }

    boolean controls(Path path) {
        String value = path.toString();
        return reserved.stream().anyMatch(p -> value.equals(p) || value.startsWith(p + "/"));
    }

    long committedAt() { return committedAt; }

    long size(Path path) throws FileNotFoundException {
        requireSnapshot(path);
        return json.length;
    }

    SeekableInputStream open(Path path) throws FileNotFoundException {
        requireSnapshot(path);
        return new ByteArraySeekableStream(json) {
            @Override public void seek(long at) throws IOException {
                if (at < 0 || at > json.length) throw new IOException("Seek outside retained Paimon snapshot");
                super.seek(at); // SDK's byte-array implementation otherwise narrows long to int.
            }
        };
    }

    private void requireSnapshot(Path path) throws FileNotFoundException {
        if (!snapshot.equals(path)) throw new FileNotFoundException("Not the retained Paimon snapshot: " + path);
    }
}
