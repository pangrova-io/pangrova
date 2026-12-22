package org.pangrova.connector.paimon;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/** The original Worker attempt's own local drafts and direct SDK spill directory. */
final class PaimonCompactionScratch implements AutoCloseable {
    private final Path drafts;

    private PaimonCompactionScratch(Path drafts) { this.drafts = drafts; }

    static PaimonCompactionScratch open(Path base) throws IOException {
        return new PaimonCompactionScratch(Files.createTempDirectory(base, "compact-"));
    }

    Path drafts() { return drafts; }

    Path createSpill() throws IOException { return Files.createDirectory(drafts.resolve("spill")); }

    /** Call only after the SDK writer and its borrowed executor, FileIO and provider have joined. */
    @Override public void close() throws IOException {
        // Never recurse. An undrained SDK child or any other file must remain with the original Worker.
        Files.deleteIfExists(drafts.resolve("spill"));
        Files.deleteIfExists(drafts);
    }
}
