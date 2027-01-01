package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.testing.integration.e2e.speculation.IndependentPaimonFixedSequenceE2ETest;

import java.nio.file.Path;

/** Original F15 entry: same 2×2 inventory and SDK row/version assertions, now behind real Meta and Worker fences. */
@Isolated
class PaimonFixedSequencePersistenceIntegrationTest {
    @TempDir Path directory;

    @Test
    @Timeout(180)
    void sameScopeGroupsRecoverActualReceiptsWithoutRestaging() throws Exception {
        IndependentPaimonFixedSequenceE2ETest.successorPublishesTwoSealedNonemptyPagesWithoutRestaging(directory);
    }
}
