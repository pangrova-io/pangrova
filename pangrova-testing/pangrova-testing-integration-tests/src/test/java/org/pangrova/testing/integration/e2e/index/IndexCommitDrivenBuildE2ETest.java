package org.pangrova.testing.integration.e2e.index;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.e2e.speculation.IndependentIndexCommitScope;

import java.nio.file.Path;

/** Original commit-driven build scenarios on the same independent SQL, Meta and physical source authority. */
@DisplayName("Index Commit-Driven Build E2E")
class IndexCommitDrivenBuildE2ETest {
    @Nested @DisplayName("Basic Incremental Build")
    class BasicIncrementalBuild {
        @Test @DisplayName("INSERT after CREATE INDEX triggers incremental build")
        void insertTriggersIncrementalBuild(@TempDir Path scratch) throws Exception {
            IndependentIndexCommitScope.verify(false, scratch);
        }
    }
    @Nested @DisplayName("Multiple Rapid Inserts")
    class MultipleRapidInserts {
        @Test @DisplayName("Multiple rapid inserts all get indexed eventually")
        void multipleInsertsAllIndexed(@TempDir Path scratch) throws Exception {
            IndependentIndexCommitScope.verify(true, scratch);
        }
    }
}
