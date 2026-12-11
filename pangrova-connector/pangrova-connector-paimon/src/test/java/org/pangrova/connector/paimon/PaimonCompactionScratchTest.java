package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonCompactionScratchTest {
    @TempDir Path base;

    @Test
    void eachWorkerUsesTheDirectPrivateSpillAndLeavesPeersUntouched() throws Exception {
        try (var first = PaimonCompactionScratch.open(base); var second = PaimonCompactionScratch.open(base)) {
            var firstSpill = first.createSpill();
            var secondSpill = second.createSpill();
            assertThat(firstSpill).isNotEqualTo(secondSpill);
            assertThat(firstSpill.getParent()).isEqualTo(first.drafts());
            var sdkOwned = Files.createDirectory(firstSpill.resolve("paimon-io-owned"));
            var physical = Files.writeString(sdkOwned.resolve("channel"), "completed data");
            Files.delete(physical);
            Files.delete(sdkOwned);
            first.close();
            assertThat(first.drafts()).doesNotExist();
            assertThat(secondSpill).isDirectory();
        }
    }

    @Test
    void incompleteSdkDrainDoesNotRemoveAnyRemainingFileAndMayRetryAfterJoin() throws Exception {
        var local = PaimonCompactionScratch.open(base);
        var sdkOwned = Files.createDirectory(local.createSpill().resolve("paimon-io-owned"));
        var physical = Files.writeString(sdkOwned.resolve("channel"), "borrowed data");
        assertThatThrownBy(local::close).isInstanceOf(DirectoryNotEmptyException.class);
        assertThat(physical).hasContent("borrowed data");
        Files.delete(physical);
        Files.delete(sdkOwned);
        local.close();
        local.close();
        assertThat(local.drafts()).doesNotExist();
    }
}
