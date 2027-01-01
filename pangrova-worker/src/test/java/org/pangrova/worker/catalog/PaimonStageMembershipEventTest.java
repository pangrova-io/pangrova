package org.pangrova.worker.catalog;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.enums.PaimonStageOperation;

import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonStageMembershipEventTest {
    @Test void diagnosticsAreOffByDefaultAndContainNoObjectOrCredential(@TempDir Path directory) throws Exception {
        var attempt = UUID.randomUUID();
        var locator = new CompactionStageLocator(UUID.randomUUID(), UUID.randomUUID(), 1, 0, 0, attempt, "1".repeat(64));
        try (var recording = new Recording()) {
            recording.start();
            PaimonStageMembershipEvent.observed(locator, PaimonStageOperation.MEMBERS);
            recording.stop();
            var file = directory.resolve("off.jfr");recording.dump(file);
            assertThat(RecordingFile.readAllEvents(file)).noneMatch(e -> e.getEventType().getName().equals("org.pangrova.PaimonStageMembership"));
        }
        try (var recording = new Recording()) {
            recording.enable("org.pangrova.PaimonStageMembership").withoutStackTrace();
            recording.start();
            PaimonStageMembershipEvent.observed(locator, PaimonStageOperation.MEMBERS);
            PaimonStageMembershipEvent.observed(locator, PaimonStageOperation.MEMBER);
            recording.stop();
            var file = directory.resolve("on.jfr");recording.dump(file);
            var events = RecordingFile.readAllEvents(file).stream().filter(e -> e.getEventType().getName().equals(
                    "org.pangrova.PaimonStageMembership")).toList();
            assertThat(events).hasSize(2);
            assertThat(events.stream().map(e -> e.getString("operation")).toList()).containsExactly("MEMBERS","MEMBER");
            for (var event : events) {
                assertThat(event.getString("attempt")).isEqualTo(attempt.toString());
                assertThat(event.getStackTrace()).isNull();
                assertThat(event.getFields().stream().map(jdk.jfr.ValueDescriptor::getName).filter(n ->
                        !List.of("startTime","duration","eventThread","stackTrace").contains(n)).toList())
                        .containsExactlyInAnyOrder("attempt", "operation");
            }
        }
    }
}
