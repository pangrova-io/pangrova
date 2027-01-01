package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.CompactionPageClient.Page;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaCompactionPagesTest {
    private static final UUID TABLE = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private static final UUID RUN = UUID.fromString("33333333-3333-3333-3333-333333333333");
    private static final UUID ATTEMPT = UUID.fromString("44444444-4444-4444-4444-444444444444");

    private static CompactionPlanPage original(String format, String version, String token, String input) {
        var plan = new CompactionPlan(new ConnectorMaintenanceRun(TABLE, RUN, "leader:" + RUN, 7, version),
                new TableIdentity(format, "file-id", "file:///warehouse/events", "schema"),
                TableVersionToken.of(format, version), "12".repeat(32),
                new CompactionPlan.Budget(2, 1024, 4, 1024, 128, 4, 2048));
        var cursor = new CompactionPlanPage.Cursor(plan, 5, Optional.of(token));
        var group = new CompactionPlan.Group(5, new CompactionPlan.Scope("13".repeat(32), "14".repeat(32),
                OptionalInt.empty()), Sha256Digests.sha256Hex(input), input, 1, 500, 64);
        return new CompactionPlanPage(cursor, List.of(group), Optional.empty());
    }

    private static Page retained(CompactionPlanPage page) {
        var cursor = page.cursor();
        var object = new ObjectRef(new ExactObjectRevision(StorageType.S3, "15".repeat(32), "key", "v1", 123),
                Sha256Digests.sha256Hex(CompactionPlanPageCodec.toJson(page)));
        return new Page(MetaCompactionPages.key(cursor), cursor.plan().identity().admissionSha256(),
                MetaCompactionPages.position(cursor), Optional.empty(), List.of(ATTEMPT),
                List.of(page.groups().get(0).inputInventorySha256()), object, Optional.empty());
    }

    @Test
    void onlyTheExactOriginalReopensAnAttempt() {
        for (var format : List.of("iceberg", "paimon")) {
            var page = original(format, "v1", "next", "files");
            var row = retained(page);
            var recovered = MetaCompactionPages.issued(
                    CompactionPlanPageCodec.fromJson(CompactionPlanPageCodec.toJson(page)), row);
            assertThat(recovered.page()).isEqualTo(page);
            assertThat(recovered.attempts()).singleElement()
                    .satisfies(attempt -> assertThat(attempt.attemptId()).isEqualTo(ATTEMPT));
            for (var foreign : List.of(original(format, "v2", "next", "files"),
                    original(format, "v1", "another", "files"), original(format, "v1", "next", "other"))) {
                assertThatThrownBy(() -> MetaCompactionPages.issued(foreign, row))
                        .isInstanceOf(IllegalStateException.class);
            }
        }
        var row = retained(original("iceberg", "v1", "next", "files"));
        assertThatThrownBy(() -> MetaCompactionPages.issued(original("paimon", "v1", "next", "files"), row))
                .isInstanceOf(IllegalStateException.class);
    }
}
