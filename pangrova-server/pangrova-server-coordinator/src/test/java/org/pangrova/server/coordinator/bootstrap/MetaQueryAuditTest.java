package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.ColumnDerivationKind;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.api.lineage.QueryLineageMetadata.Column;
import org.pangrova.query.api.lineage.QueryLineageMetadata.Dataset;
import org.pangrova.query.api.lineage.QueryLineageMetadata.SourceColumn;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.profiling.OperatorStatsSource.Attempt;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaQueryAuditTest {
    private static final Owner SUBJECT = new Owner("private-tenant", "private-user");
    private static final String ID = "private-id";
    private static final String SQL = "SELECT id FROM orders";

    @Test
    void privateEvidenceBindsBothRolesAndSnapshotsWithoutDuplicatingTheVerifiedIdentity() throws Exception {
        var snapshot = new SourceSnapshot("iceberg", "3918");
        var orders = new Dataset("lake", "orders", List.of(), snapshot);
        var column = new Column("id", List.of(new SourceColumn("lake", "orders", "id")), ColumnDerivationKind.DIRECT);
        var output = new Dataset("lake", "order_ids", List.of(column), null);
        var datasets = new QueryLineageMetadata(List.of(orders), List.of(output));
        var start = new QueryLineageFact("lake", ID, LineageEventType.START, 20, SQL, null,
                QueryLineageMetadata.empty());
        var end = new QueryLineageFact("lake", ID, LineageEventType.COMPLETE, 35, null, null, datasets);
        var event = new QueryStateEvent(JournalEventContext.create(35, "process"), ID, null, null, "FINISHED", end);
        var row = QueryAuditRecord.terminal(ID, SUBJECT.principal(), SQL, SUBJECT.tenant(), 4, 0L, 15,
                Instant.ofEpochMilli(35), true).withNativeTelemetry(1, 3L, null);
        var evidence = MetaQueryAudit.capture(row, SUBJECT, start, event);
        var bytes = evidence.encode(MetaQueryReceiptFrame.MAX_BYTES).orElseThrow();
        assertThat(new String(bytes, StandardCharsets.UTF_8)).doesNotContain(
                SUBJECT.tenant(), SUBJECT.principal(), ID, "process");
        var decoded = MetaQueryAudit.decode(bytes);
        assertThat(decoded.record(ID, SUBJECT, true)).isEqualTo(row);
        assertThat(decoded.lineage().datasets()).isEqualTo(datasets);
        var terminal = decoded.terminalLineage(ID, SUBJECT, org.pangrova.query.api.enums.QueryState.FINISHED)
                .orElseThrow();
        assertThat(terminal.owner().tenantId()).isEqualTo(SUBJECT.tenant());
        assertThat(terminal.owner().principal()).isEqualTo(SUBJECT.principal());
        assertThat(terminal.fact()).isEqualTo(end);
        assertThatThrownBy(() -> decoded.terminalLineage(ID, SUBJECT, org.pangrova.query.api.enums.QueryState.QUEUED))
                .isInstanceOf(IllegalStateException.class);
        assertThat(decoded.encode(bytes.length).orElseThrow()).isEqualTo(bytes);
        assertThat(decoded.encode(bytes.length - 1)).isEmpty();
        assertThatThrownBy(() -> MetaQueryAudit.capture(row, new Owner("other", SUBJECT.principal()), start, event))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> MetaQueryAudit.capture(row, new Owner(SUBJECT.tenant(), "other"), start, event))
                .isInstanceOf(IllegalStateException.class);
        var privateOnly = MetaQueryAudit.capture(row, SUBJECT, null, event);
        assertThat(privateOnly.lineage().started()).isNull();
        assertThat(privateOnly.lineage().datasets()).isEqualTo(datasets);
        assertThatThrownBy(() -> MetaQueryAudit.capture(row, SUBJECT, end, event))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void canonicalPayloadRejectsExtraFieldsDuplicateKeysAndNegativeMeasurements() {
        var evidence = new MetaQueryAudit(SQL, 2, 1L, 0L, 0L, null, 78, Instant.ofEpochMilli(900), null);
        var original = new String(evidence.encode(1000).orElseThrow(), StandardCharsets.UTF_8);
        for (var malformed : List.of(original + "{}", original.replaceFirst("\\{", "{\"userId\":\"intruder\","),
                original.replaceFirst("\\{", "{\"stageCount\":2,"),
                original.replace("\"stageCount\":2", "\"stageCount\":-1"),
                original.replace("\"stageCount\":2", "\"stageCount\":null"))) {
            assertThatThrownBy(() -> MetaQueryAudit.decode(malformed.getBytes(StandardCharsets.UTF_8)))
                    .isInstanceOf(IOException.class);
        }
        var huge = new MetaQueryAudit("界".repeat(MetaQueryReceiptFrame.MAX_BYTES),
                0, null, null, null, null, 0, Instant.EPOCH, null);
        assertThat(huge.encode(MetaQueryReceiptFrame.MAX_BYTES)).isEmpty();
    }

    @Test
    void laterAttemptReportsCannotChangeTheCommittedObservation() {
        var state = new QueryStateMachine(false, SUBJECT.principal());
        state.setTenantId(SUBJECT.tenant());
        state.bindSql(SQL);
        state.toFinisher().run();
        var measured = new Attempt(2, 1, 4, 0, "task-1", "worker-1",
                "FINISHED", 7, 3L, 2L, 1L, List.of(), null, null, null);
        var first = state.freezeTerminalAudit(ID, id -> List.of(measured));
        assertThat(first.nativeCpuTimeMs()).isEqualTo(2);
        assertThat(first.nativeAttemptCount()).isEqualTo(1);
        assertThat(first.nativeSpilledBytes()).isNull();
        assertThat(state.freezeTerminalAudit(ID, id -> {
            throw new AssertionError("No post-commit observation");
        })).isSameAs(first);
        assertThat(state.terminalAudit()).contains(first);
        assertThatThrownBy(() -> state.freezeTerminalAudit("another")).isInstanceOf(IllegalArgumentException.class);
    }
}
