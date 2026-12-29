package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.IcebergInputReader.Target;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.server.coordinator.bootstrap.MetaQueryJournalPublisher.InitialQueryEvent;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.pangrova.server.coordinator.bootstrap.CoordinatorReadTaskApproval.requireInsertAcceptance;

final class CoordinatorReadTaskApprovalTest {
    private static final String QUERY = "insert-1";
    private static final String FINGERPRINT = "71".repeat(32);
    private static final String COMMITMENT = "52".repeat(32);
    private static final Instant AT = Instant.parse("2026-01-01T00:00:00Z");
    private static final ExecutionAnchor OWNER = anchor(5);
    private static final JournalEventContext CONTEXT = JournalEventContext.create(AT.toEpochMilli(), OWNER.ownerId());
    private static final InitialQueryEvent ORIGINAL = new InitialQueryEvent(
            new DdlOwner(OWNER, "17".repeat(32), 15), CONTEXT.eventId(), AT.toEpochMilli(),
            COMMITMENT, new Owner("team", "alice"), AT.plusSeconds(10), 10000);
    private static final QueryStateEvent EVENT = event(CONTEXT, "alice");
    private static final Target TABLE = target("team", "alice");

    private static Target target(String tenant, String actor) {
        return new Target(tenant, actor, 7, "lake", "inc", 4, "sales", "orders");
    }

    private static ExecutionAnchor anchor(long token) {
        return new ExecutionAnchor(QUERY, "coordinator", "process", token, AT, AT.plusSeconds(30));
    }

    private static QueryStateEvent event(JournalEventContext context, String actor) {
        var request = new QueryAcceptanceRequest(actor, "32".repeat(32), FINGERPRINT);
        return new QueryStateEvent(context, QUERY, "INSERT INTO lake.sales.orders VALUES (1)", null,
                "QUEUED", null, QueryAcceptance.pending(request, QUERY, 10000));
    }

    @Test
    void onlyPaimonWritesReopenTheOriginalSdkInventory() {
        var task = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_WRITE);
        assertFalse(CoordinatorReadTaskApproval.paimonInsert(task.build()));
        var catalog = task.getExecutionOptionsBuilder().getWriteBuilder().getOutputBindingBuilder()
                .getConnectorBuilder().getCatalogBuilder();
        catalog.setConnectorProvider("iceberg");
        assertFalse(CoordinatorReadTaskApproval.paimonInsert(task.build()));
        catalog.setConnectorProvider("paimon");
        assertTrue(CoordinatorReadTaskApproval.paimonInsert(task.build()));
        task.setTaskKind(TaskKind.TASK_KIND_READ);
        assertFalse(CoordinatorReadTaskApproval.paimonInsert(task.build()));
    }

    @Test
    void onlyTheOriginalInsertMayOpenItsEffectWindow() {
        requireInsertAcceptance(EVENT, OWNER, ORIGINAL, TABLE, FINGERPRINT, COMMITMENT);
        assertThrows(SecurityException.class, () ->
                requireInsertAcceptance(EVENT, anchor(6), ORIGINAL, TABLE, FINGERPRINT, COMMITMENT));
        assertThrows(SecurityException.class, () ->
                requireInsertAcceptance(EVENT, OWNER, ORIGINAL, TABLE, "99".repeat(32), COMMITMENT));
        assertThrows(SecurityException.class, () ->
                requireInsertAcceptance(EVENT, OWNER, ORIGINAL, TABLE, FINGERPRINT, "18".repeat(32)));
        var replaced = new JournalEventContext(UUID.randomUUID(), AT.toEpochMilli(), OWNER.ownerId());
        var retimed = new JournalEventContext(CONTEXT.eventId(), AT.toEpochMilli() + 1, OWNER.ownerId());
        assertThrows(SecurityException.class, () ->
                requireInsertAcceptance(event(replaced, "alice"), OWNER, ORIGINAL, TABLE, FINGERPRINT, COMMITMENT));
        assertThrows(SecurityException.class, () ->
                requireInsertAcceptance(event(retimed, "alice"), OWNER, ORIGINAL, TABLE, FINGERPRINT, COMMITMENT));
    }

    @Test
    void tenantAndWriterMustMatchBothAdmissionAndSelection() {
        assertThrows(SecurityException.class, () ->
                requireInsertAcceptance(EVENT, OWNER, ORIGINAL, target("other", "alice"), FINGERPRINT, COMMITMENT));
        assertThrows(SecurityException.class, () ->
                requireInsertAcceptance(event(CONTEXT, "eve"), OWNER, ORIGINAL, TABLE, FINGERPRINT, COMMITMENT));
        assertThrows(SecurityException.class, () -> requireInsertAcceptance(
                event(CONTEXT, "eve"), OWNER, ORIGINAL, target("team", "eve"), FINGERPRINT, COMMITMENT));
    }
}
