package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityMeasurementPayload;
import org.pangrova.metastore.client.QualityResultAuthorityClient.ReadResult.Committed;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedEvent;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.HistoricalOwner;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.TerminalEvent;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Issuer;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetaScheduledQualityHistoryTest {
    private static final Owner SUBJECT = new Owner("tenant", "owner");
    private static final String QUERY = "scheduled-query";
    private static final String KEY = "12".repeat(32);
    private static final String SCOPED = "13".repeat(32);
    private static final String ADMISSION = "14".repeat(32);
    private static final UUID EVENT = new UUID(15, 16);
    private static final String ACCEPTANCE = QueryJournalIntentCodec.eventAcceptanceSha256(ADMISSION, EVENT);
    private static final QueryAcceptanceRequest REQUEST = new QueryAcceptanceRequest(
            SUBJECT.principal(), KEY, SCOPED, null, false);
    private static final HistoricalOwner OWNER = new HistoricalOwner(QUERY, "host", "process", 5, "04".repeat(32), 6);
    private static final DdlOwner PROCESS = new DdlOwner(new ExecutionAnchor(QUERY, "host", "process", 5,
            Instant.ofEpochSecond(1), Instant.ofEpochSecond(100)), "04".repeat(32), 6);
    private static final TransferObject REF = new TransferObject(new ExactObjectRevision(StorageType.S3,
            "17".repeat(32), "events/accepted", "version-1", 512), "18".repeat(32));

    @Test
    void noNewAttemptWhenTheAuthoritativeOccurrenceIsUnknownOrExpired() {
        for (var condition : QueryJournalRetainedCondition.values()) {
            assertEquals(condition == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_ABSENT,
                    MetaQueryJournalPublisher.missingHistory(condition, true));
        }
    }

    private static AcceptedRecord record(String digest, int terminal) {
        return new AcceptedRecord(OWNER, SUBJECT, KEY, SCOPED, ADMISSION, Optional.empty(), false, 60_000,
                new AcceptedEvent(EVENT, 11_000, REF, digest), terminal == 0 ? Optional.empty()
                : Optional.of(new TerminalEvent(terminal, new UUID(19, 20), 12_000, REF)));
    }

    @Test
    void recoveryRequiresTheSameAcceptedOccurrenceAndFinishedRetiredExecution() {
        var original = new MetaQueryJournalPublisher.InitialQueryEvent(PROCESS, EVENT, 11_000, ACCEPTANCE,
                SUBJECT, Instant.ofEpochSecond(99), 65_536);
        var event = Optional.of(new MetaQueryJournalPublisher.ScheduledEvent(original, REQUEST,
                new Issuer(SUBJECT, "23".repeat(32), 7), null, null));
        var accepted = record(ACCEPTANCE, 1);
        MetaQueryJournalPublisher.requireScheduled(accepted, QUERY, SUBJECT, REQUEST, event, true);
        MetaQueryJournalPublisher.requireScheduled(accepted, QUERY, SUBJECT, REQUEST, Optional.empty(), true);
        for (var other : List.of(record(ACCEPTANCE, 0), record(ACCEPTANCE, 2),
                record(ACCEPTANCE, 3), record(KEY, 1))) {
            assertThrows(QueryRejectedException.class, () ->
                    MetaQueryJournalPublisher.requireScheduled(other, QUERY, SUBJECT, REQUEST, event, true));
        }
        for (var changed : List.of(new QueryAcceptanceRequest("owner", KEY, SCOPED),
                new QueryAcceptanceRequest("owner", KEY, KEY, null, false),
                new QueryAcceptanceRequest("owner", SCOPED, SCOPED, null, false))) {
            assertThrows(QueryRejectedException.class, () ->
                    MetaQueryJournalPublisher.requireScheduled(accepted, QUERY, SUBJECT, changed, event, true));
        }
        assertThrows(QueryRejectedException.class, () ->
                MetaQueryJournalPublisher.requireScheduled(accepted, QUERY, SUBJECT, REQUEST, event, false));
        assertThrows(QueryRejectedException.class, () ->
                MetaQueryJournalPublisher.requireScheduled(accepted, "other", SUBJECT, REQUEST, event, true));
        assertThrows(QueryRejectedException.class, () -> MetaQueryJournalPublisher.requireScheduled(
                accepted, QUERY, new Owner("foreign", "owner"), REQUEST, event, true));
    }

    @Test
    void ticketedAndChangedFramesCannotSubstituteForAnInternalOccurrence() throws IOException {
        var fields = new EventFields(PROCESS, SUBJECT, KEY, SCOPED, ADMISSION, Optional.empty(), false,
                60_000, EVENT, 11_000, ACCEPTANCE);
        var frame = MetaQueryReceiptFrame.initial(fields, null);
        MetaQueryReceiptFrame.requireUnticketed(frame, fields.canonicalBytes());
        var ticketed = MetaQueryReceiptFrame.initial(fields, "foreign");
        assertThrows(IOException.class, () ->
                MetaQueryReceiptFrame.requireUnticketed(ticketed, fields.canonicalBytes()));
        frame[0] ^= 1;
        assertThrows(IOException.class, () -> MetaQueryReceiptFrame.requireUnticketed(frame, fields.canonicalBytes()));
    }

    @Test
    void restoresTheOriginalFailuresWithoutChangingMeasurementsOrSourceVersions() throws Exception {
        var author = new QualityExecutionIdentity("owner", "tenant");
        var rule = new DataQualityRule(5, "positive", "lake", "sales", "orders", "id > 0",
                Severity.ERROR, null, true, "0 0 1 * * ?", Instant.EPOCH, Instant.EPOCH, author, new UUID(7, 8));
        var measurement = new QualityCheckResult.Measurement(rule,
                Map.of("lake.sales.orders", new SourceSnapshot("iceberg", "19")), false);
        var result = new QualityCheckResult(0, 5, "positive", "orders", Severity.ERROR, Instant.ofEpochSecond(90),
                false, 5, 2, 8, "bad rows", rule.tableId(), measurement);
        var rules = List.of(rule);
        var payload = QualityMeasurementPayload.capture(QUERY, author, 6, rules, List.of(result));
        var stored = committed(payload.contentSha256(), payload.sourceSha256());
        assertEquals(List.of(result), MetaQualityResults.verify(QUERY, rules, 6, stored, payload.bytes()).results());
        for (var foreign : List.of(committed(KEY, payload.sourceSha256()), committed(payload.contentSha256(), KEY))) {
            assertThrows(IOException.class, () -> MetaQualityResults.verify(QUERY, rules, 6, foreign, payload.bytes()));
        }
        assertThrows(IllegalArgumentException.class, () ->
                MetaQualityResults.verify("other", rules, 6, stored, payload.bytes()));
        assertThrows(IllegalArgumentException.class, () ->
                MetaQualityResults.verify(QUERY, rules, 7, stored, payload.bytes()));
    }

    private static Committed committed(String content, String source) {
        return new Committed(SourceAuthorityMutationReceipt.getDefaultInstance(), REF.revision(), content, source,
                ACCEPTANCE, Instant.MAX, 6, List.of(5L));
    }
}
