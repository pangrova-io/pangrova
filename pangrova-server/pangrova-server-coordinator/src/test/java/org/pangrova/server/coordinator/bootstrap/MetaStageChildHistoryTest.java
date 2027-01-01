package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedEvent;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.HistoricalOwner;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.TerminalEvent;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.RetainedCondition;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.Unavailable;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;

import java.io.IOException;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetaStageChildHistoryTest {
    private static final Owner SUBJECT = new Owner("tenant", "writer");
    private static final String QUERY = "stage-child";
    private static final String KEY = "12".repeat(32);
    private static final String SCOPED = "13".repeat(32);
    private static final String ADMISSION = "14".repeat(32);
    private static final UUID EVENT = new UUID(15, 16);
    private static final String ACCEPTANCE = QueryJournalIntentCodec.eventAcceptanceSha256(ADMISSION, EVENT);
    private static final QueryAcceptanceRequest REQUEST = new QueryAcceptanceRequest("writer", KEY, SCOPED);
    private static final HistoricalOwner OWNER = new HistoricalOwner(QUERY, "host", "process", 5, "04".repeat(32), 6);
    private static final TransferObject REF = new TransferObject(new ExactObjectRevision(StorageType.S3,
            "17".repeat(32), "events/accepted", "version-1", 512), "18".repeat(32));

    private static AcceptedRecord record(String digest, int terminal) {
        return new AcceptedRecord(OWNER, SUBJECT, KEY, SCOPED, ADMISSION, Optional.empty(), true, 60_000,
                new AcceptedEvent(EVENT, 11_000, REF, digest), terminal == 0 ? Optional.empty()
                : Optional.of(new TerminalEvent(terminal, new UUID(19, 20), 12_000, REF)));
    }

    @Test
    void anExpiredChildNeverBecomesAbsentWhenItsTerminalEvidenceIsMissing() {
        var expired = new RetainedCondition(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_RECEIPT_EXPIRED);
        for (var condition : QueryJournalRetainedCondition.values()) {
            assertThrows(QueryRejectedException.class, () -> MetaQueryJournalPublisher.stageObservation(
                    expired, () -> new RetainedCondition(condition)));
        }
        assertThrows(QueryRejectedException.class, () -> MetaQueryJournalPublisher.stageObservation(
                expired, () -> new Unavailable(SourceAuthorityUnavailable.Reason.UNAVAILABLE)));
        assertThrows(IOException.class, () -> MetaQueryJournalPublisher.stageObservation(
                expired, () -> { throw new IOException("Observation interrupted"); }));
    }

    @Test
    void onlyExplicitExpirySelectsTerminalHistory() throws IOException {
        MetaQueryJournalPublisher.TerminalLookup unexpected = () -> {
            throw new AssertionError("Unexpected terminal lookup");
        };
        for (var condition : QueryJournalRetainedCondition.values()) {
            if (condition == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_RECEIPT_EXPIRED) continue;
            var original = new RetainedCondition(condition);
            assertSame(original, MetaQueryJournalPublisher.stageObservation(original, unexpected));
        }
        var unavailable = new Unavailable(SourceAuthorityUnavailable.Reason.UNAVAILABLE);
        assertSame(unavailable, MetaQueryJournalPublisher.stageObservation(unavailable, unexpected));
    }

    @Test
    void stageRecoveryKeepsNonterminalAndTerminalObservationsSeparate() {
        assertEquals(QueryState.QUEUED,
                MetaQueryJournalPublisher.requireStageChild(record(ACCEPTANCE, 0), QUERY, SUBJECT, REQUEST));
        for (var state : QueryJournalIntentCodec.TerminalState.values()) {
            assertEquals(QueryState.valueOf(state.name()), MetaQueryJournalPublisher.requireStageChild(
                    record(ACCEPTANCE, state.tag()), QUERY, SUBJECT, REQUEST));
        }
    }

    @Test
    void stageCannotAdoptAnotherExecutionOrAChangedAcceptance() {
        var accepted = record(ACCEPTANCE, 2);
        for (var request : new QueryAcceptanceRequest[] {
                new QueryAcceptanceRequest("foreign", KEY, SCOPED),
                new QueryAcceptanceRequest("writer", SCOPED, SCOPED),
                new QueryAcceptanceRequest("writer", KEY, KEY),
                new QueryAcceptanceRequest("writer", KEY, SCOPED, null, false)}) {
            assertThrows(QueryRejectedException.class,
                    () -> MetaQueryJournalPublisher.requireStageChild(accepted, QUERY, SUBJECT, request));
        }
        assertThrows(QueryRejectedException.class, () -> MetaQueryJournalPublisher.requireStageChild(
                accepted, QUERY, new Owner("other-tenant", "writer"), REQUEST));
        assertThrows(QueryRejectedException.class, () -> MetaQueryJournalPublisher.requireStageChild(
                record(KEY, 2), QUERY, SUBJECT, REQUEST));
        assertThrows(QueryRejectedException.class, () -> MetaQueryJournalPublisher.requireStageChild(
                accepted, "other-id", SUBJECT, REQUEST));
    }
}
