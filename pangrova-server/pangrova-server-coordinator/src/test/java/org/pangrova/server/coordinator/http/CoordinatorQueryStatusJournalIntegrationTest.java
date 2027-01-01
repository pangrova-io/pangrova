package org.pangrova.server.coordinator.http;

import org.junit.jupiter.api.Test;
import org.pangrova.server.coordinator.testinfra.ObservedQueryJournal;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.server.coordinator.http.CoordinatorQueryStatusWaitHttpTest.status;

class CoordinatorQueryStatusJournalIntegrationTest extends ContainerTestBase {
    @Test
    void versionedOwnerReadsAndWrongPeerMissesNeverReadTheJournal() throws Exception {
        try (var journal = new ObservedQueryJournal();
             var owner = new CoordinatorQueryStatusWaitHttpTest.Peer(journal);
             var peer = new CoordinatorQueryStatusWaitHttpTest.Peer(journal)) {
            String query = UUID.randomUUID().toString();
            String observer = UUID.randomUUID().toString();
            recordAdmission(journal, query, "anonymous");
            journal.appendQueryEventSync(new QueryStateEvent(
                    JournalEventContext.create(System.currentTimeMillis(), "owner"), query, null, null, "RUNNING"));
            var state = owner.running(query);
            String foreignQuery = UUID.randomUUID().toString();
            recordAdmission(journal, foreignQuery, "other-principal");
            int baseline = journal.historyReads.get();
            assertThat(peer.get("/v1/query/" + foreignQuery + "/state").statusCode()).isEqualTo(404);
            assertThat(journal.historyReads).hasValue(baseline);
            for (int i = 0; i < 16; i++) {
                assertThat(peer.get("/v1/query/" + query + "/state").statusCode()).isEqualTo(404);
                assertThat(status(owner.get("/v1/query/" + query + "/state")).state()).isEqualTo("RUNNING");
            }
            assertThat(journal.historyReads).hasValue(baseline);
            for (int i = 0; i < 16; i++) {
                var observed = status(owner.waitFor(query, state.status().version(), 10, observer)
                        .get(3, TimeUnit.SECONDS));
                assertThat(observed.version()).isEqualTo(state.status().version());
                assertThat(peer.waitFor(query, observed.version(), 10, observer)
                        .get(3, TimeUnit.SECONDS).statusCode()).isEqualTo(404);
            }
            assertThat(journal.historyReads).hasValue(baseline);

            assertThat(peer.get("/v1/query/" + foreignQuery + "/state?history=true").statusCode()).isEqualTo(404);
            assertThat(journal.historyReads).hasValue(baseline + 1);
            assertThat(status(peer.get("/v1/query/" + query + "/state?history=true")).state()).isEqualTo("RUNNING");
            assertThat(journal.historyReads).hasValue(baseline + 2);
        }
    }

    private static void recordAdmission(ObservedQueryJournal journal, String queryId, String principal)
            throws Exception {
        var payload = new org.pangrova.query.api.session.JournalSessionPayload(queryId, "", principal);
        String encoded = org.pangrova.common.json.JsonMapperFactory.writer().writeValueAsString(payload);
        journal.appendQueryEventSync(new QueryStateEvent(
                JournalEventContext.create(System.currentTimeMillis(), "owner"), queryId, null, encoded, "QUEUED"));
    }

}
