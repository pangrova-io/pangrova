package org.pangrova.metadata.coordination;

import org.pangrova.governance.api.enums.ColumnDerivationKind;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.exception.LineageTransportException;
import org.pangrova.governance.api.lineage.DatasetRef;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.lineage.openlineage.OpenLineageHttpTransport;
import org.pangrova.testing.testkit.lineage.ReferenceLineageBackend;

import io.openlineage.client.transports.HttpConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verify the persistent external receiver. The QUERY host exercises MetaServer delivery ownership. */
class QueryLineageHttpRecoveryIntegrationTest {
    private static final int FORMAL_HTTP_TIMEOUT_MS = 5000;
    private static final int STARTUP_HTTP_TIMEOUT_MS = 20_000;
    private static ReferenceLineageBackend reference;
    @BeforeAll
    static void startReferenceBackend() throws Exception {
        reference = new ReferenceLineageBackend();
        try {
            String id = UUID.randomUUID().toString();
            var source = new DatasetRef.SourceColumnRef(reference.namespace(), "warm.source", "amount");
            var columns = java.util.Arrays.stream(ColumnDerivationKind.values())
                    .map(kind -> new DatasetRef.ColumnLineage(kind.name(), List.of(source), kind)).toList();
            try (var transport = transport(null, STARTUP_HTTP_TIMEOUT_MS)) {
                transport.send(new LineageEvent(LineageEventType.START, id, "fixture-readiness", "SELECT 1",
                        List.of(new DatasetRef(reference.namespace(), "warm.source", List.of(), null)),
                        List.of(new DatasetRef(reference.namespace(), "warm.target", columns, null)),
                        Map.of(), Instant.now()));
            }
            assertThat(reference.events(UUID.fromString(id))).hasSize(1);
        } catch (Exception | Error failure) {
            try { reference.close(); } catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    @AfterAll
    static void closeReferenceBackend() {
        if (reference != null) reference.close();
    }

    @Test
    void referenceReceiverPersistsTheOriginalIdentityOnRetryAndDistinctTerminal() throws Exception {
        var run = UUID.randomUUID();
        var start = event(run, LineageEventType.START, 1000);
        var fail = event(run, LineageEventType.FAIL, 1001);
        try (var sender = transport(null, FORMAL_HTTP_TIMEOUT_MS)) {
            sender.send(start);
        }
        try (var successor = transport(null, FORMAL_HTTP_TIMEOUT_MS)) {
            successor.send(start);
            successor.send(fail);
        }
        var actual = reference.events(run);
        assertThat(actual).extracting(event -> event.path("eventType").asText())
                .containsExactly("START", "START", "FAIL");
        String first = start.facets().get(LineageEvent.DELIVERY_EVENT_ID);
        String terminal = fail.facets().get(LineageEvent.DELIVERY_EVENT_ID);
        assertThat(terminal).isNotEqualTo(first);
        assertThat(actual).extracting(event -> event.at("/run/facets/pangrova_delivery/eventId").asText())
                .containsExactly(first, first, terminal);
        assertThat(actual.get(2).at("/run/facets/errorMessage/message").asText()).isEqualTo("actual query failure");
    }

    @Test
    void unacceptedStartIsAbsentUntilRecoveryAndTheSuccessorPreservesMetadata() throws Exception {
        var run = UUID.randomUUID();
        var start = event(run, LineageEventType.START, 1000);
        try (var sender = transport("/api/v1/unsupported-ingestion", FORMAL_HTTP_TIMEOUT_MS)) {
            assertThatThrownBy(() -> sender.send(start)).isInstanceOf(LineageTransportException.class);
            assertThat(reference.events(run)).isEmpty();
        }
        try (var successor = transport(null, FORMAL_HTTP_TIMEOUT_MS)) {
            successor.send(start);
            successor.send(event(run, LineageEventType.COMPLETE, 1001));
        }
        var actual = reference.events(run);
        assertThat(actual).extracting(event -> event.path("eventType").asText()).containsExactly("START", "COMPLETE");
        assertThat(Instant.parse(actual.get(0).path("eventTime").asText()).toEpochMilli()).isEqualTo(1000);
        assertThat(actual.get(1).at("/outputs/0/facets/columnLineage/fields/total/inputFields/0/field")
                .asText()).isEqualTo("amount");
    }

    private static LineageEvent event(UUID run, LineageEventType phase, long timestamp) {
        var source = new DatasetRef.SourceColumnRef(reference.namespace(), "source.orders", "amount");
        var column = new DatasetRef.ColumnLineage("total", List.of(source), ColumnDerivationKind.AGGREGATE);
        String id = UUID.randomUUID().toString();
        var facets = phase == LineageEventType.FAIL
                ? Map.of(LineageEvent.DELIVERY_EVENT_ID, id, "error", "actual query failure")
                : Map.of(LineageEvent.DELIVERY_EVENT_ID, id);
        return new LineageEvent(phase, run.toString(), "pangrova-query",
                phase == LineageEventType.START ? "INSERT INTO target.totals SELECT SUM(amount) FROM source.orders" : null,
                List.of(new DatasetRef(reference.namespace(), "source.orders", List.of(), null)),
                List.of(new DatasetRef(reference.namespace(), "target.totals", List.of(column), null)),
                facets, Instant.ofEpochMilli(timestamp));
    }

    private static OpenLineageHttpTransport transport(String endpoint, int timeoutMs) {
        var config = new HttpConfig();
        config.setUrl(reference.endpoint());
        config.setEndpoint(endpoint);
        config.setTimeoutInMillis(timeoutMs);
        return new OpenLineageHttpTransport(config, reference.namespace());
    }
}
