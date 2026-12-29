package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.google.protobuf.ByteString;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.metastore.client.LineageDeliveryClient;
import org.pangrova.metastore.client.LineageDeliveryClient.Event;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.query.api.lineage.QueryLineageOutbox;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.query.api.lineage.QueryLineageFact;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/** One authoritative delivery queue per configured deployment. No JVM queue or JDBC owner. */
final class MetaLineageOutbox implements QueryLineageOutbox {
    private static final ObjectWriter WRITER = JsonMapperFactory.writer().forType(QueryLineageFact.class);
    private static final ObjectReader READER = JsonMapperFactory.reader().forType(QueryLineageFact.class)
            .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                    DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
                    DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Duration BUDGET = Duration.ofSeconds(3);

    private final CoordinatorMetaRuntime runtime;
    private final String namespace;

    MetaLineageOutbox(CoordinatorMetaRuntime runtime, String namespace) {
        this.runtime = Objects.requireNonNull(runtime, "HTTP lineage requires the Coordinator Meta runtime");
        this.namespace = Objects.requireNonNull(namespace);
    }

    static Event event(QueryLineageFact fact) {
        try {
            return new Event(fact.namespace(), fact.queryId(), fact.phase() != LineageEventType.START,
                    ByteString.copyFrom(WRITER.writeValueAsBytes(fact)));
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode frozen lineage fact", failure);
        }
    }

    static QueryLineageFact decode(Event event) {
        try {
            QueryLineageFact fact = READER.readValue(event.body().newInput());
            if (fact == null || !event(fact).equals(event)) {
                throw new IOException("Lineage delivery identity or payload differs from its record");
            }
            return fact;
        } catch (IOException failure) {
            throw new UncheckedIOException("Invalid frozen lineage fact", failure);
        }
    }

    private record Call(LineageDeliveryClient client, Instant deadline, MetaCallDeadline workflow) {}

    private Call open(String deployment) {
        if (!namespace.equals(deployment)) throw new IllegalArgumentException("Lineage namespace changed");
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        runtime.requireConfirmedReady(workflow);
        return new Call(runtime.lineageDelivery(), deadline, workflow);
    }

    private CurrentCoordinatorEnrollment actor(Call call) {
        call.workflow().requireLive();
        var actor = runtime.readCoordinatorEnrollment(call.deadline());
        runtime.requireConfirmedReady(call.workflow());
        return actor;
    }

    @Override public void append(QueryLineageFact fact) {
        var call = open(fact.namespace());
        call.client().append(event(fact), actor(call), call.deadline(), call.workflow());
    }

    @Override public Optional<Delivery> claim(String deployment, Duration lease) {
        var call = open(deployment);
        var first = call.client().head(deployment, call.deadline(), call.workflow()).first();
        if (first.isEmpty()) return Optional.empty();
        var selected = first.orElseThrow();
        var fact = decode(selected.event());
        long token = call.client().claim(selected, lease.toMillis(), actor(call), call.deadline(), call.workflow());
        runtime.requireConfirmedReady(call.workflow());
        return Optional.of(new Delivery(fact, token));
    }

    @Override public void acknowledge(Delivery delivery) {
        var call = open(delivery.fact().namespace());
        call.client().acknowledge(event(delivery.fact()), delivery.token(), actor(call),
                call.deadline(), call.workflow());
    }

    @Override public void release(Delivery delivery) {
        var call = open(delivery.fact().namespace());
        call.client().release(event(delivery.fact()), delivery.token(), actor(call),
                call.deadline(), call.workflow());
    }

    @Override public long pendingCount() {
        var call = open(namespace);
        return call.client().head(namespace, call.deadline(), call.workflow()).pending();
    }
}
