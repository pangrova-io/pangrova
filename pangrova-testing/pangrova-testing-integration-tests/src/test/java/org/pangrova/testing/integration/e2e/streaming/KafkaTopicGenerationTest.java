package org.pangrova.testing.integration.e2e.streaming;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Exercises typed Admin futures and generation qualification without a broker. */
class KafkaTopicGenerationTest {
    private static final String TOPIC = "fixture";
    private static final Uuid OLD = new Uuid(1L, 1L);
    private static final Uuid NEW = new Uuid(1L, 2L);
    private static final TopicPartition FIRST = new TopicPartition(TOPIC, 0);
    private static final TopicPartition SECOND = new TopicPartition(TOPIC, 1);
    private static final NewTopic REQUEST = new NewTopic(TOPIC, 2, (short) 1);

    @Test
    void controllerAckAndExactEmptyBrokerGenerationAreBothRequired() throws Exception {
        var script = new AdminScript();
        script.descriptions.add(description(OLD));
        script.creations.add(create(failed(new TopicExistsException("marked for deletion"))));
        script.creations.add(create(NEW));
        script.descriptions.add(description(OLD));
        script.descriptions.add(describe(failed(new UnknownTopicOrPartitionException("metadata pending"))));
        script.descriptions.add(description(NEW));
        script.descriptions.add(description(NEW));
        script.descriptions.add(description(NEW));
        script.offsets.add(offsets(failed(new LeaderNotAvailableException("leader pending")), offset(0L)));
        script.offsets.add(offsets(offset(7L), offset(0L)));
        script.offsets.add(offsets(offset(0L), offset(0L)));

        assertEquals(NEW, KafkaTopicGeneration.recreateEmpty(
                script.admin(), REQUEST, Duration.ofSeconds(10)));
        assertEquals(1, script.deletions.get());
        assertEquals(2, script.createCalls.get());
        assertEquals(6, script.describeCalls.get());
        assertEquals(3, script.offsetCalls.get());
    }

    @Test
    void unexpectedCreateFailureIsNotRetried() {
        var script = new AdminScript();
        script.descriptions.add(description(OLD));
        script.creations.add(create(failed(new TopicAuthorizationException(Set.of(TOPIC)))));
        var failure = assertThrows(ExecutionException.class, () -> KafkaTopicGeneration.recreateEmpty(
                script.admin(), REQUEST, Duration.ofSeconds(10)));
        assertInstanceOf(TopicAuthorizationException.class, failure.getCause());
        assertEquals(1, script.createCalls.get());
        assertEquals(0, script.offsetCalls.get());
    }

    @Test
    void sameGenerationReceiptCannotAuthorizeReplacement() {
        var script = new AdminScript();
        script.descriptions.add(description(OLD));
        script.creations.add(create(OLD));
        assertThrows(IllegalStateException.class, () -> KafkaTopicGeneration.recreateEmpty(
                script.admin(), REQUEST, Duration.ofSeconds(10)));
        assertEquals(1, script.createCalls.get());
        assertEquals(0, script.offsetCalls.get());
    }

    @Test
    void unrelatedGenerationCannotSatisfyReadiness() {
        var script = new AdminScript();
        script.descriptions.add(description(OLD));
        script.creations.add(create(NEW));
        script.descriptions.add(description(new Uuid(1L, 3L)));
        assertThrows(IllegalStateException.class, () -> KafkaTopicGeneration.recreateEmpty(
                script.admin(), REQUEST, Duration.ofSeconds(10)));
        assertEquals(1, script.createCalls.get());
        assertEquals(0, script.offsetCalls.get());
    }

    private static <T> KafkaFuture<T> failed(RuntimeException failure) {
        var future = new KafkaFutureImpl<T>();
        future.completeExceptionally(failure);
        return future;
    }

    private static CreateTopicsResult create(Uuid identity) {
        return create(KafkaFuture.completedFuture(
                new CreateTopicsResult.TopicMetadataAndConfig(identity, 2, 1, new Config(List.of()))));
    }

    private static CreateTopicsResult create(
            KafkaFuture<CreateTopicsResult.TopicMetadataAndConfig> result) {
        return new CreateTopicsResult(Map.of(TOPIC, result)) { };
    }

    private static DescribeTopicsResult description(Uuid identity) {
        Node leader = new Node(1, "localhost", 9092);
        var partitions = List.of(
                new TopicPartitionInfo(0, leader, List.of(leader), List.of(leader)),
                new TopicPartitionInfo(1, leader, List.of(leader), List.of(leader)));
        return describe(KafkaFuture.completedFuture(
                new TopicDescription(TOPIC, false, partitions, Set.of(), identity)));
    }

    private static DescribeTopicsResult describe(
            KafkaFuture<TopicDescription> result) {
        return new DescribeTopicsResult(null, Map.of(TOPIC, result)) { };
    }

    private static KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo> offset(long value) {
        return KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(value, -1L, Optional.empty()));
    }

    private static ListOffsetsResult offsets(
            KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo> first,
            KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo> second) {
        return new ListOffsetsResult(Map.of(FIRST, first, SECOND, second));
    }

    private static final class AdminScript {
        private final ArrayDeque<CreateTopicsResult> creations = new ArrayDeque<>();
        private final ArrayDeque<DescribeTopicsResult> descriptions = new ArrayDeque<>();
        private final ArrayDeque<ListOffsetsResult> offsets = new ArrayDeque<>();
        private final AtomicInteger deletions = new AtomicInteger();
        private final AtomicInteger createCalls = new AtomicInteger();
        private final AtomicInteger describeCalls = new AtomicInteger();
        private final AtomicInteger offsetCalls = new AtomicInteger();

        private Admin admin() {
            return (Admin) Proxy.newProxyInstance(Admin.class.getClassLoader(), new Class<?>[]{Admin.class},
                    (proxy, method, arguments) -> switch (method.getName()) {
                        case "describeTopics" -> {
                            assertEquals(List.of(TOPIC), arguments[0]);
                            describeCalls.incrementAndGet();
                            yield descriptions.removeFirst();
                        }
                        case "deleteTopics" -> {
                            assertEquals(List.of(TOPIC), arguments[0]);
                            deletions.incrementAndGet();
                            yield new DeleteTopicsResult(null, Map.of(TOPIC, KafkaFuture.completedFuture(null))) { };
                        }
                        case "createTopics" -> {
                            assertEquals(List.of(REQUEST), arguments[0]);
                            createCalls.incrementAndGet();
                            yield creations.removeFirst();
                        }
                        case "listOffsets" -> {
                            assertEquals(Set.of(FIRST, SECOND), ((Map<?, ?>) arguments[0]).keySet());
                            offsetCalls.incrementAndGet();
                            yield offsets.removeFirst();
                        }
                        default -> throw new AssertionError("Unexpected Admin call: " + method.getName());
                    });
        }
    }
}
