package org.pangrova.coordinator.generation;




import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.persistence.generation.api.publication.GenerationPublicationStore;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class DurableGenerationPublisherTest {

    private org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures executions;

    @org.junit.jupiter.api.AfterEach
    void closeExecutionProcesses() {
        if (executions != null) executions.close();
    }

    private Instant start;
    private static final String TYPE = GenerationOutputTypeIds.VECTOR_INDEX;
    private static final String TENANT = "tenant-1";

    private MutableClock clock;
    private GenerationJob claim;
    private Instant retryAfter;
    private boolean revoked;
    private String terminal;
    private final org.pangrova.generation.api.identity.GenerationJobKey key =
            new org.pangrova.generation.api.identity.GenerationJobKey(TENANT, "job-1");
    private GenerationJobStore store;

    @BeforeEach
    void setUp() {
        start = Instant.parse("2026-02-01T00:00:00Z");
        clock = new MutableClock(start);
        executions = new org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures(
                new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        store = (GenerationJobStore) java.lang.reflect.Proxy.newProxyInstance(GenerationJobStore.class.getClassLoader(),
                new Class<?>[]{GenerationJobStore.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "listReadyForPublication" -> terminal == null &&
                            (retryAfter == null || !((Instant) args[1]).isBefore(retryAfter)) ? List.of(key) : List.of();
                    case "claimReadyForPublication" -> {
                        assertThat(args[0]).isEqualTo(TENANT);
                        assertThat(args[1]).isEqualTo(key.jobId());
                        var anchor = (org.pangrova.execution.api.ownership.ExecutionAnchor) args[2];
                        assertThat(args[3]).isEqualTo(anchor.fencingToken());
                        if (revoked) throw new org.pangrova.security.api.exception.AuthorizationDeniedException("revoked");
                        yield java.util.Optional.of(claim);
                    }
                    case "deferPublication" -> {
                        assertThat(args[0]).isSameAs(claim);
                        retryAfter = (Instant) args[3];
                        yield true;
                    }
                    case "cancelPublicationClaim", "cancelJob" -> {
                        terminal = method.getName();
                        yield true;
                    }
                    default -> throw new AssertionError("Unexpected access " + method);
                });
        claim = new GenerationJob(
                        TENANT, "job-1", "artifact-1", TYPE, "generation-1",
                        "catalog.schema.items", "snapshot-1",
                        org.pangrova.generation.api.enums.GenerationExecutionKind.BUILD,
                        org.pangrova.generation.api.dependency.GenerationDependencySet.sourceSnapshot(
                                "catalog.schema.items", "snapshot-1"),
                        org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy.FORBID,
                        "s3://warehouse/staging/artifact-1/generation-1",
                        "pangrova.diskann.segment", 1, 0, "a".repeat(64),
                        "native-build-1", "",
                        "request-1", 1, 1, GenerationJobState.READY_TO_PUBLISH,
                        1, start, start, start);
    }

    @Test
    void leaderPublishesReadyJobExactlyOnce() {
        AtomicInteger calls = new AtomicInteger();
        try (var publisher = publisher("maintenance-a", (job, owner, epoch, at) -> {
            assertThat(job).isSameAs(claim);
            assertThat(owner).isEqualTo("maintenance-a");
            assertThat(epoch).isPositive();
            calls.incrementAndGet();
            terminal = "published";
            return manifest(job, at);
        })) {
            publisher.publishAvailable();
            publisher.publishAvailable();
        }
        assertThat(calls).hasValue(1);
    }

    @Test
    void revokedBeforeClaimCancelsTheReadyJob() {
        revoked = true;
        try (var publisher = publisher("maintenance-a", (job, owner, epoch, at) -> {
            throw new AssertionError("Revoked job reached publication");
        })) {
            publisher.publishAvailable();
        }
        assertThat(terminal).isEqualTo("cancelJob");
        assertThat(retryAfter).isNull();
    }

    @Test
    void contenderNeverPublishesWhileAnotherExecutionOwnerIsActive() {
        executions.ownership("maintenance-a").acquire(key).orElseThrow();
        try (var contender = publisher("maintenance-b", (job, owner, epoch, at) -> {
            throw new AssertionError("Contender reached publication");
        })) {
            contender.publishAvailable();
        }
        assertThat(terminal).isNull();
        assertThat(retryAfter).isNull();
    }

    @Test
    void publicationFailureIsDurablyDeferredBeforeRetry() {
        AtomicInteger calls = new AtomicInteger();
        GenerationPublicationStore adapter = (claim, owner, epoch, now) -> {
            calls.incrementAndGet();
            throw new IllegalStateException("catalog unavailable");
        };

        try (DurableGenerationPublisher publisher = publisher(
                "maintenance-a", adapter)) {
            publisher.publishAvailable();
            assertThat(calls).hasValue(1);
            assertThat(retryAfter).isEqualTo(start.plusSeconds(15));
            assertThat(store.listReadyForPublication(10, start.plusSeconds(14))).isEmpty();

            clock.advance(Duration.ofSeconds(15));
            publisher.publishAvailable();
        }

        assertThat(calls).hasValue(2);
    }

    @Test
    void unqualifiedSourceDefersWithoutCancellingOrPublishingTheClaim() {
        GenerationPublicationStore adapter = (claim, owner, epoch, now) -> {
            throw new AssertionError("A source without exact evidence cannot publish");
        };
        try (var publisher = new DurableGenerationPublisher(store, adapter, executions.ownership("maintenance-a"),
                ignored -> {
                    throw new org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException(
                            "Selected source evidence absent; rebuild required");
                }, new DurableGenerationPublisher.PollSettings(Duration.ofSeconds(30), Duration.ofSeconds(15),
                        Duration.ofSeconds(1), 8, clock), Executors.newSingleThreadScheduledExecutor())) {
            publisher.publishAvailable();
        }
        assertThat(retryAfter).isEqualTo(start.plusSeconds(15));
        assertThat(store.listReadyForPublication(10, start.plusSeconds(14))).isEmpty();
        assertThat(store.listReadyForPublication(10, start.plusSeconds(15)))
                .containsExactly(new org.pangrova.generation.api.identity.GenerationJobKey(TENANT, "job-1"));
    }

    @Test
    void permanentPublicationFenceCancelsTheClaim() {
        GenerationPublicationStore adapter = (claim, owner, epoch, now) -> {
            throw new org.pangrova.generation.api.exception.GenerationPublicationFenceException(
                    "Index generation CAS fence differs from artifact job");
        };

        try (DurableGenerationPublisher publisher = publisher("maintenance-a", adapter)) {
            publisher.publishAvailable();
        }

        assertThat(terminal).isEqualTo("cancelPublicationClaim");
        assertThat(store.listReadyForPublication(10, start.plusSeconds(60))).isEmpty();
    }

    private DurableGenerationPublisher publisher(
            String owner, GenerationPublicationStore adapter) {
        return new DurableGenerationPublisher(
                store, adapter, executions.ownership(owner), ignored -> {},
                new DurableGenerationPublisher.PollSettings(Duration.ofSeconds(30), Duration.ofSeconds(15),
                        Duration.ofSeconds(1), 8, clock),
                Executors.newSingleThreadScheduledExecutor());
    }

    private static GenerationManifest manifest(
            GenerationJob claim, Instant publishedAt) {
        return new GenerationManifest(
                claim.tenantId(), claim.jobId(), claim.artifactId(), claim.artifactType(),
                claim.stagingGeneration(), claim.sourceId(), claim.sourceSnapshot(),
                claim.executionKind(), claim.dependencySet(), claim.emptyPartitionPolicy(),
                claim.formatId(),
                claim.formatMajor(), claim.formatMinor(), claim.schemaSha256(),
                claim.writerBuildId(), claim.stagingUri() + "/manifest.pb",
                "b".repeat(64), 0, 0, 0, publishedAt);
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            if (!ZoneOffset.UTC.equals(zone)) {
                throw new IllegalArgumentException("test clock is UTC only");
            }
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
