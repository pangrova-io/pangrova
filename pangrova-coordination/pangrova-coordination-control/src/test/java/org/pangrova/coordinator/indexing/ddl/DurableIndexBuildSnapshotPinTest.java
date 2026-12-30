package org.pangrova.coordinator.indexing.ddl;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.generation.api.job.SnapshotPinIntent;
import org.pangrova.persistence.generation.api.job.SnapshotPinReservation;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Captures the production pin protocol at the connector and job submission boundaries. */
class DurableIndexBuildSnapshotPinTest {
    private static final String TENANT = "native-snapshot-tenant";
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "sales", "documents");
    private static final String SNAPSHOT = "41";
    private static final Instant NOW = Instant.parse("2026-11-25T00:00:00Z");

    private GenerationJobStore store;
    private IndexMetadataStore indexes;
    private RecordingPinProvider pins;
    private GeneratedBuildTestConnectors.SnapshotConnector connector;
    private DurableIndexBuildService service;
    private CatalogRegistry registry;
    private String initialAttempt;

    private SnapshotPinIntent intent;
    private GenerationJob job;
    private boolean revoked;
    private boolean dropped;

    private SnapshotPinIntent capture(SnapshotPinState state, String jobId) {
        return new SnapshotPinIntent(TENANT, "index-1", 0, initialAttempt, "lake.sales.documents", SNAPSHOT,
                new GenerationSubmissionAuthority(TENANT, "alice", authorizationScope()), state, jobId, NOW, NOW);
    }

    private <T> T records(Class<T> type) {
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> switch (method.getName()) {
                    case "withIndexLifecycleLock" -> {
                        ((Runnable) args[1]).run();
                        yield null;
                    }
                    case "findIndex" -> Optional.of(descriptor());
                    case "isIndexGenerationSnapshotBuildable" -> !dropped;
                    case "findIndexGenerationSubmissionAttempt" -> Optional.of(initialAttempt);
                    case "reserveSnapshotPin" -> {
                        if (revoked) throw new AuthorizationDeniedException("Revoked submission");
                        var request = (SnapshotPinReservation) args[0];
                        assertThat(request.sourceSnapshot()).isEqualTo(SNAPSHOT);
                        assertThat(request.attemptId()).isEqualTo(initialAttempt);
                        assertThat(request.authority().authorizationScope()).isEqualTo(authorizationScope());
                        if (intent == null) intent = capture(SnapshotPinState.INTENDED, null);
                        yield intent;
                    }
                    case "markSnapshotPinPinned" -> {
                        assertThat(args[1]).isEqualTo(intent.pinOwner());
                        intent = capture(SnapshotPinState.PINNED, null);
                        yield true;
                    }
                    case "createSnapshotPinnedJob" -> {
                        assertThat(job).isNull();
                        assertThat(intent.state()).isEqualTo(SnapshotPinState.PINNED);
                        assertThat(args[3]).isEqualTo(intent.pinOwner());
                        job = (GenerationJob) args[0];
                        intent = capture(SnapshotPinState.PINNED, job.jobId());
                        yield null;
                    }
                    case "findJob" -> Optional.ofNullable(job).filter(value -> value.jobId().equals(args[1]));
                    case "findSnapshotPin" -> Optional.ofNullable(intent).filter(value -> value.pinOwner().equals(args[1]));
                    case "findSnapshotPinForJob" -> Optional.ofNullable(intent).filter(value -> args[1].equals(value.jobId()));
                    default -> throw new AssertionError("Unexpected authority read " + method);
                }));
    }

    @BeforeEach
    void setUp() {
        store = records(GenerationJobStore.class);
        indexes = records(IndexMetadataStore.class);
        initialAttempt = java.util.UUID.randomUUID().toString();
        pins = new RecordingPinProvider(store);
        connector = new GeneratedBuildTestConnectors.SnapshotConnector(Map.of(), SNAPSHOT, pins::requirePinned);
        var catalog = new org.pangrova.metadata.connector.ConnectorCatalogHandle(
                new org.pangrova.metadata.api.catalog.CatalogDescriptor(
                        "lake", org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "test",
                        org.pangrova.metadata.api.enums.CatalogState.ACTIVE, Map.of(), "", Set.of()),
                connector);
        registry = new GeneratedBuildTestConnectors.FixedCatalogRegistry(catalog);
        service = new DurableIndexBuildService(store, indexes, registry,
                NativeIndexOutputFixture.ROOT, session -> pins, NativeIndexOutputFixture::admit);
    }

    @Test
    void snapshotIsPinnedBeforeEnumerationAndBoundToDurableJob() {
        String jobId = service.submit(descriptor(), TABLE, session(), initialAttempt);

        assertThat(jobId).isEqualTo("index-build:tenant-e4548529bf3c179e0915782b2b7701a3"
                + ":index-1:generation:0:attempt:" + initialAttempt);
        assertThat(pins.events).containsExactly("pin", "validate", "enumerate");
        assertThat(pins.tokens).containsExactly(SNAPSHOT);
        assertThat(pins.owner).isEqualTo(new SnapshotPinOwner("index-1", 0, attempt(descriptor())));
        assertThat(store.findJob(TENANT, jobId)).hasValueSatisfying(job -> {
            assertThat(job.sourceSnapshot()).isEqualTo(SNAPSHOT);
            assertThat(job.state()).isEqualTo(GenerationJobState.QUEUED);
            assertThat(job.expectedPages()).isEqualTo(3);
            assertThat(job.stagingUri()).isEqualTo("s3://warehouse/managed/publications/indexes/v2/tenants/"
                    + "e4548529bf3c179e0915782b2b7701a3/artifacts/index-1/attempt-"
                    + initialAttempt + "/generation-0");
            assertThat(job.idempotencyKey()).isEqualTo(jobId
                    + ":snapshot:3d914f9348c9cc0ff8a79716700b9fcd4d2f3e711608004eb8f138bcba7f14d9");
        });
        assertThat(store.findSnapshotPinForJob(TENANT, jobId)).hasValueSatisfying(intent -> {
            assertThat(intent.state()).isEqualTo(SnapshotPinState.PINNED);
            assertThat(intent.sourceSnapshot()).isEqualTo(SNAPSHOT);
            assertThat(intent.pinOwner()).isEqualTo(pins.owner.id());
        });
    }

    @Test
    void requestSchemaFingerprintMustMatchTheDurableReservation() {
        var different = descriptor().withSourceSchemaFingerprint("v2:" + "1".repeat(64));
        assertThatThrownBy(() -> service.submit(different, TABLE, session(), initialAttempt))
                .hasMessageContaining("no longer buildable");
        assertThat(pins.events).isEmpty();
        assertThat(connector.enumerations()).isZero();
        assertThat(store.findJob(TENANT, jobId(descriptor()))).isEmpty();
    }

    @Test
    void pinFailurePreventsEnumerationAndJobCreation() {
        pins.fail = true;

        assertThatThrownBy(() -> service.submit(descriptor(), TABLE, session(), initialAttempt))
                .hasMessageContaining("pin denied");

        assertThat(pins.events).containsExactly("pin");
        assertThat(connector.enumerations()).isZero();
        assertThat(store.findJob(TENANT, jobId(descriptor()))).isEmpty();
        assertThat(store.findSnapshotPin(TENANT, new SnapshotPinOwner("index-1", 0, attempt(descriptor())).id()))
                .hasValueSatisfying(intent -> assertThat(intent.state().name()).isEqualTo("INTENDED"));
    }

    @Test
    void validationFailureKeepsSnapshotPinRetryableAndPreventsJobCreation() {
        pins.failValidation = true;

        assertThatThrownBy(() -> service.submit(descriptor(), TABLE, session(), initialAttempt))
                .hasMessageContaining("pin validation denied");

        assertThat(pins.events).containsExactly("pin", "validate");
        assertThat(connector.enumerations()).isZero();
        assertThat(store.findJob(TENANT, jobId(descriptor()))).isEmpty();
        assertThat(store.findSnapshotPin(TENANT, new SnapshotPinOwner("index-1", 0, attempt(descriptor())).id()))
                .hasValueSatisfying(intent -> assertThat(intent.state()).isEqualTo(SnapshotPinState.INTENDED));
    }

    @Test
    void ambiguousPinResultRetriesTheSameDurableOwnerAndCreatesOneJob() {
        pins.failAfterPin = true;
        assertThatThrownBy(() -> service.submit(descriptor(), TABLE, session(), initialAttempt))
                .hasMessageContaining("pin outcome unknown");
        SnapshotPinOwner firstOwner = pins.owner;

        pins.failAfterPin = false;
        String jobId = service.submit(descriptor(), TABLE, session(), initialAttempt);

        assertThat(pins.owner).isEqualTo(firstOwner);
        assertThat(pins.pins.get()).isEqualTo(2);
        assertThat(connector.enumerations()).isEqualTo(1);
        assertThat(store.findJob(TENANT, jobId)).isPresent();
        assertThat(intent.jobId()).isEqualTo(jobId);
    }

    private String jobId(IndexDescriptor descriptor) {
        return NativeIndexArtifactLayout.attempt(TENANT, descriptor, attempt(descriptor)).jobId();
    }

    private String attempt(IndexDescriptor descriptor) {
        return indexes.findIndexGenerationSubmissionAttempt(
                descriptor.indexId(), descriptor.generation(), descriptor.buildSnapshotId()).orElseThrow();
    }

    @Test
    void revokedBuilderCannotReserveOrPinSnapshot() throws Exception {
        revoked = true;

        assertThatThrownBy(() -> service.submit(descriptor(), TABLE, session(), initialAttempt))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(pins.pins.get()).isZero();
        assertThat(connector.enumerations()).isZero();
    }

    @Test
    void droppedDescriptorCannotCreateANewNativeJobOrPin() {
        dropped = true;

        assertThatThrownBy(() -> service.submit(descriptor(), TABLE, session(), initialAttempt))
                .hasMessageContaining("no longer buildable");

        assertThat(pins.pins.get()).isZero();
        assertThat(connector.enumerations()).isZero();
        assertThat(store.findJob(TENANT, jobId(descriptor()))).isEmpty();
    }

    private static DeferredAuthorizationScope authorizationScope() {
        return DeferredAuthorizationScope.raw(TABLE, Set.of("body"), TABLE);
    }

    private static IndexDescriptor descriptor() {
        return descriptor(SNAPSHOT);
    }

    private static IndexDescriptor descriptor(String snapshot) {
        return new IndexDescriptor("index-1", "body_search", TABLE.catalog(), TABLE.schema(), TABLE.table(),
                List.of("body"), IndexType.INVERTED, Map.of("algorithm", "BM25"), IndexState.BUILDING,
                null, 0, snapshot, null, NOW, NOW, TENANT)
                .withSourceSchemaFingerprint(IndexSchemaFingerprint.of(List.of("body"),
                        GeneratedBuildTestConnectors.exactSnapshotColumns()));
    }

    private static QuerySession session() {
        var user = new UserIdentity("alice", Set.of(), Map.of("tenant_id", TENANT), Instant.EPOCH);
        return new QuerySession("native-snapshot-query", Map.of(), user, TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static final class RecordingPinProvider implements SnapshotPinProvider {
        private final GenerationJobStore store;
        private final List<String> events = new ArrayList<>();
        private final List<String> tokens = new ArrayList<>();
        private final AtomicInteger pins = new AtomicInteger();
        private SnapshotPinOwner owner;
        private boolean fail;
        private boolean failAfterPin;
        private boolean failValidation;

        private RecordingPinProvider(GenerationJobStore store) {
            this.store = store;
        }

        @Override
        public void pinSnapshot(String catalog, String schema, String table, String snapshot, SnapshotPinOwner pinOwner) {
            pins.incrementAndGet();
            events.add("pin");
            tokens.add(snapshot);
            owner = pinOwner;
            assertThat(store.findSnapshotPin(TENANT, pinOwner.id())).isPresent();
            if (fail) {
                throw new IllegalStateException("pin denied");
            }
            if (failAfterPin) {
                throw new IllegalStateException("pin outcome unknown");
            }
        }

        @Override
        public void unpinSnapshot(String catalog, String schema, String table, String snapshot, SnapshotPinOwner pinOwner) {
        }

        @Override
        public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
            return List.of();
        }

        @Override
        public List<SnapshotPinReference> getSnapshotPinsForIndex(String catalog, String schema, String table, String indexId) {
            return List.of();
        }

        @Override
        public void validateSnapshotPin(String catalog, String schema, String table, String snapshot, SnapshotPinOwner pinOwner) {
            events.add("validate");
            if (failValidation) {
                throw new IllegalStateException("pin validation denied");
            }
        }

        private void requirePinned() {
            events.add("enumerate");
            assertThat(pins.get()).isPositive();
        }
    }
}
